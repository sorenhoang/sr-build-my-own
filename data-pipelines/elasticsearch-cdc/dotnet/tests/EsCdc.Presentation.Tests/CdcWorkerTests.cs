using System.Net;
using System.Runtime.CompilerServices;
using System.Text.Json;
using EsCdc.Application.Cdc;
using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Elasticsearch;
using EsCdc.Infrastructure.Postgres;
using EsCdc.Presentation.Workers;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace EsCdc.Presentation.Tests;

// Integration tests: the worker with real adapters against docker-compose (PG_DSN / ES_URL
// override), writing to a private index through a private slot, both removed afterwards.
[Trait("Category", "Integration")]
public sealed class CdcWorkerTests : IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    private static readonly string PgDsn =
        Environment.GetEnvironmentVariable("PG_DSN") ?? "Host=localhost;Port=5432;Username=cdc;Password=cdc;Database=shop";
    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(PgDsn);
    private readonly HttpClient _http = new()
    {
        BaseAddress = new Uri(Environment.GetEnvironmentVariable("ES_URL") ?? "http://localhost:9200"),
    };
    private readonly string _prefix = $"test-{Guid.NewGuid():N}-";
    private readonly string _slot = $"cdc_test_{Guid.NewGuid():N}";
    private readonly List<Guid> _created = [];
    private CdcWorker? _worker;
    private string IndexName => _prefix + "products";

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        if (_worker is not null) await _worker.StopAsync(CancellationToken.None);
        // The walsender of the just-closed session can hold the slot for a moment.
        for (var i = 0; i < 50; i++)
        {
            await using var active = _dataSource.CreateCommand("select active from pg_replication_slots where slot_name = $1");
            active.Parameters.Add(new NpgsqlParameter { Value = _slot });
            if (await active.ExecuteScalarAsync() is not true) break;
            await Task.Delay(100);
        }
        await Sql("select pg_drop_replication_slot($1) from pg_replication_slots where slot_name = $1", _slot);
        await Sql("delete from products where id = any($1)", _created.ToArray());
        await _http.DeleteAsync(IndexName);
        _http.Dispose();
        await _dataSource.DisposeAsync();
    }

    private async Task Sql(string sql, params object[] args)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<CdcWorker> Start(ISnapshotReader? reader = null, TimeSpan? retryDelay = null)
    {
        _worker = new CdcWorker(
            new ElasticsearchIndex(_http, IndexName),
            reader ?? new PostgresSnapshotReader(_dataSource),
            new PgOutputChangeStream(_dataSource, PgDsn, _slot, publication: "cdc_pub"),
            new ElasticsearchSearchIndex(_http, _prefix),
            NullLogger<CdcWorker>.Instance,
            retryDelay ?? TimeSpan.FromMilliseconds(10));
        await _worker.StartAsync(CancellationToken.None);
        return _worker;
    }

    // The worker never finishes (it streams), so tests wait for the effect they expect.
    private static async Task Eventually(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("condition not met in time");
            await Task.Delay(100);
        }
    }

    private async Task<long> IndexedCount()
    {
        using var response = await _http.GetAsync($"{IndexName}/_count");
        if (!response.IsSuccessStatusCode) return -1; // index not created yet
        return JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement.GetProperty("count").GetInt64();
    }

    private async Task<long> TableCount()
    {
        await using var cmd = _dataSource.CreateCommand("select count(*) from products");
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    // GET _doc is realtime: no refresh needed. Null when the document doesn't exist.
    private async Task<JsonElement?> Document(Guid id)
    {
        using var response = await _http.GetAsync($"{IndexName}/_doc/{id}");
        if (response.StatusCode == HttpStatusCode.NotFound) return null;
        response.EnsureSuccessStatusCode();
        return JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement.GetProperty("_source").Clone();
    }

    [Fact]
    public async Task Startup_snapshots_every_row()
    {
        await Start();

        await Eventually(async () =>
        {
            await _http.PostAsync($"{IndexName}/_refresh", null);
            return await IndexedCount() >= await TableCount();
        });
    }

    [Fact]
    public async Task Inserts_updates_and_deletes_after_startup_reach_elasticsearch()
    {
        await Start();
        var id = Guid.CreateVersion7();
        _created.Add(id);

        await Sql("insert into products (id, name, category, price, tags) values ($1, 'Streamed Lamp', 'lighting', 12.50, '{desk}')", id);
        await Eventually(async () => await Document(id) is { } doc && doc.GetProperty("name").GetString() == "Streamed Lamp");
        // Same shape as a snapshot document: the strict mapping accepted it, and types survived.
        var inserted = (await Document(id))!.Value;
        Assert.Equal(12.50m, inserted.GetProperty("price").GetDecimal());
        Assert.Equal("desk", inserted.GetProperty("tags")[0].GetString());

        await Sql("update products set price = 9.99 where id = $1", id);
        await Eventually(async () => await Document(id) is { } doc && doc.GetProperty("price").GetDecimal() == 9.99m);

        await Sql("delete from products where id = $1", id);
        await Eventually(async () => await Document(id) is null);
    }

    [Fact]
    public async Task A_row_written_during_the_snapshot_is_not_lost()
    {
        var id = Guid.CreateVersion7();
        _created.Add(id);
        // The insert lands right after the snapshot has read the table: too late for the snapshot,
        // so only the slot can deliver it. With the slot created after the snapshot it'd be lost.
        var reader = new AfterReading(() => Sql(
            "insert into products (id, name, category, price) values ($1, 'During Snapshot', 'test', 1)", id),
            new PostgresSnapshotReader(_dataSource));

        await Start(reader);

        await Eventually(async () => await Document(id) is not null);
    }

    [Fact]
    public async Task A_failed_snapshot_is_retried_instead_of_crashing_the_app()
    {
        var reader = new FailsOnceReader(new PostgresSnapshotReader(_dataSource));

        await Start(reader);

        await Eventually(async () =>
        {
            await _http.PostAsync($"{IndexName}/_refresh", null);
            return await IndexedCount() >= await TableCount();
        });
        Assert.Equal(2, reader.Calls);
    }

    [Fact]
    public async Task Stopping_while_waiting_to_retry_ends_cleanly()
    {
        var worker = await Start(new AlwaysFailsReader(), retryDelay: TimeSpan.FromMinutes(5));

        await worker.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(worker.ExecuteTask!.IsCompleted);
    }

    private sealed class AfterReading(Func<Task> action, ISnapshotReader inner) : ISnapshotReader
    {
        public async IAsyncEnumerable<RowInserted> ReadAsync([EnumeratorCancellation] CancellationToken ct)
        {
            await foreach (var row in inner.ReadAsync(ct)) yield return row;
            await action();
        }
    }

    // Simulates Postgres not being ready yet on the first attempt.
    private sealed class FailsOnceReader(ISnapshotReader inner) : ISnapshotReader
    {
        public int Calls { get; private set; }

        public IAsyncEnumerable<RowInserted> ReadAsync(CancellationToken ct) =>
            ++Calls == 1 ? throw new NpgsqlException("connection refused") : inner.ReadAsync(ct);
    }

    private sealed class AlwaysFailsReader : ISnapshotReader
    {
        public async IAsyncEnumerable<RowInserted> ReadAsync([EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Yield();
            throw new NpgsqlException("connection refused");
#pragma warning disable CS0162 // an async iterator needs a yield somewhere
            yield break;
#pragma warning restore CS0162
        }
    }
}
