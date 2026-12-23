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

    private PostgresSnapshotReader Reader(string snapshot) => new(_dataSource, snapshot);

    private async Task<CdcWorker> Start(
        Func<string, ISnapshotReader>? snapshotAt = null, TimeSpan? retryDelay = null, ISearchIndex? sink = null)
    {
        _worker = new CdcWorker(
            new ElasticsearchIndex(_http, IndexName),
            snapshotAt ?? Reader,
            new PgOutputChangeStream(_dataSource, PgDsn, _slot, publication: "cdc_pub"),
            sink ?? new ElasticsearchSearchIndex(_http, _prefix),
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

    // GET _doc is realtime: no refresh needed. Null when the document doesn't exist, or when the
    // just-created index has no started shard yet (503): both mean "not there yet" to Eventually.
    private async Task<JsonElement?> Document(Guid id)
    {
        using var response = await _http.GetAsync($"{IndexName}/_doc/{id}");
        if (response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.ServiceUnavailable) return null;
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
        // Same shape as a snapshot document: the mapped fields accepted it, and types survived.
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
        await Start(snapshot => new AfterReading(() => Sql(
            "insert into products (id, name, category, price) values ($1, 'During Snapshot', 'test', 1)", id),
            Reader(snapshot)));

        await Eventually(async () => await Document(id) is not null);
    }

    [Fact]
    public async Task A_failed_snapshot_is_retried_instead_of_crashing_the_app()
    {
        var calls = 0;

        // Postgres not being ready yet on the first attempt.
        await Start(snapshot => ++calls == 1 ? new AlwaysFailsReader() : Reader(snapshot));

        await Eventually(async () =>
        {
            await _http.PostAsync($"{IndexName}/_refresh", null);
            return await IndexedCount() >= await TableCount();
        });
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task Stopping_while_waiting_to_retry_ends_cleanly()
    {
        var worker = await Start(_ => new AlwaysFailsReader(), retryDelay: TimeSpan.FromMinutes(5));

        await worker.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(worker.ExecuteTask!.IsCompleted);
    }

    // --- M5: crash safety. The guarantee is at-least-once: nothing is lost, some things repeat. ---

    [Fact]
    public async Task A_crash_between_writing_to_es_and_confirming_replays_the_transaction()
    {
        var id = Guid.CreateVersion7();
        _created.Add(id);
        var sink = new CrashAfterApplyOnce(new ElasticsearchSearchIndex(_http, _prefix), id);
        await Start(sink: sink);
        await UntilStreaming();

        await Sql("insert into products (id, name, category, price) values ($1, 'Crash Lamp', 'test', 1)", id);

        // Written, "crashed" before the confirm, so it was delivered again (since M8 as an in-place retry).
        await Eventually(() => Task.FromResult(sink.Deliveries >= 2));
        Assert.NotNull(await Document(id));
        // ...and after the second, successful delivery the slot moved past it.
        await Eventually(async () => await SlotLag() == 0);
    }

    [Fact]
    public async Task Changes_are_held_back_while_elasticsearch_is_down_and_applied_once_it_is_back()
    {
        var id = Guid.CreateVersion7();
        _created.Add(id);
        var sink = new DownForFirstAttempts(new ElasticsearchSearchIndex(_http, _prefix), id, failures: 3);
        await Start(sink: sink);
        await UntilStreaming();

        await Sql("insert into products (id, name, category, price) values ($1, 'Outage Lamp', 'test', 1)", id);

        await Eventually(async () => await Document(id) is not null);
        Assert.Equal(4, sink.Attempts); // 3 failures, then success; never skipped
    }

    [Fact]
    public async Task A_delete_made_while_the_app_is_down_is_applied_after_restart()
    {
        var id = Guid.CreateVersion7();
        _created.Add(id);
        await Sql("insert into products (id, name, category, price) values ($1, 'Downtime Lamp', 'test', 1)", id);
        var first = await Start();
        await Eventually(async () => await Document(id) is not null);
        await first.StopAsync(CancellationToken.None);

        // App is down. Only the slot can bring this delete: a snapshot (not rerun since M6) only upserts.
        await Sql("delete from products where id = $1", id);
        await WaitForSlotRelease();
        await Start();

        await Eventually(async () => await Document(id) is null);
    }

    // --- M6: the initial load runs once per slot, under the slot's exported snapshot. ---

    [Fact]
    public async Task A_restart_resumes_the_slot_without_a_new_snapshot()
    {
        var snapshots = 0;
        ISnapshotReader Counting(string snapshot) { snapshots++; return Reader(snapshot); }
        var first = await Start(Counting);
        await UntilStreaming();
        await first.StopAsync(CancellationToken.None);
        await WaitForSlotRelease();

        var id = Guid.CreateVersion7();
        _created.Add(id);
        await Sql("insert into products (id, name, category, price) values ($1, 'Restart Lamp', 'test', 1)", id);
        await Start(Counting);

        await Eventually(async () => await Document(id) is not null);
        Assert.Equal(1, snapshots);
    }

    [Fact]
    public async Task An_initial_load_cut_short_is_redone_on_the_next_start()
    {
        // The slot exists from the moment the load starts. Without a record that the load finished,
        // the next start would see the slot, skip the snapshot and leave the index half empty.
        var first = await Start(_ => new HangsReader());
        await Eventually(SlotExists);
        await first.StopAsync(CancellationToken.None);
        await WaitForSlotRelease();

        await Start();

        await Eventually(async () =>
        {
            await _http.PostAsync($"{IndexName}/_refresh", null);
            return await IndexedCount() >= await TableCount();
        });
    }

    // --- M7: changes that carry less than the row ---

    [Fact]
    public async Task An_update_that_leaves_a_long_description_alone_keeps_it_in_elasticsearch()
    {
        await Start();
        await UntilStreaming();
        var id = Guid.CreateVersion7();
        _created.Add(id);
        await Sql("insert into products (id, name, category, price, description) values ($1, 'Toast Lamp', 'test', 1, " +
                  "(select string_agg(md5(i::text), '') from generate_series(1, 600) i))", id);
        await Eventually(async () => await Document(id) is not null);

        // products keeps REPLICA IDENTITY DEFAULT: this update arrives without the description.
        await Sql("update products set price = 2 where id = $1", id);

        await Eventually(async () => await Document(id) is { } doc && doc.GetProperty("price").GetDecimal() == 2m);
        Assert.Equal(600 * 32, (await Document(id))!.Value.GetProperty("description").GetString()!.Length);
    }

    [Fact]
    public async Task Changing_the_primary_key_moves_the_document()
    {
        await Start();
        await UntilStreaming();
        var (oldId, newId) = (Guid.CreateVersion7(), Guid.CreateVersion7());
        _created.AddRange([oldId, newId]);
        await Sql("insert into products (id, name, category, price) values ($1, 'Moving Lamp', 'test', 1)", oldId);
        await Eventually(async () => await Document(oldId) is not null);

        await Sql("update products set id = $2 where id = $1", oldId, newId);

        await Eventually(async () => await Document(newId) is not null && await Document(oldId) is null);
    }

    private async Task<bool> SlotExists()
    {
        await using var cmd = _dataSource.CreateCommand("select count(*) from pg_replication_slots where slot_name = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = _slot });
        return (long)(await cmd.ExecuteScalarAsync())! == 1;
    }

    // Bytes of WAL between the server's current position and what the slot has confirmed.
    // --- M8 ---

    // A deploy stops the app mid-transaction: the transaction is finished and confirmed, and the
    // confirm reaches the slot before the session closes, so the next start doesn't replay it.
    [Fact]
    public async Task Stopping_mid_transaction_finishes_and_confirms_it()
    {
        var id = Guid.CreateVersion7();
        _created.Add(id);
        var sink = new PausesAt(new ElasticsearchSearchIndex(_http, _prefix), id);
        var worker = await Start(sink: sink);
        await UntilStreaming();

        await Sql("insert into products (id, name, category, price) values ($1, 'Deploy Lamp', 'test', 1)", id);
        var commit = await sink.Entered.Task.WaitAsync(Timeout);
        var stopping = worker.StopAsync(CancellationToken.None);
        sink.Release.SetResult();
        await stopping.WaitAsync(Timeout);

        Assert.NotNull(await Document(id));
        Assert.True(await ConfirmedLsn() >= commit);
    }

    private async Task<Lsn> ConfirmedLsn()
    {
        await using var cmd = _dataSource.CreateCommand("select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = _slot });
        return Lsn.Parse((string)(await cmd.ExecuteScalarAsync())!);
    }

    // Other tests write to products concurrently, so "caught up" is checked against our own commit.
    private async Task<long> SlotLag()
    {
        await using var cmd = _dataSource.CreateCommand(
            "select pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint from pg_replication_slots where slot_name = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = _slot });
        var lag = (long)(await cmd.ExecuteScalarAsync())!;
        // Concurrent writers can keep the head moving; treat "within the last few KB" as caught up.
        return lag < 64 * 1024 ? 0 : lag;
    }

    // The row must reach ES through the stream, not through a still-running snapshot (which would
    // pick it up too and hide what the stream does). An active slot means the stream session is open.
    private async Task UntilStreaming() => await Eventually(async () => await SlotActive());

    private async Task<bool> SlotActive()
    {
        await using var cmd = _dataSource.CreateCommand("select active from pg_replication_slots where slot_name = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = _slot });
        return await cmd.ExecuteScalarAsync() is true;
    }

    private async Task WaitForSlotRelease()
    {
        for (var i = 0; i < 50; i++)
        {
            await using var active = _dataSource.CreateCommand("select active from pg_replication_slots where slot_name = $1");
            active.Parameters.Add(new NpgsqlParameter { Value = _slot });
            if (await active.ExecuteScalarAsync() is not true) return;
            await Task.Delay(100);
        }
    }

    private static bool Touches(IReadOnlyList<ChangeEvent> changes, Guid id) =>
        changes.Any(c => c is RowInserted r && r.Key == id.ToString());

    // Writes to ES, then fails once for the marked row: the crash window between apply and confirm.
    private sealed class CrashAfterApplyOnce(ISearchIndex inner, Guid id) : ISearchIndex
    {
        public int Deliveries { get; private set; }

        public async Task ApplyAsync(IReadOnlyList<ChangeEvent> changes, Lsn version, CancellationToken ct)
        {
            await inner.ApplyAsync(changes, version, ct);
            if (Touches(changes, id) && ++Deliveries == 1)
                throw new HttpRequestException("process died after the ES write");
        }
    }

    // Elasticsearch unreachable for the first attempts at the marked row.
    private sealed class DownForFirstAttempts(ISearchIndex inner, Guid id, int failures) : ISearchIndex
    {
        public int Attempts { get; private set; }

        public async Task ApplyAsync(IReadOnlyList<ChangeEvent> changes, Lsn version, CancellationToken ct)
        {
            if (Touches(changes, id) && ++Attempts <= failures)
                throw new HttpRequestException("connection refused");
            await inner.ApplyAsync(changes, version, ct);
        }
    }

    // Holds the write of the marked row until released; reports the version it was written at.
    private sealed class PausesAt(ISearchIndex inner, Guid id) : ISearchIndex
    {
        public TaskCompletionSource<Lsn> Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task ApplyAsync(IReadOnlyList<ChangeEvent> changes, Lsn version, CancellationToken ct)
        {
            if (Touches(changes, id))
            {
                Entered.TrySetResult(version);
                await Release.Task;
            }
            await inner.ApplyAsync(changes, version, ct);
        }
    }

    private sealed class AfterReading(Func<Task> action, ISnapshotReader inner) : ISnapshotReader
    {
        public async IAsyncEnumerable<RowInserted> ReadAsync([EnumeratorCancellation] CancellationToken ct)
        {
            await foreach (var row in inner.ReadAsync(ct)) yield return row;
            await action();
        }
    }

    private sealed class HangsReader : ISnapshotReader
    {
        public async IAsyncEnumerable<RowInserted> ReadAsync([EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, ct);
            yield break;
        }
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
