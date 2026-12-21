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
// override), writing to a private index.
[Trait("Category", "Integration")]
public sealed class CdcWorkerTests : IAsyncLifetime
{
    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(
        Environment.GetEnvironmentVariable("PG_DSN") ?? "Host=localhost;Port=5432;Username=cdc;Password=cdc;Database=shop");
    private readonly HttpClient _http = new()
    {
        BaseAddress = new Uri(Environment.GetEnvironmentVariable("ES_URL") ?? "http://localhost:9200"),
    };
    private readonly string _prefix = $"test-{Guid.NewGuid():N}-";
    private string IndexName => _prefix + "products";

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        await _http.DeleteAsync(IndexName);
        _http.Dispose();
        await _dataSource.DisposeAsync();
    }

    private CdcWorker Worker(ISnapshotReader reader) =>
        new(new ElasticsearchIndex(_http, IndexName), reader, new ElasticsearchSearchIndex(_http, _prefix),
            NullLogger<CdcWorker>.Instance, retryDelay: TimeSpan.FromMilliseconds(10));

    private async Task RunToCompletion(CdcWorker worker)
    {
        await worker.StartAsync(CancellationToken.None);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(30));
        (await _http.PostAsync($"{IndexName}/_refresh", null)).EnsureSuccessStatusCode();
    }

    private async Task<long> IndexedCount() =>
        JsonDocument.Parse(await _http.GetStringAsync($"{IndexName}/_count")).RootElement.GetProperty("count").GetInt64();

    private async Task<long> TableCount()
    {
        await using var cmd = _dataSource.CreateCommand("select count(*) from products");
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    [Fact]
    public async Task Startup_creates_the_index_and_snapshots_every_row()
    {
        await RunToCompletion(Worker(new PostgresSnapshotReader(_dataSource)));

        Assert.Equal(await TableCount(), await IndexedCount());
    }

    [Fact]
    public async Task A_failed_snapshot_is_retried_instead_of_crashing_the_app()
    {
        var reader = new FailsOnceReader(new PostgresSnapshotReader(_dataSource));

        await RunToCompletion(Worker(reader));

        Assert.Equal(2, reader.Calls);
        Assert.Equal(await TableCount(), await IndexedCount());
    }

    [Fact]
    public async Task Stopping_while_waiting_to_retry_ends_cleanly()
    {
        var worker = new CdcWorker(new ElasticsearchIndex(_http, IndexName), new AlwaysFailsReader(),
            new ElasticsearchSearchIndex(_http, _prefix), NullLogger<CdcWorker>.Instance,
            retryDelay: TimeSpan.FromMinutes(5));

        await worker.StartAsync(CancellationToken.None);
        await worker.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(worker.ExecuteTask!.IsCompleted);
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
