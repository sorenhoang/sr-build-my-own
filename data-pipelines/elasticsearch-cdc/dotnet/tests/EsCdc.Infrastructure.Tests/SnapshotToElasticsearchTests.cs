using EsCdc.Domain.Changes;
using System.Text.Json;
using EsCdc.Application.Cdc;
using EsCdc.Infrastructure.Elasticsearch;
using EsCdc.Infrastructure.Postgres;
using Npgsql;

namespace EsCdc.Infrastructure.Tests;

// M1 end to end with real adapters: Postgres rows → RunSnapshot → _bulk → searchable.
[Trait("Category", "Integration")]
public sealed class SnapshotToElasticsearchTests : IAsyncLifetime
{
    private static readonly CancellationToken Ct = CancellationToken.None;

    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(TestEnv.PgDsn);
    private readonly HttpClient _http = new() { BaseAddress = TestEnv.EsUrl };
    private readonly string _prefix = $"test-{Guid.NewGuid():N}-";
    private string IndexName => _prefix + "products";

    public Task InitializeAsync() => new ElasticsearchIndex(_http, IndexName).EnsureCreatedAsync(Ct);

    public async Task DisposeAsync()
    {
        await _http.DeleteAsync(IndexName);
        _http.Dispose();
        await _dataSource.DisposeAsync();
    }

    [Fact]
    public async Task Snapshot_makes_every_row_searchable()
    {
        // Small batches so the run spans several _bulk requests.
        var snapshot = new RunSnapshot(
            new PostgresSnapshotReader(_dataSource), new ElasticsearchSearchIndex(_http, _prefix), new Lsn(1), batchSize: 7);

        var indexed = await snapshot.RunAsync(Ct);
        (await _http.PostAsync($"{IndexName}/_refresh", null)).EnsureSuccessStatusCode();

        using var count = JsonDocument.Parse(await _http.GetStringAsync($"{IndexName}/_count"));
        Assert.Equal(indexed, count.RootElement.GetProperty("count").GetInt64());

        var result = await new ElasticsearchProductSearch(_http, IndexName).SearchAsync("lap", 10, Ct);
        Assert.Contains(result.Hits, h => h.Product.Name == "Laptop Dell XPS 13");
    }
}
