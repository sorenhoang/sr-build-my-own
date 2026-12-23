using System.Net;
using System.Text.Json;
using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Elasticsearch;

namespace EsCdc.Infrastructure.Tests;

// Integration tests against the feature's Elasticsearch. Each run writes to its own index.
[Trait("Category", "Integration")]
public sealed class ElasticsearchSearchIndexTests : IAsyncLifetime
{
    private const string Table = "products";
    private static readonly CancellationToken Ct = CancellationToken.None;

    private readonly HttpClient _http = new() { BaseAddress = TestEnv.EsUrl };

    private readonly string _prefix = $"test-{Guid.NewGuid():N}-";
    private string IndexName => _prefix + Table;
    private string DeadLetterIndex => _prefix + "dead-letter";
    private static readonly Lsn V1 = new(0x10), V2 = new(0x20);
    private ElasticsearchSearchIndex Sink => new(_http, _prefix);

    // The sink never creates indices: _bulk would auto-create one with a guessed mapping.
    public Task InitializeAsync() => new ElasticsearchIndex(_http, IndexName).EnsureCreatedAsync(Ct);

    public async Task DisposeAsync()
    {
        await _http.DeleteAsync(IndexName);
        await _http.DeleteAsync(DeadLetterIndex);
        _http.Dispose();
    }

    private static Dictionary<string, object?> Row(Guid id, string name, decimal price = 10.50m) => new()
    {
        ["id"] = id,
        ["name"] = name,
        ["description"] = null,
        ["category"] = "computers",
        ["price"] = price,
        ["tags"] = new[] { "laptop" },
        ["created_at"] = new DateTimeOffset(2026, 12, 20, 10, 0, 0, TimeSpan.Zero),
        ["updated_at"] = new DateTimeOffset(2026, 12, 20, 10, 0, 0, TimeSpan.Zero),
    };

    private static RowInserted Insert(Guid id, string name) => new(Table, id.ToString(), Row(id, name));

    // GET _doc is realtime (reads the translog), so no refresh is needed to see a write.
    private async Task<JsonElement?> GetSource(Guid id)
    {
        using var response = await _http.GetAsync($"{IndexName}/_doc/{id}");
        if (response.StatusCode == HttpStatusCode.NotFound) return null;
        response.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return doc.RootElement.GetProperty("_source").Clone();
    }

    [Fact]
    public async Task Insert_indexes_the_row_under_its_primary_key()
    {
        var id = Guid.CreateVersion7();

        await Sink.ApplyAsync([Insert(id, "Laptop")], V1, Ct);

        var source = await GetSource(id);
        Assert.NotNull(source);
        Assert.Equal("Laptop", source.Value.GetProperty("name").GetString());
        Assert.Equal(10.50m, source.Value.GetProperty("price").GetDecimal());
        Assert.Equal("laptop", source.Value.GetProperty("tags")[0].GetString());
        Assert.Equal(JsonValueKind.Null, source.Value.GetProperty("description").ValueKind);
    }

    [Fact]
    public async Task Update_replaces_the_document()
    {
        var id = Guid.CreateVersion7();

        await Sink.ApplyAsync(
            [Insert(id, "Laptop"), new RowUpdated(Table, id.ToString(), Row(id, "Laptop Pro", 20m))], V1, Ct);

        var source = await GetSource(id);
        Assert.Equal("Laptop Pro", source?.GetProperty("name").GetString());
        Assert.Equal(20m, source?.GetProperty("price").GetDecimal());
    }

    [Fact]
    public async Task Delete_removes_the_document_and_replaying_it_is_harmless()
    {
        var id = Guid.CreateVersion7();
        await Sink.ApplyAsync([Insert(id, "Laptop")], V1, Ct);

        await Sink.ApplyAsync([new RowDeleted(Table, id.ToString())], V1, Ct);
        await Sink.ApplyAsync([new RowDeleted(Table, id.ToString())], V1, Ct);

        Assert.Null(await GetSource(id));
    }

    [Fact]
    public async Task Truncate_removes_earlier_rows_but_keeps_rows_after_it_in_the_same_batch()
    {
        var before = Guid.CreateVersion7();
        var after = Guid.CreateVersion7();

        await Sink.ApplyAsync([Insert(before, "Old"), new TableTruncated(Table), Insert(after, "New")], V1, Ct);

        Assert.Null(await GetSource(before));
        Assert.NotNull(await GetSource(after));
    }

    // --- M7 ---

    [Fact]
    public async Task Partial_update_merges_into_the_stored_document()
    {
        var id = Guid.CreateVersion7();
        var row = Row(id, "Lamp");
        row["description"] = "a long description, TOASTed in Postgres";
        await Sink.ApplyAsync([new RowInserted(Table, id.ToString(), row)], V1, Ct);

        var partial = Row(id, "Lamp", 3m);
        partial.Remove("description"); // unchanged TOAST: not sent
        await Sink.ApplyAsync([new RowUpdated(Table, id.ToString(), partial, Partial: true)], V2, Ct);

        var source = await GetSource(id);
        Assert.Equal(3m, source?.GetProperty("price").GetDecimal());
        Assert.Equal("a long description, TOASTed in Postgres", source?.GetProperty("description").GetString());
    }

    [Fact]
    public async Task Partial_update_of_a_missing_document_creates_it_instead_of_failing()
    {
        var id = Guid.CreateVersion7();
        var partial = Row(id, "Lamp");
        partial.Remove("description");

        await Sink.ApplyAsync([new RowUpdated(Table, id.ToString(), partial, Partial: true)], V1, Ct);

        Assert.Equal("Lamp", (await GetSource(id))?.GetProperty("name").GetString());
    }

    // ALTER TABLE ... ADD COLUMN reaches the sink as an unknown field. Kept in _source, not indexed
    // (mapping "dynamic": false), instead of rejecting every write until someone updates the mapping.
    [Fact]
    public async Task A_column_added_to_the_table_is_stored_without_stopping_the_pipeline()
    {
        var id = Guid.CreateVersion7();
        var row = Row(id, "Lamp");
        row["stock"] = 5;

        await Sink.ApplyAsync([new RowInserted(Table, id.ToString(), row)], V1, Ct);

        Assert.Equal(5, (await GetSource(id))?.GetProperty("stock").GetInt32());
    }

    // --- M8 ---

    private async Task<JsonElement?> DeadLetter(Guid id, Lsn version)
    {
        using var response = await _http.GetAsync($"{DeadLetterIndex}/_doc/{version.Value}:{IndexName}:{id}");
        if (response.StatusCode == HttpStatusCode.NotFound) return null;
        response.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return doc.RootElement.GetProperty("_source").Clone();
    }

    [Fact]
    public async Task An_older_write_never_overwrites_a_newer_one()
    {
        var id = Guid.CreateVersion7();
        await Sink.ApplyAsync([Insert(id, "New")], V2, Ct);

        await Sink.ApplyAsync([Insert(id, "Old")], V1, Ct); // e.g. a replay after the newer write

        Assert.Equal("New", (await GetSource(id))?.GetProperty("name").GetString());
    }

    [Fact]
    public async Task An_older_delete_never_removes_a_newer_document()
    {
        var id = Guid.CreateVersion7();
        await Sink.ApplyAsync([Insert(id, "New")], V2, Ct);

        await Sink.ApplyAsync([new RowDeleted(Table, id.ToString())], V1, Ct);

        Assert.NotNull(await GetSource(id));
    }

    // One transaction can change a row twice; both writes carry its commit LSN and the last wins.
    [Fact]
    public async Task Writes_with_the_same_version_apply_in_order()
    {
        var id = Guid.CreateVersion7();

        await Sink.ApplyAsync([Insert(id, "First"), new RowUpdated(Table, id.ToString(), Row(id, "Second"))], V1, Ct);
        await Sink.ApplyAsync([new RowUpdated(Table, id.ToString(), Row(id, "Third"))], V1, Ct); // replayed tx

        Assert.Equal("Third", (await GetSource(id))?.GetProperty("name").GetString());
    }

    // Retrying a change Elasticsearch rejects as malformed fails forever and would stall the
    // pipeline behind it. It's set aside instead, and the rest of the batch still lands.
    [Fact]
    public async Task A_rejected_change_goes_to_the_dead_letter_index_and_the_rest_is_applied()
    {
        var bad = Guid.CreateVersion7();
        var good = Guid.CreateVersion7();
        var row = Row(bad, "Laptop");
        row["price"] = "not a number"; // a mapped field still rejects a wrong type
        ChangeEvent[] batch = [new RowInserted(Table, bad.ToString(), row), Insert(good, "Mouse")];

        await Sink.ApplyAsync(batch, V1, Ct);
        await Sink.ApplyAsync(batch, V1, Ct); // a replay doesn't add a second dead letter

        Assert.NotNull(await GetSource(good));
        Assert.Null(await GetSource(bad));
        var letter = await DeadLetter(bad, V1);
        Assert.NotNull(letter);
        Assert.Equal(bad.ToString(), letter.Value.GetProperty("key").GetString());
        Assert.Equal(V1.ToString(), letter.Value.GetProperty("lsn").GetString());
        Assert.Contains("price", letter.Value.GetProperty("error").GetString());
        Assert.Contains("not a number", letter.Value.GetProperty("document").GetString());
        await _http.PostAsync($"{DeadLetterIndex}/_refresh", null);
        Assert.Equal(1, await Sink.DeadLetterCountAsync(Ct));
    }

    [Fact]
    public async Task No_dead_letter_index_means_no_dead_letters()
    {
        Assert.Equal(0, await Sink.DeadLetterCountAsync(Ct));
    }

    // Overloaded (429) or down (5xx) may pass: throw, so the caller retries the transaction.
    [Fact]
    public async Task An_unavailable_elasticsearch_throws_so_the_write_is_retried()
    {
        using var http = new HttpClient(new Unavailable()) { BaseAddress = TestEnv.EsUrl };

        await Assert.ThrowsAsync<HttpRequestException>(
            () => new ElasticsearchSearchIndex(http, _prefix).ApplyAsync([Insert(Guid.CreateVersion7(), "Laptop")], V1, Ct));
    }

    private sealed class Unavailable : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable) { Content = new StringContent("{}") });
    }

    // ES rejects a request over http.max_content_length (100 MB): a huge transaction sent as one
    // _bulk would fail on every retry and stall the pipeline for good.
    [Fact]
    public async Task A_large_transaction_is_split_into_several_bulk_requests()
    {
        var counter = new BulkCounter { InnerHandler = new HttpClientHandler() };
        using var http = new HttpClient(counter) { BaseAddress = TestEnv.EsUrl };
        var ids = Enumerable.Range(0, 5).Select(_ => Guid.CreateVersion7()).ToList();

        await new ElasticsearchSearchIndex(http, _prefix, maxActionsPerBulk: 2)
            .ApplyAsync([.. ids.Select(id => Insert(id, "Laptop"))], V1, Ct);

        Assert.Equal(3, counter.BulkRequests); // 2 + 2 + 1
        foreach (var id in ids) Assert.NotNull(await GetSource(id));
    }

    private sealed class BulkCounter : DelegatingHandler
    {
        public int BulkRequests { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            if (request.RequestUri!.AbsolutePath.EndsWith("/_bulk")) BulkRequests++;
            return base.SendAsync(request, ct);
        }
    }

    [Fact]
    public async Task Empty_batch_is_a_no_op()
    {
        await Sink.ApplyAsync([], V1, Ct);
    }
}
