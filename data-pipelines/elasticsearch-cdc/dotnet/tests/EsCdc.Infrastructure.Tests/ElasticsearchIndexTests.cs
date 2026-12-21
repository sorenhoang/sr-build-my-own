using System.Text;
using System.Text.Json;
using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Elasticsearch;

namespace EsCdc.Infrastructure.Tests;

// Integration tests: they need the feature's Elasticsearch (`docker compose up -d elasticsearch`).
// Each test run uses its own index name, so real indices are never touched.
[Trait("Category", "Integration")]
public sealed class ElasticsearchIndexTests : IAsyncLifetime
{
    private static readonly CancellationToken Ct = CancellationToken.None;

    private readonly HttpClient _http = new() { BaseAddress = TestEnv.EsUrl };

    // Index names must be lowercase; "N" formatting gives lowercase hex without dashes.
    private readonly string _name = $"test-products-{Guid.NewGuid():N}";
    private ElasticsearchIndex Index => new(_http, _name);

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        await _http.DeleteAsync(_name);
        _http.Dispose();
    }

    [Fact]
    public async Task Ensure_creates_index_with_prefix_and_infix_subfields()
    {
        await Index.EnsureCreatedAsync(Ct);

        using var mapping = JsonDocument.Parse(await _http.GetStringAsync($"{_name}/_mapping"));
        var name = mapping.RootElement.GetProperty(_name)
            .GetProperty("mappings").GetProperty("properties").GetProperty("name");

        Assert.Equal("text", name.GetProperty("type").GetString());
        Assert.True(name.GetProperty("fields").TryGetProperty("prefix", out _));
        Assert.True(name.GetProperty("fields").TryGetProperty("infix", out _));
    }

    [Fact]
    public async Task Ensure_twice_does_not_throw()
    {
        await Index.EnsureCreatedAsync(Ct);
        await Index.EnsureCreatedAsync(Ct);
    }

    [Fact]
    public async Task Prefix_field_indexes_leading_grams_only()
    {
        await Index.EnsureCreatedAsync(Ct);

        var tokens = await Analyze("name.prefix", "Laptop");

        Assert.Contains("lap", tokens);
        Assert.DoesNotContain("top", tokens);
    }

    [Fact]
    public async Task Infix_field_indexes_inner_grams()
    {
        await Index.EnsureCreatedAsync(Ct);

        Assert.Contains("top", await Analyze("name.infix", "Laptop"));
    }

    private async Task<List<string>> Analyze(string field, string text)
    {
        var body = JsonSerializer.Serialize(new { field, text });
        using var response = await _http.PostAsync(
            $"{_name}/_analyze", new StringContent(body, Encoding.UTF8, "application/json"));
        response.EnsureSuccessStatusCode();

        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return doc.RootElement.GetProperty("tokens").EnumerateArray()
            .Select(t => t.GetProperty("token").GetString()!)
            .ToList();
    }

    // M6: the index remembers which slot its initial load belongs to, so a restart can tell
    // "loaded, just resume the slot" from "slot exists but the load never finished".
    [Fact]
    public async Task Snapshot_marker_records_which_slot_was_loaded()
    {
        await Index.EnsureCreatedAsync(Ct);
        Assert.False(await Index.HasSnapshotAsync("slot_a", Ct));

        await Index.MarkSnapshotAsync("slot_a", new Lsn(0x16B3748), Ct);

        Assert.True(await Index.HasSnapshotAsync("slot_a", Ct));
        Assert.False(await Index.HasSnapshotAsync("slot_b", Ct));
    }

    [Fact]
    public async Task A_missing_index_has_no_snapshot()
    {
        Assert.False(await Index.HasSnapshotAsync("slot_a", Ct));
    }
}
