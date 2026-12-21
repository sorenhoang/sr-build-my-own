using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Elasticsearch;

namespace EsCdc.Infrastructure.Tests;

// Integration tests against the feature's Elasticsearch, on a private index seeded through the
// real CDC sink, so documents have exactly the shape the pipeline writes.
[Trait("Category", "Integration")]
public sealed class ElasticsearchProductSearchTests : IAsyncLifetime
{
    private static readonly CancellationToken Ct = CancellationToken.None;
    private static readonly DateTimeOffset T0 = new(2026, 12, 20, 10, 0, 0, TimeSpan.Zero);

    private readonly HttpClient _http = new()
    {
        BaseAddress = new Uri(Environment.GetEnvironmentVariable("ES_URL") ?? "http://localhost:9200"),
    };

    private readonly string _prefix = $"test-{Guid.NewGuid():N}-";
    private string IndexName => _prefix + "products";
    private ElasticsearchProductSearch Search => new(_http, IndexName);

    private readonly Guid _laptop = Guid.CreateVersion7();
    private readonly Guid _desktop = Guid.CreateVersion7();
    private readonly Guid _topCase = Guid.CreateVersion7();
    private readonly Guid _mouse = Guid.CreateVersion7();
    private readonly Guid _mug = Guid.CreateVersion7();

    public async Task InitializeAsync()
    {
        await new ElasticsearchIndex(_http, IndexName).EnsureCreatedAsync(Ct);
        await new ElasticsearchSearchIndex(_http, _prefix).ApplyAsync(
        [
            Insert(_laptop, "Laptop Dell XPS 13", "Ultrabook 13 inch", 1299.00m, ["laptop", "ultrabook"]),
            Insert(_desktop, "Desktop Gaming PC", "RTX 5070, Ryzen 7", 1599.00m, ["desktop"]),
            Insert(_topCase, "Top Case Organizer", null, 25.50m, []),
            Insert(_mouse, "Gaming Mouse", "Optical sensor for laptops", 69.00m, ["mouse"]),
            // Shares the gram "kto" with "skto" but not "skt": must not match an infix search.
            Insert(_mug, "Oktoberfest Mug", null, 9.00m, []),
        ], Ct);
        // Search (unlike GET _doc) only sees refreshed documents; don't wait for the 1s refresh.
        (await _http.PostAsync($"{IndexName}/_refresh", null)).EnsureSuccessStatusCode();
    }

    public async Task DisposeAsync()
    {
        await _http.DeleteAsync(IndexName);
        _http.Dispose();
    }

    private static RowInserted Insert(Guid id, string name, string? description, decimal price, string[] tags) =>
        new("products", id.ToString(), new Dictionary<string, object?>
        {
            ["id"] = id,
            ["name"] = name,
            ["description"] = description,
            ["category"] = "computers",
            ["price"] = price,
            ["tags"] = tags,
            ["created_at"] = T0,
            ["updated_at"] = T0.AddMinutes(1),
        });

    [Fact]
    public async Task Prefix_query_finds_words_starting_with_it_and_highlights_name_prefix()
    {
        var result = await Search.SearchAsync("lap", 10, Ct);

        var hit = result.Hits.First();
        Assert.Equal(_laptop, hit.Id);
        Assert.Equal(["<em>Lap</em>top Dell XPS 13"], hit.Highlight["name.prefix"]);
    }

    [Fact]
    public async Task Infix_query_finds_text_inside_words_and_highlights_name_infix()
    {
        var result = await Search.SearchAsync("skto", 10, Ct);

        var hit = Assert.Single(result.Hits);
        Assert.Equal(_desktop, hit.Id);
        Assert.Contains("name.infix", hit.Highlight.Keys);
    }

    [Fact]
    public async Task Word_prefix_ranks_above_a_match_inside_a_word()
    {
        var ids = (await Search.SearchAsync("top", 10, Ct)).Hits.Select(h => h.Id).ToList();

        Assert.Equal(_topCase, ids[0]);
        Assert.Contains(_desktop, ids);
        Assert.Contains(_laptop, ids);
    }

    [Fact]
    public async Task Typo_still_finds_the_whole_word()
    {
        var result = await Search.SearchAsync("laptpo", 10, Ct);

        var hit = result.Hits.First(h => h.Id == _laptop);
        Assert.Contains("name", hit.Highlight.Keys);
    }

    [Fact]
    public async Task Description_matches_are_found_and_highlighted()
    {
        var result = await Search.SearchAsync("optical", 10, Ct);

        var hit = Assert.Single(result.Hits);
        Assert.Equal(_mouse, hit.Id);
        Assert.Equal(["<em>Optical</em> sensor for laptops"], hit.Highlight["description"]);
    }

    [Fact]
    public async Task Size_limits_hits_but_total_counts_every_match()
    {
        var result = await Search.SearchAsync("gaming", 1, Ct);

        Assert.Single(result.Hits);
        Assert.Equal(2, result.Total);
        Assert.Equal("gaming", result.Query);
    }

    [Fact]
    public async Task Hit_carries_the_product_as_stored()
    {
        var hit = (await Search.SearchAsync("organizer", 10, Ct)).Hits.Single();

        Assert.Equal(_topCase, hit.Product.Id);
        Assert.Equal("Top Case Organizer", hit.Product.Name);
        Assert.Null(hit.Product.Description);
        Assert.Equal("computers", hit.Product.Category);
        Assert.Equal(25.50m, hit.Product.Price);
        Assert.Empty(hit.Product.Tags);
        Assert.Equal(T0, hit.Product.CreatedAt);
        Assert.Equal(T0.AddMinutes(1), hit.Product.UpdatedAt);
        Assert.True(hit.Score > 0);
    }
}
