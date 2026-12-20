using EsCdc.Application.Products;
using EsCdc.Domain.Products;

namespace EsCdc.Application.Tests;

public class ProductServiceTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 20, 10, 0, 0, TimeSpan.Zero);
    private static readonly CancellationToken Ct = CancellationToken.None;

    private readonly InMemoryProductRepository _repo = new();
    private readonly RecordingProductSearch _search = new();

    // Typed as the interface: tests exercise the same contract callers use.
    private IProductService Service(DateTimeOffset? now = null) => new ProductService(_repo, _search, new FixedClock(now ?? T0));

    private static ProductInput Laptop(decimal price = 1899.00m) =>
        new("Laptop Pro 14", "Thin aluminium laptop", "computers", price, ["laptop"]);

    [Fact]
    public async Task Create_stores_and_returns_the_new_product()
    {
        var created = await Service().CreateAsync(Laptop(), Ct);

        Assert.Same(created, _repo.Rows[created.Id]);
        Assert.Equal("Laptop Pro 14", created.Name);
        Assert.Equal(T0, created.UpdatedAt);
    }

    [Fact]
    public async Task Create_treats_missing_tags_as_empty()
    {
        var created = await Service().CreateAsync(Laptop() with { Tags = null }, Ct);

        Assert.Empty(created.Tags);
    }

    [Fact]
    public async Task Invalid_create_stores_nothing()
    {
        await Assert.ThrowsAsync<ProductValidationException>(() => Service().CreateAsync(Laptop(price: -1m), Ct));

        Assert.Equal(0, _repo.Writes);
    }

    [Fact]
    public async Task Update_saves_the_changed_product()
    {
        var created = await Service().CreateAsync(Laptop(), Ct);
        var later = T0.AddMinutes(5);

        var updated = await Service(later).UpdateAsync(created.Id, Laptop(price: 1799.00m), Ct);

        Assert.NotNull(updated);
        Assert.Equal(1799.00m, _repo.Rows[created.Id].Price);
        Assert.Equal(later, _repo.Rows[created.Id].UpdatedAt);
        Assert.Equal(2, _repo.Writes);
    }

    [Fact]
    public async Task Update_of_unknown_id_returns_null_and_saves_nothing()
    {
        var result = await Service().UpdateAsync(Guid.CreateVersion7(), Laptop(), Ct);

        Assert.Null(result);
        Assert.Equal(0, _repo.Writes);
    }

    [Fact]
    public async Task Invalid_update_saves_nothing()
    {
        var created = await Service().CreateAsync(Laptop(), Ct);

        await Assert.ThrowsAsync<ProductValidationException>(
            () => Service().UpdateAsync(created.Id, Laptop(price: -1m), Ct));

        Assert.Equal(1, _repo.Writes);
    }

    [Fact]
    public async Task Delete_reports_whether_the_product_existed()
    {
        var created = await Service().CreateAsync(Laptop(), Ct);

        Assert.True(await Service().DeleteAsync(created.Id, Ct));
        Assert.False(await Service().DeleteAsync(created.Id, Ct));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public async Task Blank_search_returns_no_hits_without_querying_elasticsearch(string? query)
    {
        var result = await Service().SearchAsync(query, size: null, Ct);

        Assert.Empty(result.Hits);
        Assert.Equal(0, result.Total);
        Assert.Empty(_search.Calls);
    }

    [Theory]
    [InlineData(null, ProductService.DefaultSearchSize)]
    [InlineData(5, 5)]
    [InlineData(500, ProductService.MaxSearchSize)]
    [InlineData(0, 1)]
    [InlineData(-3, 1)]
    public async Task Search_size_defaults_and_is_clamped(int? requested, int expected)
    {
        await Service().SearchAsync("lap", requested, Ct);

        Assert.Equal(("lap", expected), _search.Calls.Single());
    }
}
