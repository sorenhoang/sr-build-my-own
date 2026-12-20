using EsCdc.Domain.Products;

namespace EsCdc.Domain.Tests;

public class ProductTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 20, 10, 0, 0, TimeSpan.Zero);

    // ponytail: hand-rolled instead of Microsoft.Extensions.TimeProvider.Testing; swap if tests need timers.
    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private static Product NewLaptop(DateTimeOffset? at = null) =>
        Product.Create("Laptop Pro 14", "Thin aluminium laptop", "computers", 1899.00m, ["laptop"], new FixedClock(at ?? T0));

    [Fact]
    public void Create_sets_fields_and_timestamps()
    {
        var p = NewLaptop();

        Assert.Equal("Laptop Pro 14", p.Name);
        Assert.Equal("Thin aluminium laptop", p.Description);
        Assert.Equal("computers", p.Category);
        Assert.Equal(1899.00m, p.Price);
        Assert.Equal(["laptop"], p.Tags);
        Assert.Equal(T0, p.CreatedAt);
        Assert.Equal(T0, p.UpdatedAt);
    }

    [Fact]
    public void Create_trims_name_and_category()
    {
        var p = Product.Create("  Mouse ", null, " accessories ", 25m, [], new FixedClock(T0));

        Assert.Equal("Mouse", p.Name);
        Assert.Equal("accessories", p.Category);
    }

    [Fact]
    public void Create_assigns_a_uuid_v7()
    {
        Assert.Equal(7, NewLaptop().Id.Version);
    }

    [Fact]
    public void Ids_sort_by_creation_time()
    {
        // Compare the text form: lowercase hex sorts in byte order, which is how Postgres sorts uuid.
        var older = NewLaptop(T0).Id.ToString();
        var newer = NewLaptop(T0.AddSeconds(1)).Id.ToString();

        Assert.True(string.CompareOrdinal(older, newer) < 0);
    }

    [Fact]
    public void Create_copies_tags_so_the_caller_cannot_mutate_them()
    {
        var tags = new List<string> { "laptop" };
        var p = Product.Create("Laptop", null, "computers", 1m, tags, new FixedClock(T0));

        tags.Add("changed");

        Assert.Equal(["laptop"], p.Tags);
    }

    [Theory]
    [InlineData("", "computers", 1, ProductErrors.NameRequired)]
    [InlineData("   ", "computers", 1, ProductErrors.NameRequired)]
    [InlineData("Laptop", "", 1, ProductErrors.CategoryRequired)]
    [InlineData("Laptop", "computers", -0.01, ProductErrors.PriceNegative)]
    [InlineData("Laptop", "computers", 1.005, ProductErrors.PriceTooPrecise)]
    public void Create_rejects_invalid_input(string name, string category, double price, string expectedError)
    {
        var ex = Assert.Throws<ProductValidationException>(
            () => Product.Create(name, null, category, (decimal)price, [], new FixedClock(T0)));

        Assert.Contains(expectedError, ex.Errors);
    }

    [Fact]
    public void Create_reports_every_error_at_once()
    {
        var ex = Assert.Throws<ProductValidationException>(
            () => Product.Create("", null, "", -1m, [], new FixedClock(T0)));

        Assert.Equal(3, ex.Errors.Count);
    }

    [Fact]
    public void Update_replaces_editable_fields_and_bumps_updated_at()
    {
        var p = NewLaptop();
        var later = T0.AddMinutes(5);

        p.Update("Laptop Pro 16", null, "laptops", 2499.00m, ["laptop", "16-inch"], new FixedClock(later));

        Assert.Equal("Laptop Pro 16", p.Name);
        Assert.Null(p.Description);
        Assert.Equal("laptops", p.Category);
        Assert.Equal(2499.00m, p.Price);
        Assert.Equal(["laptop", "16-inch"], p.Tags);
        Assert.Equal(later, p.UpdatedAt);
        Assert.Equal(T0, p.CreatedAt);
    }

    [Fact]
    public void Update_keeps_the_id()
    {
        var p = NewLaptop();
        var id = p.Id;

        p.Update("Renamed", null, "computers", 1m, [], new FixedClock(T0.AddMinutes(1)));

        Assert.Equal(id, p.Id);
    }

    [Fact]
    public void Invalid_update_leaves_the_product_unchanged()
    {
        var p = NewLaptop();

        Assert.Throws<ProductValidationException>(
            () => p.Update("", null, "computers", -5m, [], new FixedClock(T0.AddMinutes(1))));

        Assert.Equal("Laptop Pro 14", p.Name);
        Assert.Equal(1899.00m, p.Price);
        Assert.Equal(T0, p.UpdatedAt);
    }

    [Fact]
    public void Restore_rebuilds_a_stored_product_without_new_id_or_timestamps()
    {
        var id = Guid.CreateVersion7(T0);
        var updated = T0.AddHours(1);

        var p = Product.Restore(id, "Laptop", null, "computers", 1m, ["a"], createdAt: T0, updatedAt: updated);

        Assert.Equal(id, p.Id);
        Assert.Equal(T0, p.CreatedAt);
        Assert.Equal(updated, p.UpdatedAt);
    }
}
