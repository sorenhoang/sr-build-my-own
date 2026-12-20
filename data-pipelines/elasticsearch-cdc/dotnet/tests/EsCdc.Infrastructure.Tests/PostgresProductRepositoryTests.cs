using EsCdc.Domain.Products;
using EsCdc.Infrastructure.Postgres;
using Npgsql;

namespace EsCdc.Infrastructure.Tests;

// Integration tests: they need the feature's Postgres running (`docker compose up -d` in the
// feature folder). PG_DSN overrides the connection string, e.g. when 5432 is taken locally.
[Trait("Category", "Integration")]
public sealed class PostgresProductRepositoryTests : IAsyncLifetime
{
    private const string DefaultDsn = "Host=localhost;Port=5432;Username=cdc;Password=cdc;Database=shop";

    // Whole seconds: Postgres stores microseconds, .NET ticks are 100ns, so sub-microsecond
    // parts wouldn't survive the round trip and equality checks would flake.
    private static readonly DateTimeOffset T0 = new(2026, 12, 20, 10, 0, 0, TimeSpan.Zero);
    private static readonly CancellationToken Ct = CancellationToken.None;

    private readonly NpgsqlDataSource _dataSource =
        NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("PG_DSN") ?? DefaultDsn);
    private readonly List<Guid> _created = [];
    private PostgresProductRepository Repo => new(_dataSource);

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private async Task<Product> AddLaptop(DateTimeOffset? at = null, string? description = "Thin aluminium laptop")
    {
        var product = Product.Create(
            $"Test Laptop {Guid.NewGuid():N}", description, "computers", 1899.90m, ["laptop", "test"],
            new FixedClock(at ?? T0));
        await Repo.AddAsync(product, Ct);
        _created.Add(product.Id);
        return product;
    }

    public Task InitializeAsync() => Task.CompletedTask;

    // Tests share the database with the seed data, so each removes only the rows it created.
    public async Task DisposeAsync()
    {
        await using var cmd = _dataSource.CreateCommand("delete from products where id = any($1)");
        cmd.Parameters.Add(new NpgsqlParameter { Value = _created.ToArray() });
        await cmd.ExecuteNonQueryAsync();
        await _dataSource.DisposeAsync();
    }

    [Fact]
    public async Task Add_then_get_round_trips_every_field()
    {
        var added = await AddLaptop();

        var loaded = await Repo.GetAsync(added.Id, Ct);

        Assert.NotNull(loaded);
        Assert.Equal(added.Id, loaded.Id);
        Assert.Equal(added.Name, loaded.Name);
        Assert.Equal("Thin aluminium laptop", loaded.Description);
        Assert.Equal("computers", loaded.Category);
        Assert.Equal(1899.90m, loaded.Price);
        Assert.Equal(["laptop", "test"], loaded.Tags);
        Assert.Equal(T0, loaded.CreatedAt);
        Assert.Equal(T0, loaded.UpdatedAt);
    }

    [Fact]
    public async Task Null_description_round_trips_as_null()
    {
        var added = await AddLaptop(description: null);

        var loaded = await Repo.GetAsync(added.Id, Ct);

        Assert.Null(loaded?.Description);
    }

    [Fact]
    public async Task Get_unknown_id_returns_null()
    {
        Assert.Null(await Repo.GetAsync(Guid.CreateVersion7(), Ct));
    }

    [Fact]
    public async Task List_returns_newest_first()
    {
        var older = await AddLaptop(T0);
        var newer = await AddLaptop(T0.AddSeconds(1));

        var ids = (await Repo.ListAsync(Ct)).Select(p => p.Id).ToList();

        Assert.True(ids.IndexOf(newer.Id) < ids.IndexOf(older.Id));
    }

    [Fact]
    public async Task Update_saves_editable_fields_and_keeps_created_at()
    {
        var product = await AddLaptop();
        var later = T0.AddMinutes(5);
        product.Update("Renamed Laptop", null, "laptops", 1499.00m, ["sale"], new FixedClock(later));

        await Repo.UpdateAsync(product, Ct);
        var loaded = await Repo.GetAsync(product.Id, Ct);

        Assert.NotNull(loaded);
        Assert.Equal("Renamed Laptop", loaded.Name);
        Assert.Null(loaded.Description);
        Assert.Equal("laptops", loaded.Category);
        Assert.Equal(1499.00m, loaded.Price);
        Assert.Equal(["sale"], loaded.Tags);
        Assert.Equal(later, loaded.UpdatedAt);
        Assert.Equal(T0, loaded.CreatedAt);
    }

    [Fact]
    public async Task Delete_reports_whether_a_row_was_removed()
    {
        var product = await AddLaptop();

        Assert.True(await Repo.DeleteAsync(product.Id, Ct));
        Assert.False(await Repo.DeleteAsync(product.Id, Ct));
        Assert.Null(await Repo.GetAsync(product.Id, Ct));
    }
}
