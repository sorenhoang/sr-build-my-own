namespace EsCdc.Domain.Products;

// Rich entity: state changes only through Create/Update, which enforce the invariants, so an
// invalid Product can never exist in memory. The clock is injected so tests control time.
public sealed class Product
{
    public Guid Id { get; }
    public string Name { get; private set; }
    public string? Description { get; private set; }
    public string Category { get; private set; }
    public decimal Price { get; private set; }
    public IReadOnlyList<string> Tags { get; private set; }
    public DateTimeOffset CreatedAt { get; }
    public DateTimeOffset UpdatedAt { get; private set; }

    // Every field set here (no parameterless constructor), so the compiler can prove nothing is null.
    private Product(
        Guid id, string name, string? description, string category, decimal price,
        IReadOnlyList<string> tags, DateTimeOffset createdAt, DateTimeOffset updatedAt)
    {
        Id = id;
        Name = name;
        Description = description;
        Category = category;
        Price = price;
        Tags = tags;
        CreatedAt = createdAt;
        UpdatedAt = updatedAt;
    }

    public static Product Create(
        string name, string? description, string category, decimal price,
        IEnumerable<string> tags, TimeProvider clock)
    {
        Validate(name, category, price);
        var now = clock.GetUtcNow();

        // UUID v7 starts with the timestamp, so ids sort by creation time — the api-spec lists
        // products "by id, newest first", and Postgres indexes stay append-mostly (unlike v4).
        return new Product(
            Guid.CreateVersion7(now), name.Trim(), description, category.Trim(), price,
            [.. tags], createdAt: now, updatedAt: now);
    }

    // Rebuilds a product already stored in Postgres. No validation and no new id/timestamps:
    // the data was valid when it was saved, and re-validating would make old rows unreadable
    // if a rule ever got stricter.
    public static Product Restore(
        Guid id, string name, string? description, string category, decimal price,
        IReadOnlyList<string> tags, DateTimeOffset createdAt, DateTimeOffset updatedAt) =>
        new(id, name, description, category, price, tags, createdAt, updatedAt);

    // PUT replaces every editable field, so one method validates them together and reports all
    // errors at once. Validation runs before any assignment: a failed update changes nothing.
    public void Update(
        string name, string? description, string category, decimal price,
        IEnumerable<string> tags, TimeProvider clock)
    {
        Validate(name, category, price);

        Name = name.Trim();
        Description = description;
        Category = category.Trim();
        Price = price;
        Tags = [.. tags];
        UpdatedAt = clock.GetUtcNow();
    }

    private static void Validate(string name, string category, decimal price)
    {
        var errors = new List<string>();
        if (string.IsNullOrWhiteSpace(name))
        {
            errors.Add(ProductErrors.NameRequired);
        }
        if (string.IsNullOrWhiteSpace(category))
        {
            errors.Add(ProductErrors.CategoryRequired);
        }
        if (price < 0)
        {
            errors.Add(ProductErrors.PriceNegative);
        }
        if (decimal.Round(price, 2) != price)
        {
            errors.Add(ProductErrors.PriceTooPrecise);
        }

        if (errors.Count > 0)
        {
            throw new ProductValidationException(errors);
        }
    }
}
