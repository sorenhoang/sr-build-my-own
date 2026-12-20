using EsCdc.Domain.Products;

namespace EsCdc.Application.Products;

// What the client sends on POST/PUT: every editable field, nothing the backend owns (id, timestamps).
// Tags may be omitted in JSON, so null is allowed here and normalised to [].
public sealed record ProductInput(
    string Name,
    string? Description,
    string Category,
    decimal Price,
    IReadOnlyList<string>? Tags);

// Product use cases behind the API. One class instead of one handler per use case: each method is
// a few lines, and a mediator would only add indirection. Validation lives in the Product entity;
// ProductValidationException bubbles up for Presentation to turn into a 400.
public sealed class ProductService(IProductRepository products, IProductSearch search, TimeProvider clock)
    : IProductService
{
    public const int DefaultSearchSize = 10;
    public const int MaxSearchSize = 50;

    public Task<IReadOnlyList<Product>> ListAsync(CancellationToken ct) => products.ListAsync(ct);

    public Task<Product?> GetAsync(Guid id, CancellationToken ct) => products.GetAsync(id, ct);

    public async Task<Product> CreateAsync(ProductInput input, CancellationToken ct)
    {
        var product = Product.Create(
            input.Name, input.Description, input.Category, input.Price, input.Tags ?? [], clock);
        await products.AddAsync(product, ct);
        return product;
    }

    // Returns null when the product doesn't exist (→ 404).
    // ponytail: read-modify-write with last-write-wins; add an updated_at check if concurrent edits matter.
    public async Task<Product?> UpdateAsync(Guid id, ProductInput input, CancellationToken ct)
    {
        var product = await products.GetAsync(id, ct);
        if (product is null)
        {
            return null;
        }

        product.Update(input.Name, input.Description, input.Category, input.Price, input.Tags ?? [], clock);
        await products.UpdateAsync(product, ct);
        return product;
    }

    public Task<bool> DeleteAsync(Guid id, CancellationToken ct) => products.DeleteAsync(id, ct);

    // api-spec: empty q → no hits; size defaults to 10, max 50.
    public Task<SearchResult> SearchAsync(string? query, int? size, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(query))
        {
            return Task.FromResult(new SearchResult(query ?? "", Total: 0, TookMs: 0, Hits: []));
        }

        var clamped = Math.Clamp(size ?? DefaultSearchSize, 1, MaxSearchSize);
        return search.SearchAsync(query, clamped, ct);
    }
}
