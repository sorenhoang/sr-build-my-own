using EsCdc.Domain.Products;

namespace EsCdc.Application.Products;

// Product use cases as called by the API endpoints. Registered as
// AddScoped<IProductService, ProductService>() in AddApplication().
public interface IProductService
{
    Task<IReadOnlyList<Product>> ListAsync(CancellationToken ct);
    Task<Product?> GetAsync(Guid id, CancellationToken ct);

    // Throws ProductValidationException on invalid input (→ 400).
    Task<Product> CreateAsync(ProductInput input, CancellationToken ct);

    // Returns null when the product doesn't exist (→ 404); throws ProductValidationException (→ 400).
    Task<Product?> UpdateAsync(Guid id, ProductInput input, CancellationToken ct);

    // Returns false when the product didn't exist (→ 404).
    Task<bool> DeleteAsync(Guid id, CancellationToken ct);

    // Blank query → no hits; size defaults to 10, clamped to 1..50.
    Task<SearchResult> SearchAsync(string? query, int? size, CancellationToken ct);
}
