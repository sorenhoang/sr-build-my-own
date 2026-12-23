using EsCdc.Domain.Products;

namespace EsCdc.Application.Products;

// Port to the products table in Postgres. Implemented in Infrastructure.
// Writes go to Postgres only; getting them into Elasticsearch is the CDC pipeline's job.
public interface IProductRepository
{
    // Newest first (by id descending, which works because ids are UUID v7).
    Task<IReadOnlyList<Product>> ListAsync(CancellationToken ct);
    Task<Product?> GetAsync(Guid id, CancellationToken ct);
    Task AddAsync(Product product, CancellationToken ct);
    Task UpdateAsync(Product product, CancellationToken ct);
    Task<bool> DeleteAsync(Guid id, CancellationToken ct);
}
