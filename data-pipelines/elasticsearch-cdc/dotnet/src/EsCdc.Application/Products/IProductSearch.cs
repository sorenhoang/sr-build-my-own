using EsCdc.Domain.Products;

namespace EsCdc.Application.Products;

// Read-side port: search-as-you-type over Elasticsearch. Kept separate from ISearchIndex (the CDC
// write side) because the two change for different reasons: query tuning vs. delivery guarantees.
public interface IProductSearch
{
    Task<SearchResult> SearchAsync(string query, int size, CancellationToken ct);
}

// Shapes mirror GET /search in api-spec.md.
public sealed record SearchResult(string Query, long Total, long TookMs, IReadOnlyList<SearchHit> Hits);

// Highlight keys are the ES field that matched (name.prefix, name.infix, name, description);
// fragments are plain text with <em> tags.
public sealed record SearchHit(
    Guid Id,
    double Score,
    Product Product,
    IReadOnlyDictionary<string, IReadOnlyList<string>> Highlight);
