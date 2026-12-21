using EsCdc.Application.Products;
using EsCdc.Domain.Products;

namespace EsCdc.Presentation.Controllers;

// Wire shapes from ../api-spec.md. Kept apart from Product so the contract can't drift when the
// entity changes (e.g. createdAt exists on Product but is not part of the API).

// POST/PUT body. `required` makes System.Text.Json reject a body that omits the field, and
// RespectNullableAnnotations (Program.cs) rejects an explicit null for a non-nullable one;
// both surface as a 400. Business rules (blank name, negative price) stay in the entity.
public sealed class ProductRequest
{
    public required string Name { get; init; }
    public string? Description { get; init; }
    public required string Category { get; init; }
    public required decimal Price { get; init; }
    public IReadOnlyList<string>? Tags { get; init; }

    public ProductInput ToInput() => new(Name, Description, Category, Price, Tags);
}

// UpdatedAt as a UTC DateTime: System.Text.Json writes it with a "Z" suffix, while a
// DateTimeOffset would come out as "+00:00".
public sealed record ProductResponse(
    Guid Id, string Name, string? Description, string Category, decimal Price,
    IReadOnlyList<string> Tags, DateTime UpdatedAt)
{
    public static ProductResponse From(Product p) =>
        new(p.Id, p.Name, p.Description, p.Category, p.Price, p.Tags, p.UpdatedAt.UtcDateTime);
}

// Highlight keys ("name.prefix") are dictionary keys, which the camelCase policy leaves alone.
public sealed record SearchHitResponse(
    Guid Id, double Score, ProductResponse Product, IReadOnlyDictionary<string, IReadOnlyList<string>> Highlight);

public sealed record SearchResponse(string Query, long Total, long TookMs, IReadOnlyList<SearchHitResponse> Hits)
{
    public static SearchResponse From(SearchResult r) =>
        new(r.Query, r.Total, r.TookMs,
            [.. r.Hits.Select(h => new SearchHitResponse(h.Id, h.Score, ProductResponse.From(h.Product), h.Highlight))]);
}
