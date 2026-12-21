using EsCdc.Application.Products;
using Microsoft.AspNetCore.Mvc;

namespace EsCdc.Presentation.Controllers;

// Reads Elasticsearch only, never falls back to Postgres (api-spec.md).
[ApiController]
[Route("search")]
public sealed class SearchController(IProductService products) : ControllerBase
{
    [HttpGet]
    public async Task<SearchResponse> Search(string? q, int? size, CancellationToken ct) =>
        SearchResponse.From(await products.SearchAsync(q, size, ct));
}
