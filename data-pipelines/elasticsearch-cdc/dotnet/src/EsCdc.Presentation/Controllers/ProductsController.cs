using EsCdc.Application.Products;
using Microsoft.AspNetCore.Mvc;

namespace EsCdc.Presentation.Controllers;

// Thin controller: parse, call IProductService, shape the response. No logic of its own.
// Writes go to Postgres only; Elasticsearch catches up through CDC, which is what the UI shows.
[ApiController]
[Route("products")]
public sealed class ProductsController(IProductService products) : ControllerBase
{
    [HttpGet]
    public async Task<IEnumerable<ProductResponse>> List(CancellationToken ct) =>
        (await products.ListAsync(ct)).Select(ProductResponse.From);

    // {id} is a string, not Guid: a Guid parameter would turn "not-a-uuid" into a 400 binding
    // error, but the spec wants 404 for it (it can't name an existing product).
    [HttpGet("{id}")]
    public async Task<IActionResult> Get(string id, CancellationToken ct) =>
        Guid.TryParse(id, out var guid) && await products.GetAsync(guid, ct) is { } product
            ? Ok(ProductResponse.From(product))
            : ProductNotFound();

    [HttpPost]
    public async Task<IActionResult> Create(ProductRequest body, CancellationToken ct)
    {
        var product = await products.CreateAsync(body.ToInput(), ct);
        return Created($"/products/{product.Id}", ProductResponse.From(product));
    }

    [HttpPut("{id}")]
    public async Task<IActionResult> Update(string id, ProductRequest body, CancellationToken ct) =>
        Guid.TryParse(id, out var guid) && await products.UpdateAsync(guid, body.ToInput(), ct) is { } product
            ? Ok(ProductResponse.From(product))
            : ProductNotFound();

    [HttpDelete("{id}")]
    public async Task<IActionResult> Delete(string id, CancellationToken ct) =>
        Guid.TryParse(id, out var guid) && await products.DeleteAsync(guid, ct)
            ? NoContent()
            : ProductNotFound();

    private NotFoundObjectResult ProductNotFound() => NotFound(new { error = "product not found" });
}
