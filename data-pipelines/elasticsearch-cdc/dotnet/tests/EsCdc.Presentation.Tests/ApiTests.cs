using System.Net;
using System.Text;
using System.Text.Json;
using EsCdc.Application.Products;
using EsCdc.Domain.Products;

namespace EsCdc.Presentation.Tests;

// The contract in ../api-spec.md, checked over real HTTP against the in-process host.
public sealed class ApiTests : IClassFixture<ApiFactory>
{
    private const string LaptopJson =
        """{"name":"Laptop Pro 14","description":"Thin","category":"computers","price":1899.00,"tags":["laptop"]}""";

    private readonly ApiFactory _factory;
    private readonly HttpClient _http;

    public ApiTests(ApiFactory factory)
    {
        _factory = factory;
        _http = factory.CreateClient();
    }

    private static StringContent Json(string json) => new(json, Encoding.UTF8, "application/json");

    private static async Task<JsonElement> Body(HttpResponseMessage response) =>
        JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;

    private async Task<JsonElement> Create(string json = LaptopJson)
    {
        var response = await _http.PostAsync("/products", Json(json));
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        return await Body(response);
    }

    private static void AssertCors(HttpResponseMessage response) =>
        Assert.Equal("*", response.Headers.GetValues("Access-Control-Allow-Origin").Single());

    // --- health & CORS ---

    [Fact]
    public async Task Health_names_the_implementation()
    {
        var body = await Body(await _http.GetAsync("/health"));

        Assert.Equal("ok", body.GetProperty("status").GetString());
        Assert.Equal("dotnet", body.GetProperty("implementation").GetString());
    }

    [Fact]
    public async Task Every_response_carries_cors_headers_including_errors()
    {
        var request = new HttpRequestMessage(HttpMethod.Get, "/products/not-a-uuid");
        request.Headers.Add("Origin", "http://localhost:3000");

        var response = await _http.SendAsync(request);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        AssertCors(response);
    }

    [Fact]
    public async Task Preflight_allows_the_methods_and_content_type_the_ui_uses()
    {
        var request = new HttpRequestMessage(HttpMethod.Options, "/products/123");
        request.Headers.Add("Origin", "http://localhost:3000");
        request.Headers.Add("Access-Control-Request-Method", "PUT");
        request.Headers.Add("Access-Control-Request-Headers", "content-type");

        var response = await _http.SendAsync(request);

        Assert.True(response.IsSuccessStatusCode);
        AssertCors(response);
        Assert.Contains("PUT", response.Headers.GetValues("Access-Control-Allow-Methods").Single());
    }

    // --- create ---

    [Fact]
    public async Task Create_returns_201_with_backend_owned_fields_in_camelCase()
    {
        var body = await Create();

        Assert.True(Guid.TryParse(body.GetProperty("id").GetString(), out var id));
        Assert.Equal(7, id.Version);
        Assert.Equal("Laptop Pro 14", body.GetProperty("name").GetString());
        Assert.Equal(1899.00m, body.GetProperty("price").GetDecimal());
        Assert.EndsWith("Z", body.GetProperty("updatedAt").GetString()); // UTC, ISO 8601
        Assert.False(body.TryGetProperty("createdAt", out _));          // not in the contract
    }

    [Fact]
    public async Task Create_defaults_missing_tags_and_description()
    {
        var body = await Create("""{"name":"Cable","category":"accessories","price":5}""");

        Assert.Equal(0, body.GetProperty("tags").GetArrayLength());
        Assert.Equal(JsonValueKind.Null, body.GetProperty("description").ValueKind);
    }

    [Theory]
    [InlineData("""{"name":"  ","category":"c","price":1}""", "name is required")]
    [InlineData("""{"name":"n","category":"c","price":-1}""", "price must be >= 0")]
    [InlineData("""{"name":"n","category":"c","price":1.234}""", "price must have at most 2 decimals")]
    [InlineData("""{"name":"n","category":"c"}""", "price")]   // missing required field
    [InlineData("""{"name":null,"category":"c","price":1}""", "name")]
    [InlineData("""{"name":"n",""", "invalid request")]          // malformed body
    public async Task Invalid_create_is_400_with_an_error_message(string json, string expected)
    {
        var response = await _http.PostAsync("/products", Json(json));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Contains(expected, (await Body(response)).GetProperty("error").GetString());
    }

    // --- read ---

    // Order (newest first) is the repository's job, tested in PostgresProductRepositoryTests: two
    // UUID v7 created in the same millisecond have random relative order, so it can't be checked here.
    [Fact]
    public async Task List_returns_created_products()
    {
        var id = (await Create()).GetProperty("id").GetString();

        var ids = (await Body(await _http.GetAsync("/products"))).EnumerateArray()
            .Select(p => p.GetProperty("id").GetString());

        Assert.Contains(id, ids);
    }

    [Fact]
    public async Task Get_returns_the_product()
    {
        var id = (await Create()).GetProperty("id").GetString();

        var body = await Body(await _http.GetAsync($"/products/{id}"));

        Assert.Equal(id, body.GetProperty("id").GetString());
    }

    [Theory]
    [InlineData("0193f5a2-7c4e-7b1a-9d2f-3c8e5a1b4f60")] // valid but unknown
    [InlineData("not-a-uuid")]
    public async Task Get_unknown_or_invalid_id_is_404_with_error(string id)
    {
        var response = await _http.GetAsync($"/products/{id}");

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.False(string.IsNullOrEmpty((await Body(response)).GetProperty("error").GetString()));
    }

    // --- update ---

    [Fact]
    public async Task Update_replaces_editable_fields()
    {
        var id = (await Create()).GetProperty("id").GetString();

        var response = await _http.PutAsync($"/products/{id}",
            Json("""{"name":"Renamed","category":"laptops","price":10,"tags":["sale"]}"""));

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = await Body(response);
        Assert.Equal("Renamed", body.GetProperty("name").GetString());
        Assert.Equal(JsonValueKind.Null, body.GetProperty("description").ValueKind);
        Assert.Equal(id, body.GetProperty("id").GetString());
    }

    [Fact]
    public async Task Update_unknown_is_404_and_invalid_is_400()
    {
        Assert.Equal(HttpStatusCode.NotFound,
            (await _http.PutAsync($"/products/{Guid.CreateVersion7()}", Json(LaptopJson))).StatusCode);

        var id = (await Create()).GetProperty("id").GetString();
        Assert.Equal(HttpStatusCode.BadRequest,
            (await _http.PutAsync($"/products/{id}", Json("""{"name":"","category":"c","price":1}"""))).StatusCode);
    }

    // --- delete ---

    [Fact]
    public async Task Delete_is_204_then_404()
    {
        var id = (await Create()).GetProperty("id").GetString();

        var first = await _http.DeleteAsync($"/products/{id}");
        var second = await _http.DeleteAsync($"/products/{id}");

        Assert.Equal(HttpStatusCode.NoContent, first.StatusCode);
        Assert.Empty(await first.Content.ReadAsByteArrayAsync());
        Assert.Equal(HttpStatusCode.NotFound, second.StatusCode);
    }

    // --- search ---

    [Fact]
    public async Task Search_returns_hits_with_dotted_highlight_keys_kept_as_is()
    {
        var product = Product.Restore(Guid.CreateVersion7(), "Laptop", null, "computers", 1m, [],
            DateTimeOffset.UnixEpoch, DateTimeOffset.UnixEpoch);
        _factory.Search.Result = new SearchResult("lap", 1, 4,
        [
            new SearchHit(product.Id, 10.9, product,
                new Dictionary<string, IReadOnlyList<string>> { ["name.prefix"] = ["<em>Lap</em>top"] }),
        ]);

        var body = await Body(await _http.GetAsync("/search?q=lap&size=5"));

        Assert.Equal("lap", body.GetProperty("query").GetString());
        Assert.Equal(1, body.GetProperty("total").GetInt64());
        Assert.Equal(4, body.GetProperty("tookMs").GetInt64());
        var hit = body.GetProperty("hits")[0];
        Assert.Equal(product.Id.ToString(), hit.GetProperty("id").GetString());
        Assert.Equal(10.9, hit.GetProperty("score").GetDouble());
        Assert.Equal("Laptop", hit.GetProperty("product").GetProperty("name").GetString());
        Assert.Equal("<em>Lap</em>top", hit.GetProperty("highlight").GetProperty("name.prefix")[0].GetString());
        Assert.Contains(("lap", 5), _factory.Search.Calls);
    }

    [Fact]
    public async Task Search_without_q_is_200_with_no_hits()
    {
        var body = await Body(await _http.GetAsync("/search"));

        Assert.Equal(0, body.GetProperty("hits").GetArrayLength());
    }

    [Fact]
    public async Task Unexpected_failure_is_500_with_error_and_cors()
    {
        await using var factory = new ApiFactory();
        factory.Search.Throw = new HttpRequestException("connection refused");
        var request = new HttpRequestMessage(HttpMethod.Get, "/search?q=x");
        request.Headers.Add("Origin", "http://localhost:3000");

        var response = await factory.CreateClient().SendAsync(request);

        Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        AssertCors(response);
        Assert.False(string.IsNullOrEmpty((await Body(response)).GetProperty("error").GetString()));
    }
}
