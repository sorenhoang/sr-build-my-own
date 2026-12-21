using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using EsCdc.Application.Products;
using EsCdc.Domain.Products;

namespace EsCdc.Infrastructure.Elasticsearch;

// Adapter for IProductSearch: one _search request, results mapped back to Product.
public sealed class ElasticsearchProductSearch(HttpClient http, string index) : IProductSearch
{
    public async Task<SearchResult> SearchAsync(string query, int size, CancellationToken ct)
    {
        using var response = await http.PostAsync(
            $"{index}/_search",
            new StringContent(BuildQuery(query, size), Encoding.UTF8, "application/json"), ct);
        var body = await response.Content.ReadAsStringAsync(ct);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException($"Search on '{index}' failed ({(int)response.StatusCode}): {body}");

        using var doc = JsonDocument.Parse(body);
        var root = doc.RootElement;
        var hits = root.GetProperty("hits");
        return new SearchResult(
            query,
            hits.GetProperty("total").GetProperty("value").GetInt64(),
            root.GetProperty("took").GetInt64(),
            hits.GetProperty("hits").EnumerateArray().Select(ReadHit).ToList());
    }

    // One "should" clause per way of matching; a document needs any one of them, and the boosts
    // decide the order when several match:
    //   name.prefix ×3  the user is typing the start of a word: the strongest signal.
    //   name        ×2  whole words, fuzziness AUTO (1 typo from 3 chars, 2 from 6).
    //   name.infix  ×1  substring; operator "and" because the query is cut into 3-grams too, and
    //                   every gram must match, or "skto" would match anything containing "kto".
    //   description ×1  plain full text.
    // Highlight keys are the fields above; require_field_match (the default) means a field is
    // only highlighted if its own clause matched, which is what the UI's badges show.
    // JsonNode instead of a string template: the user's text gets escaped properly.
    private static string BuildQuery(string query, int size) => new JsonObject
    {
        ["size"] = size,
        ["query"] = new JsonObject
        {
            ["bool"] = new JsonObject
            {
                ["should"] = new JsonArray(
                    Match("name.prefix", query, 3, new JsonObject { ["operator"] = "and" }),
                    Match("name", query, 2, new JsonObject { ["fuzziness"] = "AUTO" }),
                    Match("name.infix", query, 1, new JsonObject { ["operator"] = "and" }),
                    Match("description", query, 1, new JsonObject())),
            },
        },
        ["highlight"] = new JsonObject
        {
            // number_of_fragments 0: return the whole (short) field with tags, not snippets.
            ["fields"] = new JsonObject
            {
                ["name.prefix"] = new JsonObject { ["number_of_fragments"] = 0 },
                ["name.infix"] = new JsonObject { ["number_of_fragments"] = 0 },
                ["name"] = new JsonObject { ["number_of_fragments"] = 0 },
                ["description"] = new JsonObject { ["number_of_fragments"] = 0 },
            },
        },
    }.ToJsonString();

    private static JsonObject Match(string field, string query, double boost, JsonObject options)
    {
        options["query"] = query;
        options["boost"] = boost;
        return new JsonObject { ["match"] = new JsonObject { [field] = options } };
    }

    private static SearchHit ReadHit(JsonElement hit)
    {
        var source = hit.GetProperty("_source");
        var product = Product.Restore(
            id: source.GetProperty("id").GetGuid(),
            name: source.GetProperty("name").GetString()!,
            description: source.GetProperty("description").GetString(), // JSON null → null
            category: source.GetProperty("category").GetString()!,
            price: source.GetProperty("price").GetDecimal(),
            tags: source.GetProperty("tags").EnumerateArray().Select(t => t.GetString()!).ToList(),
            createdAt: source.GetProperty("created_at").GetDateTimeOffset(),
            updatedAt: source.GetProperty("updated_at").GetDateTimeOffset());

        var highlight = new Dictionary<string, IReadOnlyList<string>>();
        if (hit.TryGetProperty("highlight", out var fields))
        {
            foreach (var field in fields.EnumerateObject())
                highlight[field.Name] = field.Value.EnumerateArray().Select(f => f.GetString()!).ToList();
        }

        return new SearchHit(product.Id, hit.GetProperty("_score").GetDouble(), product, highlight);
    }
}
