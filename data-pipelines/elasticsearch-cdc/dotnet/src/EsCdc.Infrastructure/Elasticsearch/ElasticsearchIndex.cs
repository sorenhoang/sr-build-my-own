using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using EsCdc.Domain.Changes;

namespace EsCdc.Infrastructure.Elasticsearch;

// Creates the products index with the analyzers search needs. Plain HttpClient + JSON instead
// of the official client: the REST calls are the thing worth seeing.
//
// Document fields keep the Postgres column names (created_at, not createdAt), so the CDC sink can
// index a row as-is; mapping to the API's camelCase happens only when search results are read.
public sealed class ElasticsearchIndex(HttpClient http, string name)
{
    public string Name => name;

    // Three ways to match a product name, one sub-field each:
    //   name         standard words; fuzzy queries catch typos ("laptp" → Laptop)
    //   name.prefix  edge_ngram 2..15: "La","Lap",... → typing "lap" finds Laptop.
    //                search_analyzer standard: the query itself must NOT be n-grammed, or "lap"
    //                would become "la","lap" and match every name starting with "la".
    //   name.infix   ngram 3..3: "lap","apt","pto","top" → "top" finds Laptop.
    //                Here the query IS n-grammed with the same analyzer ("apto" → "apt","pto"),
    //                so a substring longer than 3 still matches; search requires all its grams
    //                (operator "and"). Fixed 3-grams keep the index small and stay inside the
    //                default index.max_ngram_diff of 1, so that setting isn't needed.
    // token_chars letter+digit: spaces and punctuation split tokens, so no gram spans two words.
    // scaled_float ×100 stores prices as integers of cents: exact for 2 decimals, no float noise.
    // "dynamic": false (M7, was strict): a column added by ALTER TABLE is kept in _source but not
    // indexed, instead of every later write being rejected until the mapping is updated. To search
    // it: add it to the mapping, then _update_by_query. Mapped fields still reject wrong types.
    private const string Definition = """
        {
          "settings": {
            "analysis": {
              "tokenizer": {
                "prefix_tokenizer": { "type": "edge_ngram", "min_gram": 2, "max_gram": 15, "token_chars": ["letter", "digit"] },
                "infix_tokenizer":  { "type": "ngram",      "min_gram": 3, "max_gram": 3,  "token_chars": ["letter", "digit"] }
              },
              "analyzer": {
                "prefix_analyzer": { "tokenizer": "prefix_tokenizer", "filter": ["lowercase"] },
                "infix_analyzer":  { "tokenizer": "infix_tokenizer",  "filter": ["lowercase"] }
              }
            }
          },
          "mappings": {
            "dynamic": false,
            "properties": {
              "id":          { "type": "keyword" },
              "name": {
                "type": "text",
                "fields": {
                  "prefix": { "type": "text", "analyzer": "prefix_analyzer", "search_analyzer": "standard" },
                  "infix":  { "type": "text", "analyzer": "infix_analyzer" }
                }
              },
              "description": { "type": "text" },
              "category":    { "type": "keyword" },
              "price":       { "type": "scaled_float", "scaling_factor": 100 },
              "tags":        { "type": "keyword" },
              "created_at":  { "type": "date" },
              "updated_at":  { "type": "date" }
            }
          }
        }
        """;

    // Idempotent: a second call finds the index and returns. Only that exact 400 counts as success;
    // a broken mapping is also a 400 and must fail loudly.
    // ponytail: never updates an existing index; after changing Definition, delete the index and re-snapshot.
    public async Task EnsureCreatedAsync(CancellationToken ct)
    {
        using var response = await http.PutAsync(
            name, new StringContent(Definition, Encoding.UTF8, "application/json"), ct);
        if (response.IsSuccessStatusCode) return;

        // Read the body before deciding: ES puts the reason in error.type.
        var body = await response.Content.ReadAsStringAsync(ct);
        if (response.StatusCode == HttpStatusCode.BadRequest && ErrorType(body) == "resource_already_exists_exception")
            return;

        throw new HttpRequestException($"Creating index '{name}' failed ({(int)response.StatusCode}): {body}");
    }

    // M6: "the initial load into this index finished, for this slot", kept in the mapping's _meta
    // (free-form, allowed even with dynamic: strict). Living in the index means that deleting the
    // index also forgets the load, so the next start loads again. The LSN is for humans.
    // Written only after the last snapshot batch, so a load cut short (crash, stop, ES down) leaves
    // no marker and is redone from a fresh slot.
    public async Task MarkSnapshotAsync(string slot, Lsn consistentPoint, CancellationToken ct)
    {
        var meta = new JsonObject
        {
            ["_meta"] = new JsonObject
            {
                ["cdc_snapshot"] = new JsonObject { ["slot"] = slot, ["lsn"] = consistentPoint.ToString() },
            },
        };
        using var response = await http.PutAsync(
            $"{name}/_mapping", new StringContent(meta.ToJsonString(), Encoding.UTF8, "application/json"), ct);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException(
                $"Marking the snapshot of '{name}' failed ({(int)response.StatusCode}): {await response.Content.ReadAsStringAsync(ct)}");
    }

    public async Task<bool> HasSnapshotAsync(string slot, CancellationToken ct)
    {
        using var response = await http.GetAsync($"{name}/_mapping", ct);
        if (response.StatusCode == HttpStatusCode.NotFound) return false;
        response.EnsureSuccessStatusCode();

        var mapping = JsonNode.Parse(await response.Content.ReadAsStringAsync(ct));
        return (string?)mapping?[name]?["mappings"]?["_meta"]?["cdc_snapshot"]?["slot"] == slot;
    }

    private static string? ErrorType(string body)
    {
        try
        {
            using var doc = JsonDocument.Parse(body);
            return doc.RootElement.GetProperty("error").GetProperty("type").GetString();
        }
        catch (Exception e) when (e is JsonException or KeyNotFoundException or InvalidOperationException)
        {
            return null; // not an ES error document (e.g. a proxy's HTML page)
        }
    }
}
