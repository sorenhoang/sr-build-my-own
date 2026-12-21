using System.Net;
using System.Text;
using System.Text.Json;
using EsCdc.Application.Cdc;
using EsCdc.Domain.Changes;

namespace EsCdc.Infrastructure.Elasticsearch;

// Adapter for ISearchIndex: a batch of changes (one transaction, or one snapshot batch) becomes
// _bulk requests, in order.
//
// Idempotency comes from _id = primary key: replaying a change after a crash (at-least-once
// delivery) overwrites the same document instead of adding a duplicate, and deleting a document
// that is already gone is reported as "not_found", not as an error. That's also why a transaction
// split over several requests (or half-applied before a failure) is safe: the caller confirms the
// LSN only after ApplyAsync returns, so a failure anywhere replays the whole transaction.
//
// Index per table: "{prefix}{table}", e.g. "dotnet-" + "products". The index must already exist
// (ElasticsearchIndex.EnsureCreatedAsync); _bulk would otherwise auto-create it with a guessed mapping.
public sealed class ElasticsearchSearchIndex(
    HttpClient http, string indexPrefix, int maxActionsPerBulk = ElasticsearchSearchIndex.DefaultMaxActionsPerBulk)
    : ISearchIndex
{
    // A request over ES's http.max_content_length (100 MB) is rejected on every retry, so a huge
    // transaction sent as one _bulk would stall the pipeline for good. 1000 small documents is a
    // few hundred KB. ponytail: counts actions, not bytes; a table with huge rows needs a byte cap.
    public const int DefaultMaxActionsPerBulk = 1000;

    public async Task ApplyAsync(IReadOnlyList<ChangeEvent> changes, CancellationToken ct)
    {
        // Order matters inside a transaction: a TRUNCATE must wipe only the rows written before it.
        // Truncate can't go in _bulk, so bulk lines are flushed around it.
        var bulk = new StringBuilder();
        var actions = 0;
        foreach (var change in changes)
        {
            var index = indexPrefix + change.Table;
            switch (change)
            {
                case RowInserted c: AppendIndex(bulk, index, c.Key, c.Row); break;
                case RowUpdated { Partial: true } c: AppendMerge(bulk, index, c.Key, c.Row); break;
                case RowUpdated c: AppendIndex(bulk, index, c.Key, c.Row); break;
                case RowDeleted c: AppendLine(bulk, new { delete = new { _index = index, _id = c.Key } }); break;
                case TableTruncated:
                    await SendBulkAsync(bulk, ct);
                    actions = 0;
                    await TruncateAsync(index, ct);
                    continue;
                default:
                    throw new NotSupportedException($"Unknown change: {change.GetType().Name}");
            }

            if (++actions == maxActionsPerBulk)
            {
                await SendBulkAsync(bulk, ct);
                actions = 0;
            }
        }
        await SendBulkAsync(bulk, ct);
    }

    // "index" (not "create") is an upsert: the full new row replaces whatever is stored, which is
    // exactly what both INSERT and UPDATE need.
    private static void AppendIndex(StringBuilder bulk, string index, string key, IReadOnlyDictionary<string, object?> row)
    {
        AppendLine(bulk, new { index = new { _index = index, _id = key } });
        AppendLine(bulk, row);
    }

    // M7: a partial row (unchanged TOAST columns not sent) is merged into the stored document.
    // Replaying it is as harmless as an index: it sets the same fields to the same values.
    // doc_as_upsert: a missing document is created from what we have rather than failing the batch
    // forever. ponytail: that document lacks the unsent columns until the row changes again;
    // REPLICA IDENTITY FULL on the table avoids partial rows altogether, at a WAL cost.
    private static void AppendMerge(StringBuilder bulk, string index, string key, IReadOnlyDictionary<string, object?> row)
    {
        AppendLine(bulk, new { update = new { _index = index, _id = key } });
        AppendLine(bulk, new { doc = row, doc_as_upsert = true });
    }

    // NDJSON: one JSON object per line, and the body must end with a newline.
    private static void AppendLine(StringBuilder bulk, object value) =>
        bulk.Append(JsonSerializer.Serialize(value)).Append('\n');

    private async Task SendBulkAsync(StringBuilder bulk, CancellationToken ct)
    {
        if (bulk.Length == 0) return;

        using var response = await http.PostAsync(
            "_bulk", new StringContent(bulk.ToString(), Encoding.UTF8, "application/x-ndjson"), ct);
        bulk.Clear();
        var body = await response.Content.ReadAsStringAsync(ct);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException($"_bulk failed ({(int)response.StatusCode}): {body}");

        // A 200 only means the request was understood: each item succeeds or fails on its own,
        // and "errors": true says at least one failed. Throwing keeps the LSN unconfirmed, so the
        // whole batch is replayed — safe, because every write is idempotent.
        using var doc = JsonDocument.Parse(body);
        if (!doc.RootElement.GetProperty("errors").GetBoolean()) return;

        var failures = doc.RootElement.GetProperty("items").EnumerateArray()
            .Select(item => item.EnumerateObject().First().Value) // { "index": {...} } → {...}
            .Where(result => result.TryGetProperty("error", out _))
            .Select(result => $"{result.GetProperty("_id").GetString()}: " +
                              $"{result.GetProperty("error").GetProperty("reason").GetString()}");
        throw new HttpRequestException($"_bulk rejected changes: {string.Join("; ", failures)}");
    }

    private async Task TruncateAsync(string index, CancellationToken ct)
    {
        // delete_by_query only sees searchable documents; writes from the bulk just sent stay
        // invisible until a refresh (default every 1s), so without this they'd survive the truncate.
        using var refresh = await http.PostAsync($"{index}/_refresh", null, ct);
        if (refresh.StatusCode == HttpStatusCode.NotFound) return; // no index → nothing to truncate
        refresh.EnsureSuccessStatusCode();

        // conflicts=proceed: a document changed mid-delete is skipped instead of aborting the call.
        using var response = await http.PostAsync(
            $"{index}/_delete_by_query?conflicts=proceed&refresh=true",
            new StringContent("""{"query":{"match_all":{}}}""", Encoding.UTF8, "application/json"), ct);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException(
                $"Truncating '{index}' failed ({(int)response.StatusCode}): {await response.Content.ReadAsStringAsync(ct)}");
    }
}
