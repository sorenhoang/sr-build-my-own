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
//
// M8, every item of a _bulk response falls in one of three groups:
// - 409 version conflict: Elasticsearch already holds a newer version of the document. Skipped;
//   that's external versioning doing its job.
// - 429 / 5xx: overloaded or unavailable, may pass later. Throw, so the transaction is retried.
// - any other 4xx: the change itself is malformed (e.g. a value the mapping can't parse) and will
//   fail on every retry, stalling every transaction behind it. Written to "{prefix}dead-letter"
//   with the error and the row, so nothing is lost silently and the pipeline moves on.
public sealed class ElasticsearchSearchIndex(
    HttpClient http, string indexPrefix, int maxActionsPerBulk = ElasticsearchSearchIndex.DefaultMaxActionsPerBulk)
    : ISearchIndex
{
    // A request over ES's http.max_content_length (100 MB) is rejected on every retry, so a huge
    // transaction sent as one _bulk would stall the pipeline for good. 1000 small documents is a
    // few hundred KB. ponytail: counts actions, not bytes; a table with huge rows needs a byte cap.
    public const int DefaultMaxActionsPerBulk = 1000;

    public string DeadLetterIndex => indexPrefix + "dead-letter";

    public async Task ApplyAsync(IReadOnlyList<ChangeEvent> changes, Lsn version, CancellationToken ct)
    {
        // Order matters inside a transaction: a TRUNCATE must wipe only the rows written before it.
        // Truncate can't go in _bulk, so bulk lines are flushed around it.
        var bulk = new Bulk(version);
        foreach (var change in changes)
        {
            var index = indexPrefix + change.Table;
            switch (change)
            {
                case RowInserted c: bulk.Index(index, c.Key, c.Row, change); break;
                case RowUpdated { Partial: true } c: bulk.Merge(index, c.Key, c.Row, change); break;
                case RowUpdated c: bulk.Index(index, c.Key, c.Row, change); break;
                case RowDeleted c: bulk.Delete(index, c.Key, change); break;
                case TableTruncated:
                    await SendBulkAsync(bulk, ct);
                    await TruncateAsync(index, ct);
                    continue;
                default:
                    throw new NotSupportedException($"Unknown change: {change.GetType().Name}");
            }

            if (bulk.Changes.Count == maxActionsPerBulk) await SendBulkAsync(bulk, ct);
        }
        await SendBulkAsync(bulk, ct);
    }

    // One _bulk request body plus the change behind each action, to find the change an item
    // result refers to (results come back in request order).
    private sealed class Bulk(Lsn version)
    {
        public readonly StringBuilder Body = new();
        public readonly List<ChangeEvent> Changes = [];
        public Lsn Version => version;

        // "index" (not "create") is an upsert: the full new row replaces whatever is stored, which
        // is exactly what both INSERT and UPDATE need.
        //
        // M8: version = commit LSN, external_gte: Elasticsearch keeps the highest version it has
        // seen per document and rejects a lower one with a 409. LSNs only grow, so a replayed or
        // late write can never move a document back in time. "gte", not "external": one
        // transaction can write a row twice under the same LSN, and a replay repeats it again.
        public void Index(string index, string key, IReadOnlyDictionary<string, object?> row, ChangeEvent change)
        {
            Add(new { index = new { _index = index, _id = key, version = version.Value, version_type = "external_gte" } }, change);
            Line(row);
        }

        // A delete keeps a tombstone with its version, so a late older write can't resurrect the
        // document. ponytail: only for index.gc_deletes (60s); after that an older write would.
        public void Delete(string index, string key, ChangeEvent change) =>
            Add(new { delete = new { _index = index, _id = key, version = version.Value, version_type = "external_gte" } }, change);

        // M7: a partial row (unchanged TOAST columns not sent) is merged into the stored document.
        // Replaying it is as harmless as an index: it sets the same fields to the same values.
        // doc_as_upsert: a missing document is created from what we have rather than failing the
        // batch forever. ponytail: that document lacks the unsent columns until the row changes
        // again; REPLICA IDENTITY FULL on the table avoids partial rows altogether, at a WAL cost.
        // ponytail (M8): the update API has no external versioning, so a merge is unversioned and
        // bumps the internal version by 1. Harmless across transactions (LSNs grow by far more),
        // but a full write, merge, full write of one row in one transaction gets a 409 on the
        // last write and loses it; coalescing a transaction's changes per row would fix that.
        public void Merge(string index, string key, IReadOnlyDictionary<string, object?> row, ChangeEvent change)
        {
            Add(new { update = new { _index = index, _id = key } }, change);
            Line(new { doc = row, doc_as_upsert = true });
        }

        private void Add(object action, ChangeEvent change)
        {
            Line(action);
            Changes.Add(change);
        }

        // NDJSON: one JSON object per line, and the body must end with a newline.
        public void Line(object value) => Body.Append(JsonSerializer.Serialize(value)).Append('\n');

        public void Clear()
        {
            Body.Clear();
            Changes.Clear();
        }
    }

    private async Task SendBulkAsync(Bulk bulk, CancellationToken ct)
    {
        if (bulk.Changes.Count == 0) return;

        var body = await PostBulkAsync(bulk.Body.ToString(), ct);
        var sent = bulk.Changes.ToList();
        bulk.Clear();

        // A 200 only means the request was understood: each item succeeds or fails on its own,
        // and "errors": true says at least one failed.
        using var doc = JsonDocument.Parse(body);
        if (!doc.RootElement.GetProperty("errors").GetBoolean()) return;

        var transient = new List<string>();
        var deadLetters = new Bulk(bulk.Version);
        foreach (var (item, change) in doc.RootElement.GetProperty("items").EnumerateArray().Zip(sent))
        {
            var result = item.EnumerateObject().First(); // { "index": {...} } → "index", {...}
            if (!result.Value.TryGetProperty("error", out var error)) continue;

            var status = result.Value.GetProperty("status").GetInt32();
            var id = result.Value.GetProperty("_id").GetString();
            var reason = $"{error.GetProperty("type").GetString()}: {error.GetProperty("reason").GetString()}";
            if (status == 409) continue; // a newer version is already there
            if (status is 429 or >= 500)
            {
                transient.Add($"{id}: {reason}");
                continue;
            }

            var index = result.Value.GetProperty("_index").GetString();
            // _id = version + document: a replayed transaction overwrites its own dead letter.
            deadLetters.Line(new { index = new { _index = DeadLetterIndex, _id = $"{bulk.Version.Value}:{index}:{id}" } });
            deadLetters.Line(new
            {
                index,
                key = id,
                operation = result.Name,
                lsn = bulk.Version.ToString(),
                error = reason,
                // As a string: its fields may be exactly what a mapping rejects.
                document = change switch
                {
                    RowInserted c => JsonSerializer.Serialize(c.Row),
                    RowUpdated c => JsonSerializer.Serialize(c.Row),
                    _ => null,
                },
                at = DateTimeOffset.UtcNow,
            });
        }

        // Dead letters first: if that write fails, the retry brings the rejected changes back.
        if (deadLetters.Body.Length > 0)
        {
            using var written = JsonDocument.Parse(await PostBulkAsync(deadLetters.Body.ToString(), ct));
            if (written.RootElement.GetProperty("errors").GetBoolean())
                throw new HttpRequestException($"Writing dead letters failed: {written.RootElement}");
        }
        // Throwing keeps the LSN unconfirmed, so the whole batch is replayed — safe, because every
        // write is idempotent and versioned.
        if (transient.Count > 0)
            throw new HttpRequestException($"_bulk rejected changes: {string.Join("; ", transient)}");
    }

    private async Task<string> PostBulkAsync(string body, CancellationToken ct)
    {
        using var response = await http.PostAsync(
            "_bulk", new StringContent(body, Encoding.UTF8, "application/x-ndjson"), ct);
        var text = await response.Content.ReadAsStringAsync(ct);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException($"_bulk failed ({(int)response.StatusCode}): {text}");
        return text;
    }

    // For the status endpoint. A missing index is zero: nothing was ever rejected.
    public async Task<long> DeadLetterCountAsync(CancellationToken ct)
    {
        using var response = await http.GetAsync($"{DeadLetterIndex}/_count", ct);
        if (response.StatusCode == HttpStatusCode.NotFound) return 0;
        response.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
        return doc.RootElement.GetProperty("count").GetInt64();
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
