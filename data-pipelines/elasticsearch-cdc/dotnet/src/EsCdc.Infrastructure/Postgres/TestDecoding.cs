using System.Globalization;
using System.Text;
using EsCdc.Domain.Changes;

namespace EsCdc.Infrastructure.Postgres;

// Parser for test_decoding, the text output plugin that ships with Postgres (M2). Lines look like:
//
//   BEGIN 757
//   table public.products: INSERT: id[uuid]:'01a2…' name[text]:'O''Brien' description[text]:null price[numeric]:12.50
//   table public.products: DELETE: id[uuid]:'01a2…'
//   COMMIT 757 (at 2026-12-21 16:57:14.737104+00)
//
// Every value is text: Postgres' output format for its type, with the type name in brackets.
// PostgresText converts by that name, so a streamed document matches a snapshot one.
//
// test_decoding is meant for humans and tests, not production: it's slow to produce and parse, and
// its format isn't a stable contract. M3 replaces it with pgoutput, the binary plugin.
public static class TestDecoding
{
    public static uint ParseBegin(string data) => uint.Parse(data.AsSpan("BEGIN ".Length), CultureInfo.InvariantCulture);

    // Needs the slot option include-timestamp=1 for the "(at …)" part.
    public static (uint Xid, DateTimeOffset CommittedAt) ParseCommit(string data)
    {
        var open = data.IndexOf(" (at ", StringComparison.Ordinal);
        var xid = uint.Parse(data.AsSpan("COMMIT ".Length, open - "COMMIT ".Length), CultureInfo.InvariantCulture);
        return (xid, PostgresText.ParseTimestamp(data[(open + " (at ".Length)..^1]));
    }

    // keyColumn: test_decoding doesn't mark the primary key, so the caller names it.
    public static ChangeEvent ParseChange(string data, string keyColumn)
    {
        // "table public.products: INSERT: …"; the index is named after the table, not the schema.
        var nameEnd = data.IndexOf(": ", "table ".Length, StringComparison.Ordinal);
        var qualified = data["table ".Length..nameEnd];
        var table = qualified[(qualified.LastIndexOf('.') + 1)..];

        var opStart = nameEnd + 2;
        var opEnd = data.IndexOf(':', opStart);
        var op = data[opStart..opEnd];
        var tuple = data[(opEnd + 1)..].TrimStart();

        switch (op)
        {
            case "TRUNCATE":
                return new TableTruncated(table);
            case "DELETE":
                var key = ParseColumns(tuple);
                return new RowDeleted(table, KeyOf(key, keyColumn, data));
            case "INSERT":
            {
                var row = ParseColumns(tuple);
                return new RowInserted(table, KeyOf(row, keyColumn, data), row);
            }
            case "UPDATE":
            {
                // A key change prints "old-key: … new-tuple: …"; the new tuple is what to index.
                const string newTuple = "new-tuple: ";
                var at = tuple.IndexOf(newTuple, StringComparison.Ordinal);
                var row = ParseColumns(at < 0 ? tuple : tuple[(at + newTuple.Length)..]);
                return new RowUpdated(table, KeyOf(row, keyColumn, data), row);
            }
            default:
                throw new FormatException($"Unknown test_decoding operation '{op}': {data}");
        }
    }

    // Same text as Guid.ToString() / Postgres' uuid output, so stream and snapshot share the _id.
    private static string KeyOf(Dictionary<string, object?> row, string keyColumn, string data) =>
        row.TryGetValue(keyColumn, out var key) && key is not null
            ? key.ToString()!
            : throw new FormatException($"No '{keyColumn}' in change (REPLICA IDENTITY NOTHING?): {data}");

    // name[type]:value pairs separated by spaces. A type may itself contain brackets and spaces
    // ("text[]", "timestamp with time zone"), so it ends at the first "]:".
    private static Dictionary<string, object?> ParseColumns(string s)
    {
        var row = new Dictionary<string, object?>();
        var i = 0;
        while (i < s.Length)
        {
            if (s[i] == ' ') { i++; continue; }

            var typeStart = s.IndexOf('[', i);
            var name = s[i..typeStart];
            var typeEnd = s.IndexOf("]:", typeStart, StringComparison.Ordinal);
            var type = s[(typeStart + 1)..typeEnd];
            i = typeEnd + 2;

            if (s[i] == '\'')
            {
                // Quoted: runs to the next lone quote; a doubled '' is a literal quote.
                var value = new StringBuilder();
                for (i++; ; i++)
                {
                    if (s[i] != '\'') { value.Append(s[i]); continue; }
                    if (i + 1 < s.Length && s[i + 1] == '\'') { value.Append('\''); i++; continue; }
                    i++;
                    break;
                }
                row[name] = PostgresText.Convert(type, value.ToString());
            }
            else
            {
                // Unquoted: numbers, booleans, null, and test_decoding's own markers.
                var end = s.IndexOf(' ', i);
                if (end < 0) end = s.Length;
                var raw = s[i..end];
                i = end;
                row[name] = raw switch
                {
                    "null" => null,
                    "unchanged-toast-datum" => throw new NotSupportedException(
                        $"Column '{name}' is an unchanged TOAST value: the change doesn't carry it, " +
                        "so indexing the row would blank it. Needs REPLICA IDENTITY FULL or a merge (M7)."),
                    _ => PostgresText.Convert(type, raw),
                };
            }
        }
        return row;
    }
}
