using System.Globalization;
using System.Text;

namespace EsCdc.Infrastructure.Postgres;

// Postgres' text output format → CLR values. Both change-stream plugins send values this way:
// test_decoding (M2) names the type in brackets, pgoutput (M3) sends the type's OID, mapped to the
// same names here. Converting is what keeps a streamed document identical to a snapshot one (which
// Npgsql already typed); a raw "2026-12-21 16:57:14+00" string would be rejected by the date field.
public static class PostgresText
{
    // ponytail: the types this schema uses plus common scalars; anything else stays a string, json
    // and jsonb included (Npgsql reads those as strings too). numeric 'NaN' or beyond decimal's 28
    // digits throws here and in Npgsql alike; map to double or string if a table ever has them.
    public static object? Convert(string type, string text) => type switch
    {
        "uuid" => Guid.Parse(text),
        "numeric" => decimal.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture),
        "smallint" or "integer" or "bigint" => long.Parse(text, CultureInfo.InvariantCulture),
        "real" or "double precision" => double.Parse(text, CultureInfo.InvariantCulture),
        "boolean" => text == "true",
        "timestamp with time zone" => ParseTimestamp(text),
        _ when type.EndsWith("[]", StringComparison.Ordinal) => ParseArray(type[..^2], text),
        _ => text,
    };

    // Postgres' timestamptz output: "2026-12-21 16:57:14.736588+00", offset as +HH or +HH:MM,
    // fraction optional. Sub-tick digits can't occur: Postgres stops at microseconds.
    private static readonly string[] TimestampFormats =
        ["yyyy-MM-dd HH:mm:ss.FFFFFFzz", "yyyy-MM-dd HH:mm:ss.FFFFFFzzz"];

    // 'infinity' / '-infinity' are valid timestamps; Npgsql maps them to the max/min value, so do we.
    public static DateTimeOffset ParseTimestamp(string text) => text switch
    {
        "infinity" => DateTimeOffset.MaxValue,
        "-infinity" => DateTimeOffset.MinValue,
        _ => DateTimeOffset.ParseExact(text, TimestampFormats, CultureInfo.InvariantCulture, DateTimeStyles.None),
    };

    // One-dimensional array literal: {a,"b c","d\"e",NULL}. Elements with spaces, commas, quotes
    // or backslashes are double-quoted with backslash escapes; only an unquoted NULL is SQL NULL.
    // Text-like elements come back as string?[], the same CLR type Npgsql gives the snapshot.
    private static object ParseArray(string elementType, string literal)
    {
        var items = new List<string?>();
        for (var i = 1; i < literal.Length - 1; i++)
        {
            if (literal[i] == '"')
            {
                var item = new StringBuilder();
                for (i++; literal[i] != '"'; i++)
                {
                    if (literal[i] == '\\') i++;
                    item.Append(literal[i]);
                }
                items.Add(item.ToString());
                i++; // past the closing quote, onto the comma (or the closing brace)
            }
            else
            {
                var end = literal.IndexOf(',', i);
                if (end < 0) end = literal.Length - 1;
                var raw = literal[i..end];
                items.Add(raw == "NULL" ? null : raw);
                i = end;
            }
        }

        var converted = items.Select(item => item is null ? null : Convert(elementType, item)).ToArray();
        return converted.All(item => item is null or string) ? converted.Cast<string?>().ToArray() : converted;
    }
}
