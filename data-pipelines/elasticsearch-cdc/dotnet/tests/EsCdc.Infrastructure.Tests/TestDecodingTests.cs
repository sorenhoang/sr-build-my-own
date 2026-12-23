using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Postgres;

namespace EsCdc.Infrastructure.Tests;

// Unit tests on real test_decoding lines (captured from Postgres 18), no database needed.
public class TestDecodingTests
{
    private const string Id = "01a29989-30f0-7eda-ab66-094a85cb808d";

    private const string InsertLine =
        "table public.products: INSERT: id[uuid]:'" + Id + "' name[text]:'Demo O''Brien Lamp' " +
        "description[text]:null category[text]:'lighting' price[numeric]:12.50 " +
        """tags[text[]]:'{desk,"warm light"}' """ +
        "created_at[timestamp with time zone]:'2026-12-21 16:57:14.736588+00' " +
        "updated_at[timestamp with time zone]:'2026-12-21 16:57:14+00'";

    [Fact]
    public void Insert_becomes_RowInserted_with_typed_values()
    {
        var change = Assert.IsType<RowInserted>(TestDecoding.ParseChange(InsertLine, "id"));

        Assert.Equal("products", change.Table); // schema dropped: index is "{prefix}products"
        Assert.Equal(Id, change.Key);
        var row = change.Row;
        Assert.Equal(Guid.Parse(Id), row["id"]);
        Assert.Equal("Demo O'Brien Lamp", row["name"]);              // '' unescaped
        Assert.Null(row["description"]);
        Assert.Equal(12.50m, row["price"]);
        Assert.Equal(new[] { "desk", "warm light" }, row["tags"]);
        Assert.Equal(new DateTimeOffset(2026, 12, 21, 16, 57, 14, TimeSpan.Zero).AddTicks(7365880), row["created_at"]);
        Assert.Equal(new DateTimeOffset(2026, 12, 21, 16, 57, 14, TimeSpan.Zero), row["updated_at"]);
    }

    [Fact]
    public void Update_becomes_RowUpdated()
    {
        var change = TestDecoding.ParseChange(InsertLine.Replace("INSERT:", "UPDATE:"), "id");

        Assert.Equal(Id, Assert.IsType<RowUpdated>(change).Key);
    }

    // A primary-key change prints the old key first; the document to write is the new tuple.
    // ponytail: the document under the old key is left behind; delete it when PK changes matter.
    [Fact]
    public void Update_that_changes_the_key_uses_the_new_tuple()
    {
        var line = "table public.products: UPDATE: old-key: id[uuid]:'00000000-0000-0000-0000-000000000001' " +
                   "new-tuple: id[uuid]:'" + Id + "' name[text]:'n'";

        var change = Assert.IsType<RowUpdated>(TestDecoding.ParseChange(line, "id"));

        Assert.Equal(Id, change.Key);
        Assert.Equal(["id", "name"], change.Row.Keys);
    }

    [Fact]
    public void Delete_carries_only_the_key()
    {
        var change = TestDecoding.ParseChange($"table public.products: DELETE: id[uuid]:'{Id}'", "id");

        Assert.Equal(new RowDeleted("products", Id), change);
    }

    [Fact]
    public void Truncate_becomes_TableTruncated()
    {
        Assert.Equal(new TableTruncated("products"),
            TestDecoding.ParseChange("table public.products: TRUNCATE: (no-flags)", "id"));
    }

    [Theory]
    [InlineData("{}", new string[0])]
    [InlineData("{a,b}", new[] { "a", "b" })]
    [InlineData("""{"with space","quote\"inside","comma,inside","back\\slash"}""",
        new[] { "with space", "quote\"inside", "comma,inside", "back\\slash" })]
    public void Text_arrays_are_parsed(string literal, string[] expected)
    {
        var line = $"table public.products: INSERT: id[uuid]:'{Id}' tags[text[]]:'{literal}'";

        var row = Assert.IsType<RowInserted>(TestDecoding.ParseChange(line, "id")).Row;

        Assert.Equal(expected, row["tags"]);
    }

    [Fact]
    public void Array_NULL_element_becomes_null()
    {
        var line = $"table public.products: INSERT: id[uuid]:'{Id}' tags[text[]]:'{{a,NULL,\"NULL\"}}'";

        var row = Assert.IsType<RowInserted>(TestDecoding.ParseChange(line, "id")).Row;

        Assert.Equal(new[] { "a", null, "NULL" }, row["tags"]); // only the unquoted one is SQL NULL
    }

    [Theory]
    [InlineData("integer", "42", 42L)]
    [InlineData("bigint", "-7", -7L)]
    [InlineData("boolean", "true", true)]
    [InlineData("double precision", "1.5", 1.5)]
    public void Scalar_types_are_converted(string type, string raw, object expected)
    {
        var line = $"table public.t: INSERT: id[uuid]:'{Id}' v[{type}]:{raw}";

        Assert.Equal(expected, Assert.IsType<RowInserted>(TestDecoding.ParseChange(line, "id")).Row["v"]);
    }

    // With REPLICA IDENTITY DEFAULT, an UPDATE that doesn't touch a large (TOASTed) column doesn't
    // carry its value; writing the row as-is would blank that field in Elasticsearch.
    [Fact]
    public void Unchanged_toast_value_is_rejected_loudly()
    {
        var line = $"table public.products: UPDATE: id[uuid]:'{Id}' description[text]:unchanged-toast-datum";

        var error = Assert.Throws<NotSupportedException>(() => TestDecoding.ParseChange(line, "id"));
        Assert.Contains("description", error.Message);
    }

    [Fact]
    public void Begin_and_commit_lines_are_parsed()
    {
        Assert.Equal(757u, TestDecoding.ParseBegin("BEGIN 757"));

        var (xid, at) = TestDecoding.ParseCommit("COMMIT 757 (at 2026-12-21 16:57:14.737104+00)");

        Assert.Equal(757u, xid);
        Assert.Equal(new DateTimeOffset(2026, 12, 21, 16, 57, 14, TimeSpan.Zero).AddTicks(7371040), at);
    }

    [Theory]
    [InlineData("2026-12-21 16:57:14+05:30", 5, 30)]
    [InlineData("2026-12-21 16:57:14-07", -7, 0)]
    public void Timestamps_keep_their_offset(string text, int hours, int minutes)
    {
        var line = $"table public.t: INSERT: id[uuid]:'{Id}' at[timestamp with time zone]:'{text}'";

        var at = (DateTimeOffset)Assert.IsType<RowInserted>(TestDecoding.ParseChange(line, "id")).Row["at"]!;

        Assert.Equal(new TimeSpan(hours, minutes, 0), at.Offset);
    }

    // Npgsql maps 'infinity' to the max/min value (the snapshot side); the stream must agree,
    // and a parse error here would stop the pipeline on one row.
    [Theory]
    [InlineData("infinity", true)]
    [InlineData("-infinity", false)]
    public void Infinite_timestamps_become_max_and_min(string text, bool positive)
    {
        var line = $"table public.t: INSERT: id[uuid]:'{Id}' at[timestamp with time zone]:'{text}'";

        var at = Assert.IsType<RowInserted>(TestDecoding.ParseChange(line, "id")).Row["at"];

        Assert.Equal(positive ? DateTimeOffset.MaxValue : DateTimeOffset.MinValue, at);
    }
}
