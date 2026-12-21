using System.Buffers.Binary;
using System.Text;
using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Postgres;

namespace EsCdc.Infrastructure.Tests;

// Unit tests on hand-built pgoutput (protocol version 1) messages, laid out as documented in
// "Logical Replication Message Formats" in the Postgres docs. No database needed.
public class PgOutputDecoderTests
{
    private const uint ProductsOid = 16385;
    private const uint Uuid = 2950, Text = 25, Numeric = 1700, TextArray = 1009, Timestamptz = 1184;
    private const string Id = "01a29989-30f0-7eda-ab66-094a85cb808d";
    private static readonly DateTimeOffset CommitTime = new(2026, 12, 22, 10, 0, 0, TimeSpan.Zero);

    // --- message builders (big-endian, C strings) ---

    private sealed class Msg
    {
        private readonly List<byte> _bytes = [];
        public Msg Byte(char c) { _bytes.Add((byte)c); return this; }
        public Msg Int8(int v) { _bytes.Add((byte)v); return this; }
        public Msg Int16(short v) { var b = new byte[2]; BinaryPrimitives.WriteInt16BigEndian(b, v); _bytes.AddRange(b); return this; }
        public Msg Int32(uint v) { var b = new byte[4]; BinaryPrimitives.WriteUInt32BigEndian(b, v); _bytes.AddRange(b); return this; }
        public Msg Int64(ulong v) { var b = new byte[8]; BinaryPrimitives.WriteUInt64BigEndian(b, v); _bytes.AddRange(b); return this; }
        public Msg CString(string s) { _bytes.AddRange(Encoding.UTF8.GetBytes(s)); _bytes.Add(0); return this; }
        public Msg Timestamp(DateTimeOffset t) => Int64((ulong)((t - new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero)).Ticks / 10));
        public byte[] Build() => [.. _bytes];
    }

    private static byte[] Begin(uint xid, ulong finalLsn = 0x2000) =>
        new Msg().Byte('B').Int64(finalLsn).Timestamp(CommitTime).Int32(xid).Build();

    private static byte[] Commit(ulong endLsn) =>
        new Msg().Byte('C').Int8(0).Int64(endLsn - 0x10).Int64(endLsn).Timestamp(CommitTime).Build();

    // products(id uuid key, name text, description text, price numeric, tags text[], created_at timestamptz)
    private static byte[] ProductsRelation() =>
        new Msg().Byte('R').Int32(ProductsOid).CString("public").CString("products").Int8('d').Int16(6)
            .Int8(1).CString("id").Int32(Uuid).Int32(unchecked((uint)-1))
            .Int8(0).CString("name").Int32(Text).Int32(unchecked((uint)-1))
            .Int8(0).CString("description").Int32(Text).Int32(unchecked((uint)-1))
            .Int8(0).CString("price").Int32(Numeric).Int32(unchecked((uint)-1))
            .Int8(0).CString("tags").Int32(TextArray).Int32(unchecked((uint)-1))
            .Int8(0).CString("created_at").Int32(Timestamptz).Int32(unchecked((uint)-1))
            .Build();

    // Tuple columns: a string is a text value ('t'), null is SQL NULL ('n'), "\u0000u" unchanged TOAST ('u').
    private static Msg Tuple(Msg msg, params string?[] columns)
    {
        msg.Int16((short)columns.Length);
        foreach (var column in columns)
        {
            if (column is null) msg.Byte('n');
            else if (column == Unchanged) msg.Byte('u');
            else
            {
                var bytes = Encoding.UTF8.GetBytes(column);
                msg.Byte('t').Int32((uint)bytes.Length);
                foreach (var b in bytes) msg.Int8(b);
            }
        }
        return msg;
    }

    private const string Unchanged = "\u0000u";

    private static readonly string?[] LampRow =
        [Id, "Lamp O'Brien", null, "12.50", """{desk,"warm light"}""", "2026-12-21 16:57:14.736588+00"];

    private static byte[] Insert(params string?[] row) => Tuple(new Msg().Byte('I').Int32(ProductsOid).Byte('N'), row).Build();

    private static Transaction? Feed(PgOutputDecoder decoder, params byte[][] messages)
    {
        Transaction? last = null;
        foreach (var message in messages) last = decoder.Decode(message) ?? last;
        return last;
    }

    // --- tests ---

    [Fact]
    public void Begin_insert_commit_becomes_one_transaction_with_typed_row()
    {
        var transaction = Feed(new PgOutputDecoder(), Begin(757), ProductsRelation(), Insert(LampRow), Commit(endLsn: 0x1BD5D88));

        Assert.NotNull(transaction);
        Assert.Equal(757u, transaction.Xid);
        Assert.Equal(new Lsn(0x1BD5D88), transaction.CommitLsn); // the end LSN: what to confirm
        Assert.Equal(CommitTime, transaction.CommittedAt);

        var insert = Assert.IsType<RowInserted>(Assert.Single(transaction.Changes));
        Assert.Equal("products", insert.Table);
        Assert.Equal(Id, insert.Key);                                  // from the key-flagged column
        Assert.Equal(Guid.Parse(Id), insert.Row["id"]);
        Assert.Equal("Lamp O'Brien", insert.Row["name"]);              // no quoting in pgoutput
        Assert.Null(insert.Row["description"]);
        Assert.Equal(12.50m, insert.Row["price"]);
        Assert.Equal(new[] { "desk", "warm light" }, insert.Row["tags"]);
        Assert.IsType<DateTimeOffset>(insert.Row["created_at"]);
    }

    [Fact]
    public void Nothing_is_emitted_before_commit()
    {
        var decoder = new PgOutputDecoder();

        Assert.Null(decoder.Decode(Begin(1)));
        Assert.Null(decoder.Decode(ProductsRelation()));
        Assert.Null(decoder.Decode(Insert(LampRow)));
        Assert.NotNull(decoder.Decode(Commit(0x3000)));
    }

    [Fact]
    public void Relation_is_remembered_across_transactions()
    {
        var decoder = new PgOutputDecoder();
        Feed(decoder, Begin(1), ProductsRelation(), Insert(LampRow), Commit(0x3000));

        // Postgres sends Relation once per session (and again after a schema change), not per change.
        var second = Feed(decoder, Begin(2), Insert(LampRow), Commit(0x4000));

        Assert.Single(second!.Changes);
    }

    [Fact]
    public void Delete_carries_the_key_from_the_old_key_tuple()
    {
        var delete = Tuple(new Msg().Byte('D').Int32(ProductsOid).Byte('K'), Id, null, null, null, null, null).Build();

        var change = Feed(new PgOutputDecoder(), Begin(1), ProductsRelation(), delete, Commit(0x3000))!.Changes.Single();

        Assert.Equal(new RowDeleted("products", Id), change);
    }

    [Fact]
    public void Truncate_names_every_truncated_relation()
    {
        var truncate = new Msg().Byte('T').Int32(1).Int8(0).Int32(ProductsOid).Build();

        var change = Feed(new PgOutputDecoder(), Begin(1), ProductsRelation(), truncate, Commit(0x3000))!.Changes.Single();

        Assert.Equal(new TableTruncated("products"), change);
    }

    // --- M7: what pgoutput doesn't send ---

    // REPLICA IDENTITY DEFAULT: an UPDATE that leaves a large (TOASTed, stored out of line) value
    // alone doesn't carry it. The row is sent without it, marked partial, so the sink merges it
    // into the stored document instead of replacing the document and blanking that field.
    [Fact]
    public void Unchanged_toast_value_is_left_out_and_the_update_marked_partial()
    {
        var update = Tuple(new Msg().Byte('U').Int32(ProductsOid).Byte('N'),
            Id, "Lamp", Unchanged, "1", "{}", "2026-12-21 16:57:14+00").Build();

        var change = Feed(new PgOutputDecoder(), Begin(1), ProductsRelation(), update, Commit(0x3000))!.Changes.Single();

        var updated = Assert.IsType<RowUpdated>(change);
        Assert.True(updated.Partial);
        Assert.False(updated.Row.ContainsKey("description"));
        Assert.Equal(1m, updated.Row["price"]);
    }

    [Fact]
    public void A_complete_update_is_not_partial()
    {
        var update = Tuple(new Msg().Byte('U').Int32(ProductsOid).Byte('N'), LampRow).Build();

        var change = Feed(new PgOutputDecoder(), Begin(1), ProductsRelation(), update, Commit(0x3000))!.Changes.Single();

        Assert.False(Assert.IsType<RowUpdated>(change).Partial);
    }

    // An UPDATE of the primary key arrives as old key + new row. In Elasticsearch that is a move:
    // the document under the old _id must go, or it lingers as a ghost of a row that's gone.
    [Fact]
    public void Key_change_deletes_the_old_document_before_writing_the_new_one()
    {
        const string oldId = "00000000-0000-0000-0000-000000000001";
        var update = Tuple(Tuple(new Msg().Byte('U').Int32(ProductsOid).Byte('K'), oldId,
            null, null, null, null, null).Byte('N'), LampRow).Build();

        var changes = Feed(new PgOutputDecoder(), Begin(1), ProductsRelation(), update, Commit(0x3000))!.Changes;

        Assert.Equal(new RowDeleted("products", oldId), changes[0]);
        Assert.Equal(Id, Assert.IsType<RowUpdated>(changes[1]).Key);
    }

    // items(id integer, big text, n integer) with REPLICA IDENTITY FULL: the Relation flags every
    // column as part of the identity, so the flags no longer say which column is the primary key.
    private const uint ItemsOid = 16400, Int4 = 23;

    private static byte[] ItemsRelationFull() =>
        new Msg().Byte('R').Int32(ItemsOid).CString("public").CString("items").Int8('f').Int16(3)
            .Int8(1).CString("id").Int32(Int4).Int32(unchecked((uint)-1))
            .Int8(1).CString("big").Int32(Text).Int32(unchecked((uint)-1))
            .Int8(1).CString("n").Int32(Int4).Int32(unchecked((uint)-1))
            .Build();

    private static readonly Dictionary<uint, string> ItemsKey = new() { [ItemsOid] = "id" };

    // FULL writes the whole old row to the WAL, TOASTed values included, so the unchanged value
    // can be copied from it: a complete row again, at the price of a bigger WAL.
    [Fact]
    public void Full_identity_fills_unchanged_toast_from_the_old_row()
    {
        var update = Tuple(Tuple(new Msg().Byte('U').Int32(ItemsOid).Byte('O'), "7", "big value", "1")
            .Byte('N'), "7", Unchanged, "2").Build();

        var change = Feed(new PgOutputDecoder(ItemsKey), Begin(1), ItemsRelationFull(), update, Commit(0x3000))!.Changes.Single();

        var updated = Assert.IsType<RowUpdated>(change);
        Assert.False(updated.Partial);
        Assert.Equal("7", updated.Key);
        Assert.Equal("big value", updated.Row["big"]);
        Assert.Equal(2L, updated.Row["n"]);
    }

    [Fact]
    public void Full_identity_delete_takes_the_key_from_the_primary_key_column()
    {
        var delete = Tuple(new Msg().Byte('D').Int32(ItemsOid).Byte('O'), "7", "big value", "2").Build();

        var change = Feed(new PgOutputDecoder(ItemsKey), Begin(1), ItemsRelationFull(), delete, Commit(0x3000))!.Changes.Single();

        Assert.Equal(new RowDeleted("items", "7"), change);
    }

    [Fact]
    public void Full_identity_without_a_known_primary_key_is_an_error()
    {
        var insert = Tuple(new Msg().Byte('I').Int32(ItemsOid).Byte('N'), "7", "big", "1").Build();
        var decoder = new PgOutputDecoder();
        Feed(decoder, Begin(1), ItemsRelationFull());

        var error = Assert.Throws<InvalidOperationException>(() => decoder.Decode(insert));
        Assert.Contains("items", error.Message);
    }

    // DDL isn't in the stream. After ALTER TABLE the server sends the Relation again before the
    // next change, and that's the only sign: the new column simply shows up in rows.
    [Fact]
    public void Relation_sent_again_after_alter_table_brings_the_new_column()
    {
        var decoder = new PgOutputDecoder();
        Feed(decoder, Begin(1), ProductsRelation(), Insert(LampRow), Commit(0x3000));
        var altered = new Msg().Byte('R').Int32(ProductsOid).CString("public").CString("products").Int8('d').Int16(2)
            .Int8(1).CString("id").Int32(Uuid).Int32(unchecked((uint)-1))
            .Int8(0).CString("stock").Int32(Int4).Int32(unchecked((uint)-1))
            .Build();

        var row = Assert.IsType<RowInserted>(
            Feed(decoder, Begin(2), altered, Insert(Id, "5"), Commit(0x4000))!.Changes.Single()).Row;

        Assert.Equal(5L, row["stock"]);
    }

    [Fact]
    public void Integer_arrays_are_typed()
    {
        var relation = new Msg().Byte('R').Int32(ItemsOid).CString("public").CString("items").Int8('d').Int16(2)
            .Int8(1).CString("id").Int32(Int4).Int32(unchecked((uint)-1))
            .Int8(0).CString("ns").Int32(1007).Int32(unchecked((uint)-1)) // integer[]
            .Build();
        var insert = Tuple(new Msg().Byte('I').Int32(ItemsOid).Byte('N'), "7", "{1,NULL,3}").Build();

        var row = Assert.IsType<RowInserted>(
            Feed(new PgOutputDecoder(), Begin(1), relation, insert, Commit(0x3000))!.Changes.Single()).Row;

        Assert.Equal(new object?[] { 1L, null, 3L }, row["ns"]);
    }

    [Fact]
    public void Change_for_an_unknown_relation_is_an_error()
    {
        var decoder = new PgOutputDecoder();
        decoder.Decode(Begin(1));

        Assert.Throws<InvalidOperationException>(() => decoder.Decode(Insert(LampRow)));
    }

    [Fact]
    public void Origin_and_type_messages_are_ignored()
    {
        var origin = new Msg().Byte('O').Int64(0x10).CString("node_a").Build();
        var type = new Msg().Byte('Y').Int32(99999).CString("public").CString("mood").Build();

        var transaction = Feed(new PgOutputDecoder(), Begin(1), origin, type, ProductsRelation(), Insert(LampRow), Commit(0x3000));

        Assert.Single(transaction!.Changes);
    }

    [Fact]
    public void Unknown_message_type_is_an_error()
    {
        Assert.Throws<FormatException>(() => new PgOutputDecoder().Decode([(byte)'Z']));
    }
}
