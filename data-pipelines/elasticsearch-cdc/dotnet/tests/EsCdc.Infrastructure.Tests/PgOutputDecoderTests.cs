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
    public void Update_uses_the_new_tuple_and_skips_an_old_key()
    {
        var update = Tuple(Tuple(new Msg().Byte('U').Int32(ProductsOid).Byte('K'), "00000000-0000-0000-0000-000000000001",
            null, null, null, null, null).Byte('N'), LampRow).Build();

        var change = Feed(new PgOutputDecoder(), Begin(1), ProductsRelation(), update, Commit(0x3000))!.Changes.Single();

        Assert.Equal(Id, Assert.IsType<RowUpdated>(change).Key);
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

    [Fact]
    public void Unchanged_toast_value_is_rejected_loudly()
    {
        var update = Tuple(new Msg().Byte('U').Int32(ProductsOid).Byte('N'),
            Id, "Lamp", Unchanged, "1", "{}", "2026-12-21 16:57:14+00").Build();
        var decoder = new PgOutputDecoder();
        Feed(decoder, Begin(1), ProductsRelation());

        var error = Assert.Throws<NotSupportedException>(() => decoder.Decode(update));
        Assert.Contains("description", error.Message);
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
