using System.Buffers.Binary;
using System.Text;
using EsCdc.Domain.Changes;

namespace EsCdc.Infrastructure.Postgres;

// Decoder for pgoutput, the binary plugin behind Postgres' own logical replication (M3).
// Each XLogData payload is one message; the first byte says which:
//
//   B Begin     final LSN, commit time, xid
//   R Relation  table id → schema, name, columns (name, type OID, part-of-key flag)
//   I/U/D       Insert / Update / Delete: table id + tuple(s)
//   T Truncate  table ids
//   C Commit    flags, commit LSN, end LSN, commit time
//   O Origin, Y Type: metadata this pipeline doesn't need
//
// All integers are big-endian (network order), strings are NUL-terminated, and values arrive in
// Postgres' text format (PostgresText converts them). Protocol version 1: a transaction is only
// sent once it has committed, so changes can be buffered until Commit.
//
// Stateful on purpose: Relation messages arrive once per session (and again after ALTER TABLE),
// not with every change, so the decoder must remember them. Use one decoder per replication session.
//
// primaryKeys (relation OID → key column) is only needed for REPLICA IDENTITY FULL tables: there
// the Relation flags every column as identity, so the flags no longer say which one is the key.
public sealed class PgOutputDecoder(IReadOnlyDictionary<uint, string>? primaryKeys = null)
{
    private static readonly DateTimeOffset PostgresEpoch = new(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private sealed record Column(string Name, string Type);
    private sealed record Relation(string Name, Column[] Columns, string? KeyColumn);

    private readonly Dictionary<uint, Relation> _relations = [];
    private uint _xid;
    private List<ChangeEvent> _changes = [];

    // Returns the finished transaction on Commit, null for every other message.
    public Transaction? Decode(ReadOnlySpan<byte> message)
    {
        var reader = new Reader(message[1..]);
        switch ((char)message[0])
        {
            case 'B':
                reader.Int64(); // final LSN: same as Commit's end LSN, taken from there
                reader.Int64(); // commit time: also in Commit
                _xid = reader.UInt32();
                _changes = [];
                return null;

            case 'C':
                reader.Byte();  // flags, unused
                reader.Int64(); // LSN of the commit record itself
                var endLsn = new Lsn((ulong)reader.Int64()); // where the transaction ends: what to confirm
                var committedAt = Timestamp(reader.Int64());
                return new Transaction(_xid, endLsn, committedAt, _changes);

            case 'R':
                ReadRelation(ref reader);
                return null;

            case 'I':
            {
                var relation = RelationOf(reader.UInt32());
                reader.Byte(); // 'N': new tuple
                var (row, _) = ReadTuple(ref reader, relation); // a new row has nothing "unchanged"
                _changes.Add(new RowInserted(relation.Name, KeyOf(relation, row), row));
                return null;
            }

            case 'U':
            {
                var relation = RelationOf(reader.UInt32());
                var kind = (char)reader.Byte();
                // An old tuple comes first when there is one: 'K' = old key columns only (sent when
                // the key changed), 'O' = the whole old row (REPLICA IDENTITY FULL). Then 'N' + new row.
                Dictionary<string, object?>? old = null;
                if (kind is 'K' or 'O')
                {
                    (old, _) = ReadTuple(ref reader, relation);
                    reader.Byte(); // 'N'
                }
                // Only a whole old row ('O') can stand in for unchanged TOAST values: in a 'K' tuple
                // the non-key columns are just nulls.
                var (row, partial) = ReadTuple(ref reader, relation, fillFrom: kind == 'O' ? old : null);
                var key = KeyOf(relation, row);

                // A changed key is a move in Elasticsearch: drop the document under the old _id.
                if (old is not null && KeyOf(relation, old) is var oldKey && oldKey != key)
                    _changes.Add(new RowDeleted(relation.Name, oldKey));
                _changes.Add(new RowUpdated(relation.Name, key, row, partial));
                return null;
            }

            case 'D':
            {
                var relation = RelationOf(reader.UInt32());
                reader.Byte(); // 'K': key columns only (others null), or 'O': whole old row
                var (old, _) = ReadTuple(ref reader, relation);
                _changes.Add(new RowDeleted(relation.Name, KeyOf(relation, old)));
                return null;
            }

            case 'T':
                var count = reader.UInt32();
                reader.Byte(); // options: CASCADE / RESTART IDENTITY
                for (var i = 0; i < count; i++)
                    _changes.Add(new TableTruncated(RelationOf(reader.UInt32()).Name));
                return null;

            case 'O' or 'Y':
                return null;

            default:
                throw new FormatException($"Unknown pgoutput message type '{(char)message[0]}'");
        }
    }

    private void ReadRelation(ref Reader reader)
    {
        var id = reader.UInt32();
        reader.CString(); // schema: the index is named after the table only
        var name = reader.CString();
        var identity = (char)reader.Byte(); // 'd' default (primary key), 'f' full, 'i' index, 'n' nothing
        var columns = new Column[reader.Int16()];
        var identityColumns = new List<string>();
        for (var i = 0; i < columns.Length; i++)
        {
            var flags = reader.Byte();
            var columnName = reader.CString();
            var typeOid = reader.UInt32();
            reader.Int32(); // type modifier, e.g. numeric(12,2)
            columns[i] = new Column(columnName, TypeName(typeOid));
            if ((flags & 1) != 0) identityColumns.Add(columnName);
        }

        // ponytail: single-column keys; a composite key would need a joined _id in snapshot and stream.
        // Unknown key → null, and the first change for this table fails with the reason.
        var keyColumn = identity == 'f'
            ? primaryKeys?.GetValueOrDefault(id)
            : identityColumns is [var only] ? only : null;
        _relations[id] = new Relation(name, columns, keyColumn);
    }

    private Relation RelationOf(uint id) =>
        _relations.TryGetValue(id, out var relation)
            ? relation
            : throw new InvalidOperationException($"Change for relation {id} before its Relation message");

    // Tuple: column count, then per column a kind byte: 'n' null, 'u' unchanged TOAST (value not
    // sent), 't' text (Int32 length + bytes), 'b' binary (only with the binary option, not used).
    // An unchanged TOAST column is taken from fillFrom when that has it, else left out of the row,
    // and the row is reported partial.
    private static (Dictionary<string, object?> Row, bool Partial) ReadTuple(
        ref Reader reader, Relation relation, Dictionary<string, object?>? fillFrom = null)
    {
        var count = reader.Int16();
        var row = new Dictionary<string, object?>(count);
        var partial = false;
        for (var i = 0; i < count; i++)
        {
            var column = relation.Columns[i];
            switch ((char)reader.Byte())
            {
                case 'n':
                    row[column.Name] = null;
                    break;
                case 'u' when fillFrom is not null && fillFrom.TryGetValue(column.Name, out var value):
                    row[column.Name] = value;
                    break;
                case 'u':
                    partial = true;
                    break;
                case 't':
                    var text = Encoding.UTF8.GetString(reader.Bytes(reader.Int32()));
                    row[column.Name] = PostgresText.Convert(column.Type, text);
                    break;
                case var kind:
                    throw new FormatException($"Unsupported tuple value kind '{kind}' in column '{column.Name}'");
            }
        }
        return (row, partial);
    }

    // The key comes from the Relation's key flags (the replica identity columns), so unlike M2 no
    // table needs to be named here. Same text as Guid.ToString(), so it matches the snapshot's _id.
    private static string KeyOf(Relation relation, Dictionary<string, object?> row)
    {
        var column = relation.KeyColumn ?? throw new InvalidOperationException(
            $"No single key column known for {relation.Name}: it has REPLICA IDENTITY FULL (every column " +
            "flagged) without a primary key lookup, a composite key, or no identity at all.");
        return row.GetValueOrDefault(column)?.ToString()
               ?? throw new FormatException($"Key column '{column}' of {relation.Name} is null");
    }

    // Microseconds since 2000-01-01 UTC, Postgres' internal timestamp. One tick is 100 ns.
    private static DateTimeOffset Timestamp(long microseconds) => PostgresEpoch.AddTicks(microseconds * 10);

    // Built-in type OIDs (pg_type.oid, stable across versions) → the names PostgresText knows.
    // ponytail: anything else stays text, as in M2: json/jsonb included, which is also what Npgsql
    // gives the snapshot. Custom types (enums, domains) arrive with a 'Y' Type message that would be
    // needed to name them.
    private static string TypeName(uint oid) => oid switch
    {
        16 => "boolean",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        700 => "real",
        701 => "double precision",
        1700 => "numeric",
        2950 => "uuid",
        1184 => "timestamp with time zone",
        1000 => "boolean[]",
        1005 => "smallint[]",
        1007 => "integer[]",
        1016 => "bigint[]",
        1231 => "numeric[]",
        2951 => "uuid[]",
        1009 => "text[]",
        1015 => "character varying[]",
        _ => "text",
    };

    // Big-endian cursor over one message. A ref struct: it lives on the stack and reads the span in place.
    private ref struct Reader(ReadOnlySpan<byte> data)
    {
        private ReadOnlySpan<byte> _data = data;

        public byte Byte() { var v = _data[0]; _data = _data[1..]; return v; }
        public short Int16() { var v = BinaryPrimitives.ReadInt16BigEndian(_data); _data = _data[2..]; return v; }
        public int Int32() { var v = BinaryPrimitives.ReadInt32BigEndian(_data); _data = _data[4..]; return v; }
        public uint UInt32() { var v = BinaryPrimitives.ReadUInt32BigEndian(_data); _data = _data[4..]; return v; }
        public long Int64() { var v = BinaryPrimitives.ReadInt64BigEndian(_data); _data = _data[8..]; return v; }

        public ReadOnlySpan<byte> Bytes(int length) { var v = _data[..length]; _data = _data[length..]; return v; }

        public string CString()
        {
            var end = _data.IndexOf((byte)0);
            var v = Encoding.UTF8.GetString(_data[..end]);
            _data = _data[(end + 1)..];
            return v;
        }
    }
}
