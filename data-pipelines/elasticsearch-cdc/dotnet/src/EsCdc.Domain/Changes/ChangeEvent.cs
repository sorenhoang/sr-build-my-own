namespace EsCdc.Domain.Changes;

// One row-level change decoded from the WAL. Deliberately table-agnostic: the pipeline streams
// any published table, so a row is column name → value rather than a Product.
// Key is the primary key rendered as text; it becomes the Elasticsearch document _id, which is
// what makes replays idempotent (indexing the same _id twice just overwrites).
public abstract record ChangeEvent(string Table);

// Inserts and updates both carry the full new row: the sink indexes it either way.
public sealed record RowInserted(string Table, string Key, IReadOnlyDictionary<string, object?> Row)
    : ChangeEvent(Table);

public sealed record RowUpdated(string Table, string Key, IReadOnlyDictionary<string, object?> Row)
    : ChangeEvent(Table);

// With the default REPLICA IDENTITY, a delete only tells us the old primary key — not the row.
public sealed record RowDeleted(string Table, string Key) : ChangeEvent(Table);

public sealed record TableTruncated(string Table) : ChangeEvent(Table);
