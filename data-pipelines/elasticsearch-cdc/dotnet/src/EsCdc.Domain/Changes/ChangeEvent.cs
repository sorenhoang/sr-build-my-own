namespace EsCdc.Domain.Changes;

// One row-level change decoded from the WAL. Deliberately table-agnostic: the pipeline streams
// any published table, so a row is column name → value rather than a Product.
// Key is the primary key rendered as text; it becomes the Elasticsearch document _id, which is
// what makes replays idempotent (indexing the same _id twice just overwrites).
public abstract record ChangeEvent(string Table);

// Inserts carry the full new row.
public sealed record RowInserted(string Table, string Key, IReadOnlyDictionary<string, object?> Row)
    : ChangeEvent(Table);

// Updates carry the full new row too, unless Partial: then some columns weren't sent (a large
// TOASTed value the update didn't touch) and Row holds only the others. A partial row must be
// merged into the stored document, never written over it, or the missing columns are blanked.
public sealed record RowUpdated(string Table, string Key, IReadOnlyDictionary<string, object?> Row, bool Partial = false)
    : ChangeEvent(Table);

// With the default REPLICA IDENTITY, a delete only tells us the old primary key — not the row.
public sealed record RowDeleted(string Table, string Key) : ChangeEvent(Table);

public sealed record TableTruncated(string Table) : ChangeEvent(Table);
