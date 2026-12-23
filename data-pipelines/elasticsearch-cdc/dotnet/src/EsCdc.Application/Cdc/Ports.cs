using EsCdc.Domain.Changes;

namespace EsCdc.Application.Cdc;

// The three CDC ports. Infrastructure implements them with Npgsql/pgwire and HttpClient.

// Initial load (M1): every existing row, as if it had just been inserted. Modelling the snapshot
// as RowInserted events lets it share the same sink as the live stream.
public interface ISnapshotReader
{
    IAsyncEnumerable<RowInserted> ReadAsync(CancellationToken ct);
}

// Live changes from the replication slot (M3+).
// There is no separate checkpoint store: the slot itself remembers the last confirmed LSN, and
// ReadAsync resumes from there. ConfirmAsync tells Postgres "everything up to here is safe" —
// it may then recycle that WAL, so only call it after the changes are durably in Elasticsearch.
public interface IChangeStream
{
    IAsyncEnumerable<Transaction> ReadAsync(CancellationToken ct);
    Task ConfirmAsync(Lsn lsn, CancellationToken ct);
}

// Write side of Elasticsearch: apply a batch of changes (one _bulk request).
// Must throw if any change failed and may succeed on a retry — the caller decides whether to
// confirm based on success. A change that can never be applied (M8: rejected as malformed) is
// set aside instead of thrown, or it would block every transaction behind it forever.
// `version` (M8) is the LSN the changes were committed at: a write older than what the index
// already holds for that document is skipped, so a replay can't move a document back in time.
public interface ISearchIndex
{
    Task ApplyAsync(IReadOnlyList<ChangeEvent> changes, Lsn version, CancellationToken ct);
}
