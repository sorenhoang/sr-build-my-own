namespace EsCdc.Application.Cdc;

// The core CDC loop: apply each committed transaction to Elasticsearch, then confirm its LSN.
//
// The order is the whole point. Apply-then-confirm gives at-least-once delivery: a crash between
// the two re-sends the transaction after restart, which is harmless because writes are idempotent
// (document _id = primary key). Confirm-then-apply would be at-most-once: a crash in between loses
// the change, because Postgres has already been told it may discard that WAL.
public sealed class StreamChanges(IChangeStream stream, ISearchIndex index)
{
    public async Task RunAsync(CancellationToken ct)
    {
        await foreach (var transaction in stream.ReadAsync(ct))
        {
            // Empty transactions still get confirmed, otherwise the slot never advances past them.
            if (transaction.Changes.Count > 0)
            {
                await index.ApplyAsync(transaction.Changes, ct);
            }

            await stream.ConfirmAsync(transaction.CommitLsn, ct);
        }
    }
}
