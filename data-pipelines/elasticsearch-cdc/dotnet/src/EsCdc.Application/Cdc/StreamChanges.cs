using EsCdc.Domain.Changes;

namespace EsCdc.Application.Cdc;

// The core CDC loop: apply each committed transaction to Elasticsearch, then confirm its LSN.
//
// The order is the whole point. Apply-then-confirm gives at-least-once delivery: a crash between
// the two re-sends the transaction after restart, which is harmless because writes are idempotent
// (document _id = primary key). Confirm-then-apply would be at-most-once: a crash in between loses
// the change, because Postgres has already been told it may discard that WAL.
//
// M8, the operational half:
// - Backpressure: the next transaction is only pulled once this one is confirmed. Until then
//   nobody reads the replication socket, TCP flow control stops the walsender, and the backlog
//   waits in Postgres's WAL (visible as slot lag) instead of in this process's memory.
// - Retries: a failed write is retried in place with growing delays, forever. Giving up would
//   mean losing the transaction; a change that can never succeed is the sink's to set aside.
// - Graceful stop: `stopping` ends the wait for the next transaction, but the one in hand is
//   finished and confirmed, so a deploy doesn't replay it. The read token can't simply be
//   `stopping`: Npgsql aborts the replication session the moment that token is cancelled, even
//   between reads, and the confirm would go nowhere. So it's cancelled only while idle. The
//   host's shutdown timeout bounds the rest; a write still stuck then is replayed next start.
public sealed class StreamChanges(
    IChangeStream stream,
    ISearchIndex index,
    Action<Lsn, Exception, TimeSpan>? onRetry = null,
    TimeSpan? firstRetryDelay = null)
{
    public static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

    private readonly TimeSpan _firstRetryDelay = firstRetryDelay ?? TimeSpan.FromSeconds(1);

    public async Task RunAsync(CancellationToken stopping)
    {
        using var reading = new CancellationTokenSource();
        var busy = 0;
        // ponytail: a stop landing between "transaction received" and busy = 1 still aborts the
        // session; that transaction is replayed next start (at-least-once), nothing is lost.
        await using var _ = stopping.Register(() => { if (Volatile.Read(ref busy) == 0) reading.Cancel(); });

        await foreach (var transaction in stream.ReadAsync(reading.Token))
        {
            Volatile.Write(ref busy, 1);
            // Empty transactions still get confirmed, otherwise the slot never advances past them.
            if (transaction.Changes.Count > 0)
            {
                await ApplyWithRetryAsync(transaction, stopping);
            }

            await stream.ConfirmAsync(transaction.CommitLsn, CancellationToken.None);
            Volatile.Write(ref busy, 0);
            // Checked after clearing busy: a stop that fired while busy was set didn't cancel the read.
            if (stopping.IsCancellationRequested) return;
        }
    }

    private async Task ApplyWithRetryAsync(Transaction transaction, CancellationToken stopping)
    {
        var delay = _firstRetryDelay;
        while (true)
        {
            try
            {
                await index.ApplyAsync(transaction.Changes, transaction.CommitLsn, CancellationToken.None);
                return;
            }
            catch (Exception e)
            {
                onRetry?.Invoke(transaction.CommitLsn, e, delay);
                // Throws once stopping: the transaction stays unconfirmed and is replayed next start.
                await Task.Delay(delay, stopping);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, MaxRetryDelay.Ticks));
            }
        }
    }
}
