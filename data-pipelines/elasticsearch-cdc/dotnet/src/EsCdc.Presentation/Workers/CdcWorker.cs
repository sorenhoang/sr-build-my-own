using EsCdc.Application.Cdc;
using EsCdc.Infrastructure.Elasticsearch;
using EsCdc.Infrastructure.Postgres;

namespace EsCdc.Presentation.Workers;

// The CDC side of the app, running next to the API in the same process:
//   1. create the index,
//   2. on the first start only: create the replication slot and copy every existing row under the
//      snapshot the slot exports (the initial load),
//   3. stream changes from the slot forever (StreamChanges: apply to ES, then confirm the LSN).
//
// M6: the snapshot and the stream meet at one exact point, the slot's consistent point. The
// snapshot sees every transaction committed before it, the slot streams every one after it, so
// no row is missed and none is applied twice. (Before M6 the slot came first and the snapshot
// read "now", so changes made during the snapshot were applied twice; harmless with idempotent
// upserts, but wasted work and a window where ES could briefly show an older version.)
//
// Every dependency is a singleton, like the worker itself, so no DI scope is needed.
public sealed class CdcWorker(
    ElasticsearchIndex index,
    Func<string, ISnapshotReader> snapshotAt,
    PgOutputChangeStream stream,
    ISearchIndex sink,
    ILogger<CdcWorker> logger,
    TimeSpan? retryDelay = null) : BackgroundService
{
    // After `docker compose up`, Elasticsearch takes ~20s to accept requests. Retrying keeps the
    // API up meanwhile; letting the exception escape would stop the whole host (the .NET default).
    // ponytail: fixed delay, no backoff or attempt cap; fine for local dependencies.
    private readonly TimeSpan _retryDelay = retryDelay ?? TimeSpan.FromSeconds(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await WithRetryAsync("Initial load", InitialLoadAsync, stoppingToken);

        logger.LogInformation("Streaming changes from slot {Slot}", stream.SlotName);
        // StreamChanges retries a failed Elasticsearch write in place; this outer retry covers the
        // replication session itself (Postgres restarted, network). Either way a transaction
        // that isn't confirmed is sent again.
        var changes = new StreamChanges(stream, sink, onRetry: (lsn, e, delay) =>
            logger.LogWarning(e, "Applying transaction {Lsn} failed, retrying in {Delay}", lsn, delay));
        await WithRetryAsync("Change stream", changes.RunAsync, stoppingToken);
    }

    // The slot alone can't say whether the load finished: it exists from the moment the load
    // starts. So the index carries a marker, written after the last batch. Slot + marker: resume.
    // Anything else (first start, load cut short, index deleted, slot dropped): load again from a
    // fresh slot, since an exported snapshot can only be had while creating one.
    // ponytail: a reload upserts but never deletes, so documents of rows deleted while there was
    // no slot stay behind; load into a new index and swap an alias if that matters.
    private async Task InitialLoadAsync(CancellationToken ct)
    {
        await index.EnsureCreatedAsync(ct);
        if (await stream.SlotExistsAsync(ct) && await index.HasSnapshotAsync(stream.SlotName, ct))
        {
            logger.LogInformation("Slot {Slot} already loaded into {Index}, resuming", stream.SlotName, index.Name);
            return;
        }

        await stream.CreateSlotAsync(async (snapshot, consistentPoint, ct) =>
        {
            var rows = await new RunSnapshot(snapshotAt(snapshot), sink, consistentPoint).RunAsync(ct);
            await index.MarkSnapshotAsync(stream.SlotName, consistentPoint, ct);
            logger.LogInformation("Snapshot {Snapshot} indexed {Rows} rows into {Index}, streaming from {Lsn}",
                snapshot, rows, index.Name, consistentPoint);
        }, ct);
    }

    private async Task WithRetryAsync(string step, Func<CancellationToken, Task> action, CancellationToken stoppingToken)
    {
        while (true)
        {
            try
            {
                await action(stoppingToken);
                return;
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning(e, "{Step} failed, retrying in {Delay}", step, _retryDelay);
                // Throws OperationCanceledException on shutdown, which ends the worker quietly.
                await Task.Delay(_retryDelay, stoppingToken);
            }
        }
    }
}
