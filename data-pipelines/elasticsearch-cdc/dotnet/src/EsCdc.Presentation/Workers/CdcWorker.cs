using EsCdc.Application.Cdc;
using EsCdc.Infrastructure.Elasticsearch;
using EsCdc.Infrastructure.Postgres;

namespace EsCdc.Presentation.Workers;

// The CDC side of the app, running next to the API in the same process:
//   1. create the index and the replication slot,
//   2. copy every existing row (initial snapshot),
//   3. stream changes from the slot forever (StreamChanges: apply to ES, then confirm the LSN).
//
// Slot before snapshot is what makes the hand-over safe: from the moment the slot exists, Postgres
// keeps every change for us, so a row written while the snapshot runs is replayed by the stream.
// Some changes then get applied twice (once via the snapshot, once replayed); applying them again
// in commit order still ends at the latest state, because every write is an idempotent upsert.
// M6 removes the overlap by reading the snapshot exactly at the slot's starting point.
//
// Every dependency is a singleton, like the worker itself, so no DI scope is needed.
public sealed class CdcWorker(
    ElasticsearchIndex index,
    ISnapshotReader reader,
    PostgresPollingChangeStream stream,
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
        // ponytail: the snapshot reruns on every start. Harmless (same _ids, then the stream
        // replays anything newer), just wasted work on a big table; M6 runs it only for a new slot.
        await WithRetryAsync("Snapshot", async ct =>
        {
            await index.EnsureCreatedAsync(ct);
            await stream.EnsureSlotAsync(ct);
            var rows = await new RunSnapshot(reader, sink).RunAsync(ct);
            logger.LogInformation("Snapshot indexed {Rows} rows into {Index}", rows, index.Name);
        }, stoppingToken);

        logger.LogInformation("Streaming changes from slot {Slot}", stream.SlotName);
        // A failed transaction isn't confirmed, so the retry starts again from it.
        await WithRetryAsync("Change stream", ct => new StreamChanges(stream, sink).RunAsync(ct), stoppingToken);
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
