using EsCdc.Application.Cdc;
using EsCdc.Infrastructure.Elasticsearch;

namespace EsCdc.Presentation.Workers;

// The CDC side of the app, running next to the API in the same process.
// M1: on startup, create the index and copy every existing row into it (initial snapshot).
// M3 adds the live stream (StreamChanges) after the snapshot.
//
// Every dependency is a singleton, like the worker itself, so no DI scope is needed.
public sealed class CdcWorker(
    ElasticsearchIndex index,
    ISnapshotReader reader,
    ISearchIndex sink,
    ILogger<CdcWorker> logger,
    TimeSpan? retryDelay = null) : BackgroundService
{
    // After `docker compose up`, Elasticsearch takes ~20s to accept requests. Retrying keeps the
    // API up meanwhile; letting the exception escape would stop the whole host (the .NET default).
    // ponytail: fixed delay, no backoff or attempt cap; fine for one local dependency.
    private readonly TimeSpan _retryDelay = retryDelay ?? TimeSpan.FromSeconds(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (true)
        {
            try
            {
                await index.EnsureCreatedAsync(stoppingToken);
                var rows = await new RunSnapshot(reader, sink).RunAsync(stoppingToken);
                logger.LogInformation("Snapshot indexed {Rows} rows into {Index}", rows, index.Name);
                return;
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning(e, "Snapshot failed, retrying in {Delay}", _retryDelay);
                // Throws OperationCanceledException on shutdown, which ends the worker quietly.
                await Task.Delay(_retryDelay, stoppingToken);
            }
        }

        // ponytail: the snapshot reruns on every start. Harmless (same _ids are overwritten), but
        // a row deleted while the app was down stays in Elasticsearch until M3/M6, where the
        // replication slot replays the delete and the snapshot only runs when the slot is new.
    }
}
