using EsCdc.Domain.Changes;

namespace EsCdc.Application.Cdc;

// Initial load (M1): copy every existing row into Elasticsearch, batchSize rows per _bulk request.
// Batching trades memory and request size against round trips; 500 is a common starting point for
// small documents. Rows are streamed, so the whole table is never held in memory.
//
// Not yet consistent with the live stream: rows changed while the snapshot runs can be missed or
// applied out of order. M6 fixes that by reading under the replication slot's exported snapshot.
public sealed class RunSnapshot
{
    public const int DefaultBatchSize = 500;

    private readonly ISnapshotReader _reader;
    private readonly ISearchIndex _index;
    private readonly int _batchSize;

    public RunSnapshot(ISnapshotReader reader, ISearchIndex index, int batchSize = DefaultBatchSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        _reader = reader;
        _index = index;
        _batchSize = batchSize;
    }

    // Returns the number of rows indexed.
    public async Task<long> RunAsync(CancellationToken ct)
    {
        long total = 0;
        var batch = new List<ChangeEvent>(_batchSize);

        await foreach (var row in _reader.ReadAsync(ct))
        {
            batch.Add(row);
            if (batch.Count == _batchSize)
            {
                total += await FlushAsync(batch, ct);
                // A fresh list rather than Clear(): the sink may still hold a reference to the old one.
                batch = new List<ChangeEvent>(_batchSize);
            }
        }

        if (batch.Count > 0)
        {
            total += await FlushAsync(batch, ct);
        }
        return total;
    }

    private async Task<int> FlushAsync(List<ChangeEvent> batch, CancellationToken ct)
    {
        await _index.ApplyAsync(batch, ct);
        return batch.Count;
    }
}
