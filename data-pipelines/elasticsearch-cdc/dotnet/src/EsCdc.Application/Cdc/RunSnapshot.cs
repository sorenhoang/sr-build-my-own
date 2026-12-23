using EsCdc.Domain.Changes;

namespace EsCdc.Application.Cdc;

// Initial load (M1): copy every existing row into Elasticsearch, batchSize rows per _bulk request.
// Batching trades memory and request size against round trips; 500 is a common starting point for
// small documents. Rows are streamed, so the whole table is never held in memory.
//
// Consistency with the live stream is the reader's job (M6: it reads under the snapshot the
// replication slot exported), so this class only batches. `version` is that snapshot's LSN (the
// slot's consistent point): every streamed change comes after it, so it always wins (M8).
public sealed class RunSnapshot
{
    public const int DefaultBatchSize = 500;

    private readonly ISnapshotReader _reader;
    private readonly ISearchIndex _index;
    private readonly Lsn _version;
    private readonly int _batchSize;

    public RunSnapshot(ISnapshotReader reader, ISearchIndex index, Lsn version, int batchSize = DefaultBatchSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        _reader = reader;
        _index = index;
        _version = version;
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
        await _index.ApplyAsync(batch, _version, ct);
        return batch.Count;
    }
}
