using EsCdc.Application.Cdc;
using EsCdc.Domain.Changes;

namespace EsCdc.Application.Tests;

public class RunSnapshotTests
{
    private static readonly CancellationToken Ct = CancellationToken.None;

    private static RowInserted Row(int i) =>
        new("products", Key: $"k{i}", Row: new Dictionary<string, object?> { ["name"] = $"product {i}" });

    [Fact]
    public async Task Sends_rows_to_elasticsearch_in_batches()
    {
        var index = new RecordingSearchIndex(new CallLog());
        var reader = new FakeSnapshotReader([.. Enumerable.Range(1, 5).Select(Row)]);

        var total = await new RunSnapshot(reader, index, batchSize: 2).RunAsync(Ct);

        Assert.Equal(5, total);
        Assert.Equal([2, 2, 1], index.Batches.Select(b => b.Count));
    }

    [Fact]
    public async Task Empty_table_sends_nothing()
    {
        var index = new RecordingSearchIndex(new CallLog());

        var total = await new RunSnapshot(new FakeSnapshotReader(), index).RunAsync(Ct);

        Assert.Equal(0, total);
        Assert.Empty(index.Batches);
    }

    [Fact]
    public void Batch_size_must_be_positive()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new RunSnapshot(new FakeSnapshotReader(), new RecordingSearchIndex(new CallLog()), batchSize: 0));
    }
}
