using EsCdc.Application.Cdc;
using EsCdc.Domain.Changes;

namespace EsCdc.Application.Tests;

public class StreamChangesTests
{
    private static readonly CancellationToken Ct = CancellationToken.None;

    private static Transaction Tx(string commitLsn, params ChangeEvent[] changes) =>
        new(Xid: 1, Lsn.Parse(commitLsn), DateTimeOffset.UnixEpoch, changes);

    private static RowDeleted Delete(string key) => new("products", key);

    [Fact]
    public async Task Applies_each_transaction_then_confirms_its_commit_lsn()
    {
        var log = new CallLog();
        var stream = new FakeChangeStream(log, Tx("0/10", Delete("a"), Delete("b")), Tx("0/20", Delete("c")));

        await new StreamChanges(stream, new RecordingSearchIndex(log)).RunAsync(Ct);

        Assert.Equal(["apply:2", "confirm:0/10", "apply:1", "confirm:0/20"], log);
    }

    [Fact]
    public async Task Never_confirms_a_transaction_that_failed_to_apply()
    {
        // If we confirmed 0/20 anyway, Postgres would discard that WAL and the change would be
        // lost forever. Not confirming means it's re-sent after a restart (at-least-once).
        var log = new CallLog();
        var stream = new FakeChangeStream(log, Tx("0/10", Delete("a")), Tx("0/20", Delete("boom")));
        var index = new RecordingSearchIndex(log)
        {
            FailWhen = changes => changes.OfType<RowDeleted>().Any(d => d.Key == "boom"),
        };

        await Assert.ThrowsAsync<HttpRequestException>(() => new StreamChanges(stream, index).RunAsync(Ct));

        Assert.Equal(["apply:1", "confirm:0/10"], log);
    }

    [Fact]
    public async Task Confirms_empty_transactions_without_calling_elasticsearch()
    {
        // pgoutput can send Begin/Commit for transactions that touched no published table.
        // They must still be confirmed, or the slot's position stalls and Postgres keeps WAL forever.
        var log = new CallLog();
        var stream = new FakeChangeStream(log, Tx("0/10"));

        await new StreamChanges(stream, new RecordingSearchIndex(log)).RunAsync(Ct);

        Assert.Equal(["confirm:0/10"], log);
    }
}
