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

    // M8: ordering. Each transaction's commit LSN is its documents' version in Elasticsearch.
    [Fact]
    public async Task Writes_each_transaction_with_its_commit_lsn_as_version()
    {
        var index = new RecordingSearchIndex(new CallLog());
        var stream = new FakeChangeStream(new CallLog(), Tx("0/10", Delete("a")), Tx("0/20", Delete("b")));

        await new StreamChanges(stream, index).RunAsync(Ct);

        Assert.Equal([Lsn.Parse("0/10"), Lsn.Parse("0/20")], index.Versions);
    }

    // M8: a failed write is retried in place, without giving up the transaction or the session.
    [Fact]
    public async Task A_failed_write_is_retried_with_growing_delays_until_it_succeeds()
    {
        var log = new CallLog();
        var failures = 3;
        var index = new RecordingSearchIndex(log) { FailWhen = _ => failures-- > 0 };
        var delays = new List<TimeSpan>();

        await new StreamChanges(new FakeChangeStream(log, Tx("0/10", Delete("a"))), index,
                onRetry: (_, _, delay) => delays.Add(delay), firstRetryDelay: TimeSpan.FromMilliseconds(1))
            .RunAsync(Ct);

        Assert.Equal(["apply:1", "confirm:0/10"], log);
        Assert.Equal([1, 2, 4], delays.Select(d => d.TotalMilliseconds));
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
        using var stop = new CancellationTokenSource();
        var retries = 0;

        // Elasticsearch never comes back; stopping the app is what ends the retries.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => new StreamChanges(stream, index,
                onRetry: (_, _, _) => { if (++retries == 3) stop.Cancel(); }, firstRetryDelay: TimeSpan.FromMilliseconds(1))
            .RunAsync(stop.Token));

        Assert.Equal(["apply:1", "confirm:0/10"], log);
    }

    // M8: graceful shutdown. A stop that arrives mid-transaction lets it finish and be confirmed,
    // then reads nothing more. Cancelling the write instead would replay it on the next start.
    [Fact]
    public async Task Stopping_finishes_and_confirms_the_transaction_in_hand_then_reads_no_more()
    {
        var log = new CallLog();
        using var stop = new CancellationTokenSource();
        var stream = new FakeChangeStream(log, Tx("0/10", Delete("a")), Tx("0/20", Delete("b")));
        var index = new RecordingSearchIndex(log) { OnApply = stop.Cancel };

        await new StreamChanges(stream, index).RunAsync(stop.Token);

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
