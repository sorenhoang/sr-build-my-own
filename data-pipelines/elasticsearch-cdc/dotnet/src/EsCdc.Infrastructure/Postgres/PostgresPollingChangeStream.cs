using System.Runtime.CompilerServices;
using EsCdc.Application.Cdc;
using EsCdc.Domain.Changes;
using Npgsql;

namespace EsCdc.Infrastructure.Postgres;

// Adapter for IChangeStream, M2 flavour: logical decoding polled over plain SQL with test_decoding.
// M3 replaces it with the streaming replication protocol (START_REPLICATION + pgoutput).
//
// Kept as the M2 reference implementation; the app runs PgOutputChangeStream (M3).
//
// Peek + advance instead of get_changes: pg_logical_slot_get_changes consumes what it returns, so
// a crash before the Elasticsearch write would lose those changes. Peeking leaves the slot where it
// is; ConfirmAsync advances it only after StreamChanges has applied the transaction.
public sealed class PostgresPollingChangeStream(
    NpgsqlDataSource dataSource,
    string slotName,
    TimeSpan? pollInterval = null) : IChangeStream
{
    private const string Plugin = "test_decoding";

    // ponytail: products only, like PostgresSnapshotReader. test_decoding decodes every table in
    // the database (it ignores publications; pgoutput in M3 honours cdc_pub).
    private const string Table = "products";
    private const string KeyColumn = "id";

    // Polling trades latency for simplicity: a change shows up within one interval, plus
    // Elasticsearch's 1s refresh. M3's streaming protocol pushes changes instead.
    private readonly TimeSpan _pollInterval = pollInterval ?? TimeSpan.FromMilliseconds(500);

    // upto_nchanges is a soft cap: Postgres stops at the first transaction boundary past it, so a
    // batch never splits a transaction. ponytail: one huge transaction still arrives in one piece.
    private const int MaxChangesPerPoll = 1000;

    public string SlotName => slotName;

    public Task EnsureSlotAsync(CancellationToken ct) => ReplicationSlots.EnsureAsync(dataSource, slotName, Plugin, ct);

    // Never ends on its own: polls until cancelled. Each poll starts at the slot's confirmed
    // position, so transactions yielded but not confirmed (ES write failed) come back next time.
    public async IAsyncEnumerable<Transaction> ReadAsync([EnumeratorCancellation] CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var transactions = await PollAsync(ct);
            if (transactions.Count == 0)
            {
                await Task.Delay(_pollInterval, ct);
                continue;
            }

            foreach (var transaction in transactions)
                yield return transaction;
        }
    }

    // The COMMIT line's LSN is where the transaction ends: advancing there skips it and nothing after.
    public async Task ConfirmAsync(Lsn lsn, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("select pg_replication_slot_advance($1, $2::pg_lsn)");
        cmd.Parameters.Add(new NpgsqlParameter { Value = slotName });
        cmd.Parameters.Add(new NpgsqlParameter { Value = lsn.ToString() });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task<List<Transaction>> PollAsync(CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            "select lsn::text, data from pg_logical_slot_peek_changes($1, null, $2, 'include-timestamp', '1')");
        cmd.Parameters.Add(new NpgsqlParameter { Value = slotName });
        cmd.Parameters.Add(new NpgsqlParameter { Value = MaxChangesPerPoll });
        await using var reader = await cmd.ExecuteReaderAsync(ct);

        // Rows come as BEGIN, changes…, COMMIT; a Transaction is emitted at its COMMIT.
        var transactions = new List<Transaction>();
        var changes = new List<ChangeEvent>();
        while (await reader.ReadAsync(ct))
        {
            var data = reader.GetString(1);
            if (data.StartsWith("BEGIN ", StringComparison.Ordinal))
            {
                changes = [];
            }
            else if (data.StartsWith("COMMIT ", StringComparison.Ordinal))
            {
                var (xid, committedAt) = TestDecoding.ParseCommit(data);
                transactions.Add(new Transaction(xid, Lsn.Parse(reader.GetString(0)), committedAt, changes));
            }
            else if (data.StartsWith($"table public.{Table}: ", StringComparison.Ordinal))
            {
                changes.Add(TestDecoding.ParseChange(data, KeyColumn));
            }
            // Other tables are skipped, but their transactions still arrive (empty) and get
            // confirmed: otherwise the slot would never move past them.
        }
        return transactions;
    }
}
