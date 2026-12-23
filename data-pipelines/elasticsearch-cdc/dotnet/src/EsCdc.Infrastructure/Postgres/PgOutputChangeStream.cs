using System.Runtime.CompilerServices;
using EsCdc.Application.Cdc;
using EsCdc.Domain.Changes;
using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.Internal;
using Npgsql.Replication.PgOutput;
using NpgsqlTypes;

namespace EsCdc.Infrastructure.Postgres;

// Adapter for IChangeStream, M3: the streaming replication protocol with the pgoutput plugin.
//
// Split of work: Npgsql's LogicalReplicationConnection speaks the replication protocol (the
// "replication=database" handshake, START_REPLICATION, the CopyBoth sub-protocol, XLogData frames,
// answering keepalives, periodic standby status updates). Each XLogData payload is handed over as
// raw bytes and decoded by PgOutputDecoder, which is the part this milestone is about.
//
// Push instead of poll: the server sends each transaction as soon as it commits, so latency is
// network + Elasticsearch's refresh, not a poll interval.
public sealed class PgOutputChangeStream(
    NpgsqlDataSource dataSource,
    string connectionString,
    string slotName,
    string publication) : IChangeStream
{
    private const string Plugin = "pgoutput";

    // The connection of the running ReadAsync: ConfirmAsync reports progress over it.
    private LogicalReplicationConnection? _connection;
    private Lsn _lastConfirmed;
    private Lsn _handedOut; // commit LSN of the last transaction yielded to the consumer

    // How often an idle session checks whether the slot can move past WAL it had nothing to send for.
    private static readonly TimeSpan IdleConfirmInterval = TimeSpan.FromSeconds(1);

    public string SlotName => slotName;

    public Task EnsureSlotAsync(CancellationToken ct) => ReplicationSlots.EnsureAsync(dataSource, slotName, Plugin, ct);

    public Task<bool> SlotExistsAsync(CancellationToken ct) => ReplicationSlots.ExistsAsync(dataSource, slotName, Plugin, ct);

    public Task<SlotStatus?> StatusAsync(CancellationToken ct) => ReplicationSlots.StatusAsync(dataSource, slotName, ct);

    // M6: (re)creates the slot over the replication protocol with EXPORT_SNAPSHOT and runs
    // initialLoad(snapshotName, consistentPoint) while that snapshot is still valid.
    //
    // The exported snapshot is the database exactly at the slot's consistent point: everything
    // committed before it is visible, and the slot streams everything committed after it. It is
    // only importable while this replication connection stays open and idle, which is why the
    // load runs inside this call instead of after it.
    //
    // An existing slot is dropped first: its position has nothing to do with the new snapshot.
    public async Task CreateSlotAsync(Func<string, Lsn, CancellationToken, Task> initialLoad, CancellationToken ct)
    {
        await using var connection = await OpenAsync(ct);
        if (await SlotExistsAsync(ct))
            await connection.DropReplicationSlot(slotName, wait: true, ct); // wait: a closing session may still hold it

        var slot = await connection.CreatePgOutputReplicationSlot(
            slotName, slotSnapshotInitMode: LogicalSlotSnapshotInitMode.Export, cancellationToken: ct);
        await initialLoad(slot.SnapshotName!, new Lsn((ulong)slot.ConsistentPoint), ct);
    }

    // Single-column primary keys of the published tables, by OID (pgoutput's relation id). Needed
    // for REPLICA IDENTITY FULL tables only, where the Relation message flags every column.
    // ponytail: read once per session; a table added to the publication mid-session with FULL
    // identity fails on its first change and works after the retry opens a new session.
    private async Task<Dictionary<uint, string>> PrimaryKeysAsync(CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("""
            select i.indrelid::oid, a.attname::text
            from pg_publication_tables p
            join pg_index i on i.indrelid = format('%I.%I', p.schemaname, p.tablename)::regclass
                           and i.indisprimary and i.indnkeyatts = 1
            join pg_attribute a on a.attrelid = i.indrelid and a.attnum = i.indkey[0]
            where p.pubname = $1
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = publication });
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var keys = new Dictionary<uint, string>();
        while (await reader.ReadAsync(ct)) keys[reader.GetFieldValue<uint>(0)] = reader.GetString(1);
        return keys;
    }

    // The data source's ConnectionString drops the password, hence the raw string. The slot name
    // as application_name makes this session easy to spot in pg_stat_replication.
    private async Task<LogicalReplicationConnection> OpenAsync(CancellationToken ct)
    {
        var connection = new LogicalReplicationConnection(
            new NpgsqlConnectionStringBuilder(connectionString) { ApplicationName = slotName }.ConnectionString);
        await connection.Open(ct);
        return connection;
    }

    // Never ends on its own. Starts at the slot's confirmed position (walLocation: null), so after a
    // restart or a failed ES write, every unconfirmed transaction is sent again: at-least-once.
    // Only one session can read a slot at a time; a second one fails with "slot is active".
    public async IAsyncEnumerable<Transaction> ReadAsync([EnumeratorCancellation] CancellationToken ct)
    {
        var decoder = new PgOutputDecoder(await PrimaryKeysAsync(ct)); // relation cache is per session
        await using var connection = await OpenAsync(ct);
        var payload = new MemoryStream();
        _connection = connection;
        try
        {
            // proto_version 1: whole transactions, sent after commit. publication_names: which
            // tables (cdc_pub = products), unlike test_decoding which decoded every table.
            var messages = connection.StartLogicalReplication(
                new PgOutputReplicationSlot(slotName), ct, walLocation: null,
                options: [new("proto_version", "1"), new("publication_names", publication)]);

            await using var reader = messages.GetAsyncEnumerator(ct);
            while (true)
            {
                var next = reader.MoveNextAsync().AsTask();
                while (await Task.WhenAny(next, Task.Delay(IdleConfirmInterval)) != next)
                    await ConfirmIdleAsync(connection);
                if (!await next) break;
                var message = reader.Current;

                // The payload is a stream over the socket and must be read before the next message.
                payload.SetLength(0);
                await message.Data.CopyToAsync(payload, ct);
                if (decoder.Decode(payload.GetBuffer().AsSpan(0, (int)payload.Length)) is not { } transaction)
                    continue;

                // The consumer either asks for the next transaction (leaving = false) or leaves the
                // loop, which disposes us right here, before Npgsql's own clean-up.
                var leaving = true;
                _handedOut = transaction.CommitLsn;
                try
                {
                    yield return transaction;
                    leaving = false;
                }
                finally
                {
                    if (leaving) await SettleAsync();
                }
            }
        }
        finally
        {
            _connection = null;
        }
    }

    // Standby status update: "flushed up to here". Postgres then moves the slot's
    // confirmed_flush_lsn and may recycle the WAL before it. Sent right away, not on Npgsql's next
    // periodic update (10s), so a restart re-sends as little as possible.
    public async Task ConfirmAsync(Lsn lsn, CancellationToken ct)
    {
        var connection = _connection
            ?? throw new InvalidOperationException("ConfirmAsync must be called while ReadAsync is running");
        connection.SetReplicationStatus(new NpgsqlLogSequenceNumber(lsn.Value));
        await connection.SendStatusUpdate(ct);
        _lastConfirmed = lsn;
    }

    // Writes to unpublished tables produce WAL but no transactions, so ConfirmAsync never runs and
    // the slot would lag (and keep that WAL) until the next published change. The walsender's
    // keepalives carry how far it has read, and Npgsql records that as LastReceivedLsn; once every
    // transaction handed out is confirmed, that position is safe to confirm too:
    // - a published transaction that committed before it was sent before that keepalive, so it was
    //   handed out (and, by the check below, confirmed) already;
    // - XLogData positions are never past their transaction's commit, so a transaction still
    //   arriving keeps LastReceivedLsn before its commit, and confirming that never skips it.
    // pg_recvlogical does the same.
    private async Task ConfirmIdleAsync(LogicalReplicationConnection connection)
    {
        var received = new Lsn((ulong)connection.LastReceivedLsn);
        if (_lastConfirmed < _handedOut || received <= _lastConfirmed) return;
        await ConfirmAsync(received, CancellationToken.None);
    }

    // M8, graceful shutdown: Npgsql ends a session with a cancel request over a separate
    // connection. It can reach the walsender before the last status update still in the
    // replication socket, and the server then drops that confirm, so the next start replays a
    // transaction that was already applied. Waiting until the slot shows the confirm closes that
    // window. Bounded: a session that is going away anyway shouldn't hang shutdown.
    // Defensive: the race was seen in M7 (2 of 7 runs) but didn't reproduce in ~90 tries during
    // M8, so no test fails without this; the cost is one query per session end.
    private async Task SettleAsync()
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(2);
        while (_lastConfirmed > Lsn.Zero && DateTime.UtcNow < deadline)
        {
            var status = await StatusAsync(CancellationToken.None);
            if (status is null || status.ConfirmedLsn >= _lastConfirmed) return;
            await Task.Delay(20);
        }
    }
}
