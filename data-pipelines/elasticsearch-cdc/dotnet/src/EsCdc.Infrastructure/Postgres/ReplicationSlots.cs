using EsCdc.Domain.Changes;
using Npgsql;

namespace EsCdc.Infrastructure.Postgres;

// The slot is the bookmark of a change stream. Postgres keeps every WAL record from the slot's
// confirmed position on, even while the app is down, and that's also the catch: an abandoned slot
// makes WAL pile up until the disk is full. Drop slots you no longer read (pg_drop_replication_slot).
public static class ReplicationSlots
{
    // Must run before the snapshot: every change committed after this point is kept by the slot,
    // so whatever the snapshot misses, the stream replays.
    public static async Task EnsureAsync(NpgsqlDataSource dataSource, string slotName, string plugin, CancellationToken ct)
    {
        if (!await ExistsAsync(dataSource, slotName, plugin, ct))
        {
            await using var create = dataSource.CreateCommand("select pg_create_logical_replication_slot($1, $2)");
            create.Parameters.Add(new NpgsqlParameter { Value = slotName });
            create.Parameters.Add(new NpgsqlParameter { Value = plugin });
            await create.ExecuteNonQueryAsync(ct);
        }
    }

    public static async Task<bool> ExistsAsync(NpgsqlDataSource dataSource, string slotName, string plugin, CancellationToken ct)
    {
        await using var find = dataSource.CreateCommand(
            "select plugin from pg_replication_slots where slot_name = $1 and database = current_database()");
        find.Parameters.Add(new NpgsqlParameter { Value = slotName });
        var existing = (string?)await find.ExecuteScalarAsync(ct);

        if (existing is not null && existing != plugin)
        {
            // A slot's output plugin is fixed at creation (M2 test_decoding vs M3 pgoutput).
            throw new InvalidOperationException(
                $"Slot '{slotName}' uses the {existing} plugin, this reader needs {plugin}. " +
                $"Drop it (select pg_drop_replication_slot('{slotName}')) or set CDC_SLOT to another name.");
        }
        return existing is not null;
    }

    // M8: how far behind the slot is, in bytes of WAL. Null when the slot doesn't exist (yet).
    // ponytail: pgoutput skips transactions that touch no published table, so writes to other
    // tables grow LagBytes with nothing to apply until the next published change is confirmed.
    // Confirming the keepalive's WAL position while idle would fix that; Npgsql's raw
    // replication API doesn't surface keepalives.
    public static async Task<SlotStatus?> StatusAsync(NpgsqlDataSource dataSource, string slotName, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("""
            select active, confirmed_flush_lsn::text, pg_current_wal_lsn()::text,
                   pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint,
                   pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint
            from pg_replication_slots where slot_name = $1
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = slotName });
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) return null;
        return new SlotStatus(slotName, reader.GetBoolean(0), Lsn.Parse(reader.GetString(1)),
            Lsn.Parse(reader.GetString(2)), reader.GetInt64(3), reader.GetInt64(4));
    }
}

public sealed record SlotStatus(string Slot, bool Active, Lsn ConfirmedLsn, Lsn WalLsn, long LagBytes, long RetainedWalBytes);
