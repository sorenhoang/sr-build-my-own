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
}
