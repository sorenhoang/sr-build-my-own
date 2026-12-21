using System.Runtime.CompilerServices;
using EsCdc.Application.Cdc;
using EsCdc.Domain.Changes;
using Npgsql;

namespace EsCdc.Infrastructure.Postgres;

// Adapter for ISnapshotReader: every existing row as a RowInserted, streamed one at a time.
//
// Rows stay column name → value (not Product) because the pipeline is table-agnostic; the
// Elasticsearch document gets exactly the table's columns, which the strict mapping checks.
//
// ponytail: products only. Discover tables from pg_publication_tables (and keys from pg_index)
// when the publication gets a second table.
public sealed class PostgresSnapshotReader(NpgsqlDataSource dataSource) : ISnapshotReader
{
    private const string Table = "products";
    private const string KeyColumn = "id";

    public async IAsyncEnumerable<RowInserted> ReadAsync([EnumeratorCancellation] CancellationToken ct)
    {
        // A data reader streams from the server as it goes, so the table never sits in memory.
        // The connection stays open until the caller finishes enumerating (or disposes early).
        await using var cmd = dataSource.CreateCommand($"select * from {Table}");
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var key = reader.GetOrdinal(KeyColumn);

        while (await reader.ReadAsync(ct))
        {
            var row = new Dictionary<string, object?>(reader.FieldCount);
            for (var i = 0; i < reader.FieldCount; i++)
            {
                // DBNull → null: System.Text.Json would write DBNull as {}, which the mapping rejects.
                row[reader.GetName(i)] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            // Guid.ToString() is lowercase "D" form, the same text Postgres (and pgoutput) prints
            // for a uuid, so the snapshot and the live stream write to the same document _id.
            yield return new RowInserted(Table, reader.GetValue(key).ToString()!, row);
        }
    }
}
