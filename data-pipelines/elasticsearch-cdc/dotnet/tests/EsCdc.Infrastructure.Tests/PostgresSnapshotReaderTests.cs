using System.Data;
using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Postgres;
using Npgsql;

namespace EsCdc.Infrastructure.Tests;

// Integration tests: read the seeded products table (`docker compose up -d`, or PG_DSN).
[Trait("Category", "Integration")]
public sealed class PostgresSnapshotReaderTests : IAsyncLifetime
{
    private static readonly CancellationToken Ct = CancellationToken.None;

    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(TestEnv.PgDsn);

    public Task InitializeAsync() => Task.CompletedTask;
    public async Task DisposeAsync() => await _dataSource.DisposeAsync();

    private async Task<List<RowInserted>> ReadAll(string? snapshot = null)
    {
        var rows = new List<RowInserted>();
        await foreach (var row in new PostgresSnapshotReader(_dataSource, snapshot).ReadAsync(Ct))
            rows.Add(row);
        return rows;
    }

    [Fact]
    public async Task Reads_every_row_of_the_table()
    {
        await using var count = _dataSource.CreateCommand("select count(*) from products");
        var expected = (long)(await count.ExecuteScalarAsync())!;

        var rows = await ReadAll();

        Assert.Equal(expected, rows.Count);
        Assert.All(rows, r => Assert.Equal("products", r.Table));
    }

    [Fact]
    public async Task Key_is_the_primary_key_as_text()
    {
        var rows = await ReadAll();

        // Same text form pgoutput uses for uuid, so snapshot and stream address the same _id.
        Assert.All(rows, r => Assert.Equal(((Guid)r.Row["id"]!).ToString(), r.Key));
    }

    [Fact]
    public async Task Row_holds_every_column_with_clr_values()
    {
        var laptop = (await ReadAll()).Single(r => (string)r.Row["name"]! == "Laptop Dell XPS 13").Row;

        Assert.Equal(
            ["id", "name", "description", "category", "price", "tags", "created_at", "updated_at"],
            laptop.Keys);
        Assert.Equal(1299.00m, laptop["price"]);
        Assert.Equal(["laptop", "ultrabook"], (string[])laptop["tags"]!);
    }

    [Fact]
    public async Task Sql_null_becomes_null_not_DBNull()
    {
        var id = Guid.CreateVersion7();
        await using (var insert = _dataSource.CreateCommand(
                         "insert into products (id, name, category, price) values ($1, 'Snapshot Null Test', 'test', 1)"))
        {
            insert.Parameters.Add(new NpgsqlParameter { Value = id });
            await insert.ExecuteNonQueryAsync();
        }

        try
        {
            var row = (await ReadAll()).Single(r => r.Key == id.ToString()).Row;

            // DBNull would serialize to {} and be rejected by the index's mapping.
            Assert.Null(row["description"]);
        }
        finally
        {
            await using var delete = _dataSource.CreateCommand("delete from products where id = $1");
            delete.Parameters.Add(new NpgsqlParameter { Value = id });
            await delete.ExecuteNonQueryAsync();
        }
    }

    // M6: an exported snapshot (here from pg_export_snapshot; in the worker from the slot) fixes
    // the point in time the reader sees, whatever commits afterwards.
    [Fact]
    public async Task Reading_under_an_exported_snapshot_sees_the_table_as_it_was_then()
    {
        // The snapshot stays importable only while the exporting transaction is open.
        await using var holder = await _dataSource.OpenConnectionAsync();
        await using var tx = await holder.BeginTransactionAsync(IsolationLevel.RepeatableRead);
        await using var export = new NpgsqlCommand("select pg_export_snapshot()", holder, tx);
        var snapshot = (string)(await export.ExecuteScalarAsync())!;

        var id = Guid.CreateVersion7();
        await using (var insert = _dataSource.CreateCommand(
                         "insert into products (id, name, category, price) values ($1, 'After Export', 'test', 1)"))
        {
            insert.Parameters.Add(new NpgsqlParameter { Value = id });
            await insert.ExecuteNonQueryAsync();
        }

        try
        {
            Assert.DoesNotContain(id.ToString(), (await ReadAll(snapshot)).Select(r => r.Key));
            Assert.Contains(id.ToString(), (await ReadAll()).Select(r => r.Key));
        }
        finally
        {
            await using var delete = _dataSource.CreateCommand("delete from products where id = $1");
            delete.Parameters.Add(new NpgsqlParameter { Value = id });
            await delete.ExecuteNonQueryAsync();
        }
    }
}
