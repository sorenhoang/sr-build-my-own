using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Postgres;
using Npgsql;

namespace EsCdc.Infrastructure.Tests;

// Integration tests against the feature's Postgres. Each test owns a slot and drops it afterwards:
// a forgotten slot pins WAL on the server forever. Other test classes write to the same table at
// the same time, so assertions only look at rows these tests created.
[Trait("Category", "Integration")]
public sealed class PostgresPollingChangeStreamTests : IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(TestEnv.PgDsn);
    private readonly string _slot = $"cdc_test_{Guid.NewGuid():N}";
    private readonly List<Guid> _created = [];

    private PostgresPollingChangeStream Stream() =>
        new(_dataSource, _slot, pollInterval: TimeSpan.FromMilliseconds(50));

    public Task InitializeAsync() => Stream().EnsureSlotAsync(CancellationToken.None);

    public async Task DisposeAsync()
    {
        await Sql("select pg_drop_replication_slot($1) from pg_replication_slots where slot_name = $1", _slot);
        await Sql("delete from products where id = any($1)", _created.ToArray());
        await _dataSource.DisposeAsync();
    }

    private async Task Sql(string sql, params object[] args)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<Guid> Insert(string name = "Stream Test")
    {
        var id = Guid.CreateVersion7();
        _created.Add(id);
        await Sql("insert into products (id, name, category, price, tags) values ($1, $2, 'test', 12.50, '{a,\"b c\"}')", id, name);
        return id;
    }

    private static bool Touches(Transaction t, Guid id) =>
        t.Changes.Any(c => c switch
        {
            RowInserted r => r.Key,
            RowUpdated u => u.Key,
            RowDeleted d => d.Key,
            _ => null,
        } == id.ToString());

    // Reads until `count` transactions touching `id` arrived, confirming each one like StreamChanges does.
    private async Task<List<Transaction>> ReadUntil(PostgresPollingChangeStream stream, Guid id, int count = 1)
    {
        using var cts = new CancellationTokenSource(Timeout);
        var found = new List<Transaction>();
        await foreach (var transaction in stream.ReadAsync(cts.Token))
        {
            await stream.ConfirmAsync(transaction.CommitLsn, cts.Token);
            if (!Touches(transaction, id)) continue;
            found.Add(transaction);
            if (found.Count == count) break;
        }
        return found;
    }

    [Fact]
    public async Task Ensuring_the_slot_twice_is_harmless()
    {
        await Stream().EnsureSlotAsync(CancellationToken.None);

        await using var cmd = _dataSource.CreateCommand("select plugin from pg_replication_slots where slot_name = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = _slot });
        Assert.Equal("test_decoding", await cmd.ExecuteScalarAsync());
    }

    [Fact]
    public async Task A_slot_with_another_plugin_is_refused()
    {
        var other = $"cdc_test_{Guid.NewGuid():N}";
        await Sql("select pg_create_logical_replication_slot($1, 'pgoutput')", other);
        try
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => new PostgresPollingChangeStream(_dataSource, other).EnsureSlotAsync(CancellationToken.None));
            Assert.Contains("pgoutput", error.Message);
        }
        finally
        {
            await Sql("select pg_drop_replication_slot($1)", other);
        }
    }

    [Fact]
    public async Task Insert_arrives_as_a_committed_transaction_with_typed_row()
    {
        var id = await Insert("O'Brien Lamp");

        var transaction = (await ReadUntil(Stream(), id)).Single();

        var insert = Assert.IsType<RowInserted>(Assert.Single(transaction.Changes));
        Assert.Equal("products", insert.Table);
        Assert.Equal(id, insert.Row["id"]);
        Assert.Equal("O'Brien Lamp", insert.Row["name"]);
        Assert.Equal(12.50m, insert.Row["price"]);
        Assert.Equal(new[] { "a", "b c" }, insert.Row["tags"]);
        Assert.IsType<DateTimeOffset>(insert.Row["created_at"]);
        Assert.True(transaction.CommitLsn > Lsn.Zero);
    }

    [Fact]
    public async Task Update_and_delete_arrive_in_commit_order()
    {
        var id = await Insert();
        await Sql("update products set price = 9.99 where id = $1", id);
        await Sql("delete from products where id = $1", id);

        var transactions = await ReadUntil(Stream(), id, count: 3);

        Assert.IsType<RowInserted>(transactions[0].Changes.Single());
        Assert.Equal(9.99m, Assert.IsType<RowUpdated>(transactions[1].Changes.Single()).Row["price"]);
        Assert.Equal(new RowDeleted("products", id.ToString()), transactions[2].Changes.Single());
        Assert.True(transactions[0].CommitLsn < transactions[1].CommitLsn);
        Assert.True(transactions[1].CommitLsn < transactions[2].CommitLsn);
    }

    [Fact]
    public async Task Changes_of_one_transaction_stay_together()
    {
        var a = Guid.CreateVersion7();
        var b = Guid.CreateVersion7();
        _created.AddRange([a, b]);
        await Sql("insert into products (id, name, category, price) values ($1, 'A', 'test', 1), ($2, 'B', 'test', 1)", a, b);

        var transaction = (await ReadUntil(Stream(), a)).Single();

        Assert.Equal(2, transaction.Changes.Count);
    }

    [Fact]
    public async Task Confirmed_transactions_are_not_delivered_again_but_unconfirmed_ones_are()
    {
        var confirmed = await Insert();
        await ReadUntil(Stream(), confirmed); // reads and confirms

        var unconfirmed = await Insert();
        using (var cts = new CancellationTokenSource(Timeout))
        {
            // Read without confirming: like a crash between the ES write and the confirm.
            await foreach (var t in Stream().ReadAsync(cts.Token))
                if (Touches(t, unconfirmed)) break;
        }

        // A fresh reader (= after restart) starts at the slot's confirmed position.
        var seen = new List<Guid>();
        using var restart = new CancellationTokenSource(Timeout);
        await foreach (var t in Stream().ReadAsync(restart.Token))
        {
            if (Touches(t, confirmed)) seen.Add(confirmed);
            if (Touches(t, unconfirmed)) { seen.Add(unconfirmed); break; }
        }

        Assert.Equal([unconfirmed], seen);
    }

    [Fact]
    public async Task A_change_made_while_reading_is_picked_up_by_polling()
    {
        var stream = Stream();
        var id = Guid.CreateVersion7();
        var reading = ReadUntil(stream, id);

        await Task.Delay(300); // the reader is now polling an empty slot
        _created.Add(id);
        await Sql("insert into products (id, name, category, price) values ($1, 'Late', 'test', 1)", id);

        Assert.Single(await reading);
    }
}
