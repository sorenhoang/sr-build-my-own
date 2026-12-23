using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Postgres;
using Npgsql;

namespace EsCdc.Infrastructure.Tests;

// Integration tests against the feature's Postgres over a real replication connection. Each test
// owns a slot and drops it afterwards: a forgotten slot pins WAL on the server forever. Other test
// classes write to products at the same time, so assertions only look at rows created here.
[Trait("Category", "Integration")]
public sealed class PgOutputChangeStreamTests : IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(TestEnv.PgDsn);
    private readonly string _slot = $"cdc_test_{Guid.NewGuid():N}";
    private readonly List<Guid> _created = [];

    private PgOutputChangeStream Stream(string? slot = null) =>
        new(_dataSource, TestEnv.PgDsn, slot ?? _slot, publication: "cdc_pub");

    public Task InitializeAsync() => Stream().EnsureSlotAsync(CancellationToken.None);

    public async Task DisposeAsync()
    {
        // The walsender of a just-closed session can hold the slot for a moment.
        for (var i = 0; i < 50 && await SlotActive(_slot); i++) await Task.Delay(100);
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

    private async Task<T?> Scalar<T>(string sql, params object[] args)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        return (T?)await cmd.ExecuteScalarAsync();
    }

    private async Task<bool> SlotActive(string slot) =>
        await Scalar<bool?>("select active from pg_replication_slots where slot_name = $1", slot) == true;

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

    private async Task<Lsn> ConfirmedLsn() =>
        Lsn.Parse((await Scalar<string>("select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1", _slot))!);

    // Reads until `count` transactions touching `id` arrived, confirming each one like StreamChanges does.
    private async Task<List<Transaction>> ReadUntil(PgOutputChangeStream stream, Guid id, int count = 1, bool confirm = true)
    {
        // A previous session's walsender may still be letting go of the slot.
        for (var i = 0; i < 50 && await SlotActive(_slot); i++) await Task.Delay(100);
        using var cts = new CancellationTokenSource(Timeout);
        var found = new List<Transaction>();
        await foreach (var transaction in stream.ReadAsync(cts.Token))
        {
            if (confirm) await stream.ConfirmAsync(transaction.CommitLsn, cts.Token);
            if (!Touches(transaction, id)) continue;
            found.Add(transaction);
            if (found.Count >= count) break;
        }
        return found;
    }

    [Fact]
    public async Task Ensuring_the_slot_twice_is_harmless_and_uses_pgoutput()
    {
        await Stream().EnsureSlotAsync(CancellationToken.None);

        Assert.Equal("pgoutput", await Scalar<string>("select plugin from pg_replication_slots where slot_name = $1", _slot));
    }

    [Fact]
    public async Task A_slot_with_another_plugin_is_refused()
    {
        var other = $"cdc_test_{Guid.NewGuid():N}";
        await Sql("select pg_create_logical_replication_slot($1, 'test_decoding')", other);
        try
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => Stream(other).EnsureSlotAsync(CancellationToken.None));
            Assert.Contains("test_decoding", error.Message);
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
        Assert.Equal(id.ToString(), insert.Key);
        Assert.Equal(id, insert.Row["id"]);
        Assert.Equal("O'Brien Lamp", insert.Row["name"]);
        Assert.Null(insert.Row["description"]);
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

    // M8: Npgsql ends a session with a cancel request on a separate connection, which can
    // overtake the last status update still in the replication socket; the server then drops
    // that confirm. The stream waits for the server to apply it before letting the session go,
    // so the slot is already there when the read loop is left (this was flaky before M8).
    [Fact]
    public async Task Confirm_moves_the_slot_on_the_server_before_the_session_ends()
    {
        var id = await Insert();

        var transaction = (await ReadUntil(Stream(), id)).Single();

        Assert.True(await ConfirmedLsn() >= transaction.CommitLsn);
    }

    // M8: the slot's lag is what a CDC pipeline is monitored by. lagBytes = WAL written since the
    // last confirm (work not yet in Elasticsearch); retainedWalBytes = WAL the server must keep
    // for the slot (the disk it costs).
    [Fact]
    public async Task Status_reports_how_far_the_slot_is_behind()
    {
        var id = await Insert();

        var before = await Stream().StatusAsync(CancellationToken.None);
        var transaction = (await ReadUntil(Stream(), id)).Single();
        var after = await Stream().StatusAsync(CancellationToken.None);

        Assert.NotNull(before);
        Assert.True(before.LagBytes > 0);
        Assert.True(before.ConfirmedLsn < transaction.CommitLsn);
        Assert.True(before.WalLsn >= transaction.CommitLsn);
        Assert.True(before.RetainedWalBytes >= before.LagBytes);
        Assert.NotNull(after);
        Assert.True(after.ConfirmedLsn >= transaction.CommitLsn);
        Assert.Null(await Stream($"cdc_test_{Guid.NewGuid():N}").StatusAsync(CancellationToken.None));
    }

    // WAL that pgoutput never sends (here a logical message; in real life writes to unpublished
    // tables) would otherwise hold the slot back until the next published change.
    private async Task<Lsn> WriteUnpublishedWal()
    {
        await Sql("select pg_logical_emit_message(false, 'cdc-test', 'not published', flush => true)");
        return Lsn.Parse((await Scalar<string>("select pg_current_wal_lsn()::text"))!);
    }

    // Reads (and confirms, like StreamChanges) in the background until cancelled.
    private async Task Drain(PgOutputChangeStream stream, CancellationToken ct)
    {
        for (var i = 0; i < 50 && await SlotActive(_slot); i++) await Task.Delay(100);
        try
        {
            await foreach (var t in stream.ReadAsync(ct)) await stream.ConfirmAsync(t.CommitLsn, ct);
        }
        catch (OperationCanceledException) { }
    }

    private async Task<bool> Eventually(Func<Task<bool>> condition)
    {
        for (var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(8); DateTime.UtcNow < deadline; await Task.Delay(100))
            if (await condition()) return true;
        return false;
    }

    [Fact]
    public async Task An_idle_session_moves_the_slot_past_wal_it_has_nothing_to_send_for()
    {
        using var cts = new CancellationTokenSource(Timeout);
        var reading = Drain(Stream(), cts.Token);
        await Task.Delay(500);
        var written = await WriteUnpublishedWal();

        Assert.True(await Eventually(async () => await ConfirmedLsn() >= written));
        await cts.CancelAsync();
        await reading;
    }

    [Fact]
    public async Task An_idle_session_never_moves_past_a_transaction_that_is_not_confirmed()
    {
        var id = await Insert();
        using (var cts = new CancellationTokenSource(Timeout))
        {
            var handedOut = false;
            try
            {
                // The consumer got the transaction but never confirmed it (still applying, or failing).
                await foreach (var t in Stream().ReadAsync(cts.Token))
                {
                    if (!Touches(t, id) || handedOut) continue;
                    handedOut = true;
                    await WriteUnpublishedWal();
                    cts.CancelAfter(TimeSpan.FromSeconds(3)); // idle long enough for keepalives
                }
            }
            catch (OperationCanceledException) { }
            Assert.True(handedOut);
        }

        Assert.Single(await ReadUntil(Stream(), id)); // a restart still gets it
    }

    [Fact]
    public async Task Confirmed_transactions_are_not_delivered_again_but_unconfirmed_ones_are()
    {
        var confirmed = await Insert();
        await ReadUntil(Stream(), confirmed);                          // read + confirm

        var unconfirmed = await Insert();
        await ReadUntil(Stream(), unconfirmed, confirm: false);        // read, "crash" before confirm

        // A fresh session (= after restart) starts at the slot's confirmed position.
        var seen = new List<Guid>();
        for (var i = 0; i < 50 && await SlotActive(_slot); i++) await Task.Delay(100);
        using var cts = new CancellationTokenSource(Timeout);
        await foreach (var t in Stream().ReadAsync(cts.Token))
        {
            if (Touches(t, confirmed)) seen.Add(confirmed);
            if (Touches(t, unconfirmed)) { seen.Add(unconfirmed); break; }
        }

        Assert.Equal([unconfirmed], seen);
    }

    [Fact]
    public async Task A_change_made_while_streaming_is_pushed_without_polling()
    {
        var stream = Stream();
        var id = Guid.CreateVersion7();
        var reading = ReadUntil(stream, id);

        await Task.Delay(500); // the session is now open and idle
        _created.Add(id);
        await Sql("insert into products (id, name, category, price) values ($1, 'Late', 'test', 1)", id);

        Assert.Single(await reading);
    }

    // M5: the three positions a standby reports. write = received (Npgsql tracks it), flush and
    // replay = what ConfirmAsync reports once Elasticsearch has the transaction.
    [Fact]
    public async Task Session_reports_its_progress_in_pg_stat_replication_under_the_slot_name()
    {
        var id = await Insert();
        var stream = Stream();
        using var cts = new CancellationTokenSource(Timeout);
        for (var i = 0; i < 50 && await SlotActive(_slot); i++) await Task.Delay(100);

        await foreach (var transaction in stream.ReadAsync(cts.Token))
        {
            await stream.ConfirmAsync(transaction.CommitLsn, cts.Token);
            if (!Touches(transaction, id)) continue;

            string? flush = null;
            for (var i = 0; i < 50 && (flush is null || Lsn.Parse(flush) < transaction.CommitLsn); i++)
            {
                await Task.Delay(100);
                flush = await Scalar<string>("select flush_lsn::text from pg_stat_replication where application_name = $1", _slot);
            }
            Assert.NotNull(flush); // found under application_name = slot name
            Assert.True(Lsn.Parse(flush) >= transaction.CommitLsn);
            break;
        }
    }

    [Fact]
    public async Task Slot_exists_reports_the_server_state()
    {
        Assert.True(await Stream().SlotExistsAsync(CancellationToken.None));
        Assert.False(await Stream($"cdc_test_{Guid.NewGuid():N}").SlotExistsAsync(CancellationToken.None));
    }

    // M6: the slot's exported snapshot and the slot's stream meet exactly. A row committed before
    // the slot is in the snapshot and not in the stream; one committed after is the reverse.
    [Fact]
    public async Task A_new_slot_exports_a_snapshot_that_lines_up_with_the_stream()
    {
        var before = await Insert("Before Slot");
        var after = Guid.Empty;
        var snapshot = new List<string>();
        var stream = Stream();

        // Replaces the slot InitializeAsync created.
        await stream.CreateSlotAsync(async (name, consistentPoint, ct) =>
        {
            Assert.True(consistentPoint > Lsn.Zero);
            after = await Insert("After Slot");
            await foreach (var row in new PostgresSnapshotReader(_dataSource, name).ReadAsync(ct))
                snapshot.Add(row.Key);
        }, CancellationToken.None);

        Assert.Contains(before.ToString(), snapshot);
        Assert.DoesNotContain(after.ToString(), snapshot);

        var streamed = new List<Transaction>();
        using var cts = new CancellationTokenSource(Timeout);
        await foreach (var transaction in stream.ReadAsync(cts.Token))
        {
            streamed.Add(transaction);
            if (Touches(transaction, after)) break;
        }
        Assert.DoesNotContain(streamed, t => Touches(t, before));
    }

    [Fact]
    public async Task Confirm_outside_a_session_is_an_error()
    {
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => Stream().ConfirmAsync(new Lsn(1), CancellationToken.None));
    }
}
