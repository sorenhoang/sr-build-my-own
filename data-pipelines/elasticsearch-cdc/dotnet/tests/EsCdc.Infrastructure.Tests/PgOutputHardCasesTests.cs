using EsCdc.Domain.Changes;
using EsCdc.Infrastructure.Postgres;
using Npgsql;

namespace EsCdc.Infrastructure.Tests;

// M7: the cases where pgoutput sends less than the row, checked against real WAL. Each test gets
// its own table, publication and slot, so it can ALTER the table or change its replica identity
// without touching products (which the API and other tests use at the same time).
[Trait("Category", "Integration")]
public sealed class PgOutputHardCasesTests : IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(TestEnv.PgDsn);
    private readonly string _table = $"m7_{Guid.NewGuid():N}";
    private string Publication => _table + "_pub";
    private string Slot => "cdc_test_" + _table;

    // ~19 KB of md5 hex: barely compressible, so Postgres stores it out of line (TOAST).
    private const string Big = "(select string_agg(md5(i::text), '') from generate_series(1, 600) i)";
    private const int BigLength = 600 * 32;

    private PgOutputChangeStream Stream() => new(_dataSource, TestEnv.PgDsn, Slot, Publication);

    public async Task InitializeAsync()
    {
        await Sql($"create table {_table} (id integer primary key, big text, n integer, doc jsonb, ns integer[], at timestamptz)");
        await Sql($"create publication {Publication} for table {_table}");
        await Stream().EnsureSlotAsync(CancellationToken.None);
    }

    public async Task DisposeAsync()
    {
        for (var i = 0; i < 50 && await SlotActive(); i++) await Task.Delay(100);
        await Sql("select pg_drop_replication_slot($1) from pg_replication_slots where slot_name = $1", Slot);
        await Sql($"drop publication if exists {Publication}");
        await Sql($"drop table if exists {_table}");
        await _dataSource.DisposeAsync();
    }

    private async Task Sql(string sql, params object[] args)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<bool> SlotActive()
    {
        await using var cmd = _dataSource.CreateCommand("select active from pg_replication_slots where slot_name = $1");
        cmd.Parameters.Add(new NpgsqlParameter { Value = Slot });
        return await cmd.ExecuteScalarAsync() is true;
    }

    // The changes of the first `count` non-empty transactions. DDL and writes to other tables still
    // produce (empty) transactions in the stream; they carry nothing for us.
    private async Task<List<ChangeEvent>> Changes(int count)
    {
        var stream = Stream();
        using var cts = new CancellationTokenSource(Timeout);
        var changes = new List<ChangeEvent>();
        await foreach (var transaction in stream.ReadAsync(cts.Token))
        {
            await stream.ConfirmAsync(transaction.CommitLsn, cts.Token);
            if (transaction.Changes.Count == 0) continue;
            changes.AddRange(transaction.Changes);
            if (--count == 0) break;
        }
        return changes;
    }

    [Fact]
    public async Task Default_identity_sends_an_update_without_the_unchanged_toast_value()
    {
        await Sql($"insert into {_table} (id, big, n) values (1, {Big}, 0)");
        await Sql($"update {_table} set n = 1 where id = 1");

        var changes = await Changes(2);

        Assert.Equal(BigLength, ((string)Assert.IsType<RowInserted>(changes[0]).Row["big"]!).Length);
        var update = Assert.IsType<RowUpdated>(changes[1]);
        Assert.True(update.Partial);
        Assert.False(update.Row.ContainsKey("big"));
        Assert.Equal(1L, update.Row["n"]);
    }

    [Fact]
    public async Task Full_identity_brings_the_unchanged_toast_value_back_through_the_old_row()
    {
        await Sql($"alter table {_table} replica identity full");
        await Sql($"insert into {_table} (id, big, n) values (1, {Big}, 0)");
        await Sql($"update {_table} set n = 1 where id = 1");
        await Sql($"delete from {_table} where id = 1");

        var changes = await Changes(3);

        var update = Assert.IsType<RowUpdated>(changes[1]);
        Assert.False(update.Partial);
        Assert.Equal("1", update.Key); // the primary key, though FULL flags every column
        Assert.Equal(BigLength, ((string)update.Row["big"]!).Length);
        Assert.Equal(new RowDeleted(_table, "1"), changes[2]);
    }

    [Fact]
    public async Task Primary_key_change_arrives_as_delete_of_the_old_key_then_the_new_row()
    {
        await Sql($"insert into {_table} (id, big, n) values (1, 'small', 0)");
        await Sql($"update {_table} set id = 2 where id = 1");

        var changes = await Changes(2);

        Assert.Equal(new RowDeleted(_table, "1"), changes[1]);
        Assert.Equal("2", Assert.IsType<RowUpdated>(changes[2]).Key);
    }

    [Fact]
    public async Task A_column_added_mid_stream_shows_up_in_later_rows()
    {
        await Sql($"insert into {_table} (id, n) values (1, 0)");
        await Sql($"alter table {_table} add column extra text");
        await Sql($"insert into {_table} (id, n, extra) values (2, 0, 'new')");

        var changes = await Changes(2);

        Assert.False(Assert.IsType<RowInserted>(changes[0]).Row.ContainsKey("extra"));
        Assert.Equal("new", Assert.IsType<RowInserted>(changes[1]).Row["extra"]);
    }

    [Fact]
    public async Task Json_arrays_and_infinity_survive_the_text_format()
    {
        await Sql($"insert into {_table} (id, doc, ns, at) values (1, $1::jsonb, $2, 'infinity')",
            """{"a":[1,2]}""", new int?[] { 1, null, 3 });

        var row = Assert.IsType<RowInserted>((await Changes(1)).Single()).Row;

        Assert.Equal("""{"a": [1, 2]}""", row["doc"]); // jsonb's text form; Npgsql also reads it as a string
        Assert.Equal(new object?[] { 1L, null, 3L }, row["ns"]);
        Assert.Equal(DateTimeOffset.MaxValue, row["at"]);
    }
}
