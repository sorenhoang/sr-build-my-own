using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Npgsql;

namespace EsCdc.Presentation.Tests;

// GET /cdc/status reads the real slot and dead-letter index, so it needs docker-compose.
[Trait("Category", "Integration")]
public sealed class CdcStatusTests : IAsyncLifetime
{
    private static readonly string PgDsn =
        Environment.GetEnvironmentVariable("PG_DSN") ?? "Host=localhost;Port=5432;Username=cdc;Password=cdc;Database=shop";
    private readonly NpgsqlDataSource _dataSource = NpgsqlDataSource.Create(PgDsn);
    private readonly string _slot = $"cdc_test_{Guid.NewGuid():N}";
    private readonly ApiFactory _factory = new();

    public Task InitializeAsync() => Sql("select pg_create_logical_replication_slot($1, 'pgoutput')");

    public async Task DisposeAsync()
    {
        await _factory.DisposeAsync();
        await Sql("select pg_drop_replication_slot($1) from pg_replication_slots where slot_name = $1");
        await _dataSource.DisposeAsync();
    }

    private async Task Sql(string sql)
    {
        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.Add(new NpgsqlParameter { Value = _slot });
        await cmd.ExecuteNonQueryAsync();
    }

    private HttpClient Client(string slot) =>
        _factory.WithWebHostBuilder(host => host.UseSetting("CDC_SLOT", slot)).CreateClient();

    [Fact]
    public async Task Reports_the_slot_position_and_lag()
    {
        using var response = await Client(_slot).GetAsync("/cdc/status");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var status = JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement;
        Assert.Equal(_slot, status.GetProperty("slot").GetString());
        Assert.False(status.GetProperty("active").GetBoolean());
        Assert.Matches("^[0-9A-F]+/[0-9A-F]+$", status.GetProperty("confirmedLsn").GetString());
        Assert.Matches("^[0-9A-F]+/[0-9A-F]+$", status.GetProperty("walLsn").GetString());
        Assert.True(status.GetProperty("lagBytes").GetInt64() >= 0);
        Assert.True(status.GetProperty("retainedWalBytes").GetInt64() >= 0);
        Assert.True(status.GetProperty("deadLetters").GetInt64() >= 0);
    }

    [Fact]
    public async Task A_missing_slot_is_503_with_an_error()
    {
        using var response = await Client("cdc_test_missing").GetAsync("/cdc/status");

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Contains("cdc_test_missing", await response.Content.ReadAsStringAsync());
    }
}
