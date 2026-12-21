namespace EsCdc.Infrastructure.Tests;

// Where the integration tests find docker-compose's services; env vars override (e.g. when 5432
// is taken locally and Postgres runs on another port).
internal static class TestEnv
{
    public static string PgDsn =>
        Environment.GetEnvironmentVariable("PG_DSN") ?? "Host=localhost;Port=5432;Username=cdc;Password=cdc;Database=shop";

    public static Uri EsUrl => new(Environment.GetEnvironmentVariable("ES_URL") ?? "http://localhost:9200");
}
