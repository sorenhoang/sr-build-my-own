using EsCdc.Application.Cdc;
using EsCdc.Application.Products;
using EsCdc.Infrastructure.Elasticsearch;
using EsCdc.Infrastructure.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace EsCdc.Infrastructure;

public static class DependencyInjection
{
    private const string ElasticsearchClient = "elasticsearch";

    // Plain arguments instead of IConfiguration: Presentation reads PG_DSN / ES_URL and decides
    // defaults, Infrastructure only wires adapters.
    //
    // Everything is a singleton: the adapters are stateless, NpgsqlDataSource is the connection
    // pool, and one HttpClient per base address is the recommended way to reuse its sockets.
    // The container disposes both on shutdown.
    public static IServiceCollection AddInfrastructure(
        this IServiceCollection services, string pgDsn, Uri elasticsearchUrl, string indexPrefix, string slotName, string publication)
    {
        var productsIndex = indexPrefix + "products";

        services.AddSingleton(_ => NpgsqlDataSource.Create(pgDsn));

        // Keyed, so the host's own HttpClient registrations (if any) never get Elasticsearch's.
        // ponytail: a plain long-lived HttpClient ignores DNS changes; fine for localhost, use
        // IHttpClientFactory or SocketsHttpHandler.PooledConnectionLifetime if ES moves around.
        services.AddKeyedSingleton(ElasticsearchClient, (_, _) => new HttpClient { BaseAddress = elasticsearchUrl });
        HttpClient Es(IServiceProvider sp) => sp.GetRequiredKeyedService<HttpClient>(ElasticsearchClient);

        services.AddSingleton<IProductRepository, PostgresProductRepository>();
        // A reader per snapshot name: the name only exists once the worker has created the slot.
        services.AddSingleton<Func<string, ISnapshotReader>>(sp =>
            snapshot => new PostgresSnapshotReader(sp.GetRequiredService<NpgsqlDataSource>(), snapshot));
        // One instance behind both types: the worker needs the concrete one for EnsureSlotAsync.
        // M3: streaming replication + pgoutput (PostgresPollingChangeStream is the M2 version).
        services.AddSingleton(sp => new PgOutputChangeStream(
            sp.GetRequiredService<NpgsqlDataSource>(), pgDsn, slotName, publication));
        services.AddSingleton<IChangeStream>(sp => sp.GetRequiredService<PgOutputChangeStream>());
        services.AddSingleton<IProductSearch>(sp => new ElasticsearchProductSearch(Es(sp), productsIndex));
        services.AddSingleton(sp => new ElasticsearchSearchIndex(Es(sp), indexPrefix));
        services.AddSingleton<ISearchIndex>(sp => sp.GetRequiredService<ElasticsearchSearchIndex>());
        services.AddSingleton(sp => new ElasticsearchIndex(Es(sp), productsIndex));
        return services;
    }
}
