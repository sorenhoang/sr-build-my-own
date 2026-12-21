using EsCdc.Application.Cdc;
using EsCdc.Application.Products;
using EsCdc.Infrastructure.Elasticsearch;
using EsCdc.Infrastructure.Postgres;
using Microsoft.Extensions.DependencyInjection;

namespace EsCdc.Infrastructure.Tests;

// Unit tests: resolving doesn't connect anywhere (NpgsqlDataSource and HttpClient are lazy).
public class DependencyInjectionTests
{
    private static ServiceProvider Build() =>
        new ServiceCollection()
            .AddInfrastructure(
                pgDsn: "Host=localhost;Username=cdc;Password=cdc;Database=shop",
                elasticsearchUrl: new Uri("http://localhost:9200"),
                indexPrefix: "dotnet-",
                slotName: "cdc_dotnet",
                publication: "cdc_pub")
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

    [Fact]
    public void Registers_an_adapter_for_every_port()
    {
        using var provider = Build();

        Assert.IsType<PostgresProductRepository>(provider.GetRequiredService<IProductRepository>());
        Assert.IsType<ElasticsearchProductSearch>(provider.GetRequiredService<IProductSearch>());
        Assert.IsType<ElasticsearchSearchIndex>(provider.GetRequiredService<ISearchIndex>());
        Assert.IsType<PostgresSnapshotReader>(provider.GetRequiredService<Func<string, ISnapshotReader>>()("00000003-00000002-1"));
        Assert.Same(provider.GetRequiredService<PgOutputChangeStream>(), provider.GetRequiredService<IChangeStream>());
        Assert.Equal("cdc_dotnet", provider.GetRequiredService<PgOutputChangeStream>().SlotName);
    }

    [Fact]
    public void Products_index_name_uses_the_language_prefix()
    {
        using var provider = Build();

        Assert.Equal("dotnet-products", provider.GetRequiredService<ElasticsearchIndex>().Name);
    }
}
