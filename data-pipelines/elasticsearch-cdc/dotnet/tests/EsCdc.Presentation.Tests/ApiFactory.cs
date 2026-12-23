using EsCdc.Application.Products;
using EsCdc.Domain.Products;
using EsCdc.Presentation.Workers;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace EsCdc.Presentation.Tests;

// The real host (routing, JSON, CORS, error handling) with the two product ports swapped for
// in-memory fakes, so HTTP-contract tests need neither Postgres nor Elasticsearch.
public sealed class ApiFactory : WebApplicationFactory<Program>
{
    public InMemoryProducts Products { get; } = new();
    public StubSearch Search { get; } = new();

    protected override void ConfigureWebHost(IWebHostBuilder builder) =>
        builder.ConfigureTestServices(services =>
        {
            // The CDC worker would connect to Postgres and Elasticsearch on startup.
            services.Remove(services.Single(d =>
                d.ServiceType == typeof(IHostedService) && d.ImplementationType == typeof(CdcWorker)));
            services.AddSingleton<IProductRepository>(Products);
            services.AddSingleton<IProductSearch>(Search);
        });
}

public sealed class InMemoryProducts : IProductRepository
{
    private readonly Dictionary<Guid, Product> _rows = [];

    // Same order as Postgres' "order by id desc": UUID v7 sorts by creation time.
    public Task<IReadOnlyList<Product>> ListAsync(CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<Product>>([.. _rows.Values.OrderByDescending(p => p.Id)]);

    public Task<Product?> GetAsync(Guid id, CancellationToken ct) => Task.FromResult(_rows.GetValueOrDefault(id));

    public Task AddAsync(Product product, CancellationToken ct)
    {
        _rows.Add(product.Id, product);
        return Task.CompletedTask;
    }

    public Task UpdateAsync(Product product, CancellationToken ct)
    {
        _rows[product.Id] = product;
        return Task.CompletedTask;
    }

    public Task<bool> DeleteAsync(Guid id, CancellationToken ct) => Task.FromResult(_rows.Remove(id));
}

public sealed class StubSearch : IProductSearch
{
    public List<(string Query, int Size)> Calls { get; } = [];
    public SearchResult? Result { get; set; }
    public Exception? Throw { get; set; }

    public Task<SearchResult> SearchAsync(string query, int size, CancellationToken ct)
    {
        Calls.Add((query, size));
        if (Throw is not null) throw Throw;
        return Task.FromResult(Result ?? new SearchResult(query, 0, 1, []));
    }
}
