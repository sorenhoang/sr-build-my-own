using EsCdc.Application.Products;
using Microsoft.Extensions.DependencyInjection;

namespace EsCdc.Application.Tests;

public class DependencyInjectionTests
{
    // Ports are Infrastructure's job (AddInfrastructure); here fakes stand in for them.
    private static ServiceProvider Build() =>
        new ServiceCollection()
            .AddApplication()
            .AddScoped<IProductRepository, InMemoryProductRepository>()
            .AddScoped<IProductSearch, RecordingProductSearch>()
            .BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

    [Fact]
    public void Resolves_IProductService_as_ProductService()
    {
        using var provider = Build();
        using var scope = provider.CreateScope();

        Assert.IsType<ProductService>(scope.ServiceProvider.GetRequiredService<IProductService>());
    }

    [Fact]
    public void ProductService_is_scoped_one_instance_per_request()
    {
        using var provider = Build();
        using var a = provider.CreateScope();
        using var b = provider.CreateScope();

        var first = a.ServiceProvider.GetRequiredService<IProductService>();

        Assert.Same(first, a.ServiceProvider.GetRequiredService<IProductService>());
        Assert.NotSame(first, b.ServiceProvider.GetRequiredService<IProductService>());
    }

    [Fact]
    public void Uses_the_system_clock_unless_one_is_already_registered()
    {
        var fixedClock = new FixedClock(DateTimeOffset.UnixEpoch);

        using var defaults = new ServiceCollection().AddApplication().BuildServiceProvider();
        using var overridden = new ServiceCollection().AddSingleton<TimeProvider>(fixedClock).AddApplication().BuildServiceProvider();

        Assert.Same(TimeProvider.System, defaults.GetRequiredService<TimeProvider>());
        Assert.Same(fixedClock, overridden.GetRequiredService<TimeProvider>());
    }
}
