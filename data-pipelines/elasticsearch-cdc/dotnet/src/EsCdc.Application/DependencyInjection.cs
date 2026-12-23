using EsCdc.Application.Products;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace EsCdc.Application;

public static class DependencyInjection
{
    // Each layer registers its own services; Presentation just calls AddApplication() and
    // AddInfrastructure(). Only the Abstractions package is referenced here: Application describes
    // registrations, the host owns the actual container.
    public static IServiceCollection AddApplication(this IServiceCollection services)
    {
        // TryAdd: a test or host that registered its own clock first keeps it.
        services.TryAddSingleton(TimeProvider.System);

        // Scoped = one instance per HTTP request, matching the scoped repository it depends on.
        services.AddScoped<IProductService, ProductService>();

        // ponytail: CDC use cases (StreamChanges, RunSnapshot) get registered with the
        // BackgroundService in Presentation — it's a singleton, so they need their own scope.
        return services;
    }
}
