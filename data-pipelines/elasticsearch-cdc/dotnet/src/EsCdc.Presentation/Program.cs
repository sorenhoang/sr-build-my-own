using EsCdc.Application;
using EsCdc.Domain.Products;
using EsCdc.Infrastructure;
using EsCdc.Presentation.Workers;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Mvc;

var builder = WebApplication.CreateBuilder(args);

// Shared spec env vars (environment variables are part of IConfiguration by default).
// The port (8080) is fixed in appsettings.json, per api-spec.md.
var config = builder.Configuration;
builder.Services
    .AddApplication()
    .AddInfrastructure(
        pgDsn: config["PG_DSN"] ?? "Host=localhost;Port=5432;Username=cdc;Password=cdc;Database=shop",
        elasticsearchUrl: new Uri(config["ES_URL"] ?? "http://localhost:9200"),
        indexPrefix: "dotnet-",
        slotName: config["CDC_SLOT"] ?? "cdc_dotnet",
        publication: config["CDC_PUBLICATION"] ?? "cdc_pub");

builder.Services
    .AddControllers()
    // Web defaults already give camelCase. Respecting nullable annotations makes {"name": null}
    // a 400 instead of a null slipping into the entity.
    .AddJsonOptions(json => json.JsonSerializerOptions.RespectNullableAnnotations = true)
    // [ApiController] answers a body/query it can't bind with a ProblemDetails 400; the spec's
    // error shape is {error}, so the same messages are reshaped here.
    .ConfigureApiBehaviorOptions(api => api.InvalidModelStateResponseFactory = context =>
        new BadRequestObjectResult(new
        {
            error = "invalid request: " + string.Join("; ", context.ModelState.Values
                .SelectMany(entry => entry.Errors)
                .Select(e => string.IsNullOrEmpty(e.ErrorMessage) ? e.Exception?.Message : e.ErrorMessage)),
        }));

// Initial load on the first start (M6: under the slot's exported snapshot), then the live change stream.
builder.Services.AddHostedService<CdcWorker>();

// The UI is served from another origin (port 3000 or file://).
builder.Services.AddCors(cors => cors.AddDefaultPolicy(policy => policy
    .AllowAnyOrigin()
    .WithMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
    .WithHeaders("Content-Type")));

var app = builder.Build();

// Error responses need these headers too, or the browser hides the error body from the UI.
// CorsMiddleware adds them in Response.OnStarting, so they survive the exception handler
// clearing the response; tested in ApiTests.
app.UseCors();

// Exceptions thrown by controllers become {error}; bad input never gets here (see above).
app.UseExceptionHandler(errors => errors.Run(async context =>
{
    var (status, message) = context.Features.Get<IExceptionHandlerFeature>()?.Error switch
    {
        ProductValidationException e => (StatusCodes.Status400BadRequest, e.Message),
        // Details stay in the log (the middleware logs the exception); clients get a generic message.
        _ => (StatusCodes.Status500InternalServerError, "internal server error"),
    };
    context.Response.StatusCode = status;
    await context.Response.WriteAsJsonAsync(new { error = message });
}));

app.MapControllers();

app.Run();
