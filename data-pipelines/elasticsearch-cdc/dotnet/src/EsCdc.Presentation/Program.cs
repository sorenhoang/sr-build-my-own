var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

// ponytail: placeholder until api-spec.md defines the endpoints; CDC BackgroundService lands in M1+.
app.MapGet("/health", () => Results.Ok());

app.Run();
