# elasticsearch-cdc — .NET

Implements the shared spec in [../README.md](../README.md) with **.NET 10** and **Clean Architecture**.

Clean Architecture is a deliberate learning goal here: a CDC pipeline has little business logic, so
the layering is heavier than the problem needs. The exercise is to feel where the boundaries help
(testing the pipeline with fake ports, swapping the sink) and where they only add ceremony — write
both down under Learnings.

## Layers

```
            ┌──────────────────────────────────────────┐
            │ Presentation  (ASP.NET host, :8080)      │  composition root: DI wiring,
            │  ┌────────────────────────────────────┐  │  API endpoints, CDC BackgroundService
            │  │ Infrastructure                     │  │  Postgres (snapshot, replication,
            │  │  ┌──────────────────────────────┐  │  │  pgoutput decoding), Elasticsearch
            │  │  │ Application                  │  │  │  use cases + ports (interfaces)
            │  │  │  ┌────────────────────────┐  │  │  │
            │  │  │  │ Domain                 │  │  │  │  Lsn, ChangeEvent, Transaction,
            │  │  │  └────────────────────────┘  │  │  │  TableSchema — pure C#, no packages
            │  │  └──────────────────────────────┘  │  │
            │  └────────────────────────────────────┘  │
            └──────────────────────────────────────────┘
```

**Dependency rule:** references point inward only — `Domain ← Application ← Infrastructure ← Presentation`.
Enforced by `tests/EsCdc.Architecture.Tests`, which reads the `.csproj` files (the compiler silently
drops unused references, so checking assemblies would miss a bad reference until code used it).

| Project | Owns | May reference |
|---|---|---|
| `EsCdc.Domain` | `Lsn` value object, `ChangeEvent` (Insert/Update/Delete/Truncate), `Transaction`, `TableSchema`, document-id rule | nothing (no NuGet packages either) |
| `EsCdc.Application` | CDC ports: `IChangeStream`, `ISnapshotReader`, `ISearchIndex`; use cases `RunSnapshot`, `StreamChanges` (apply a transaction → ES → confirm LSN). Product: `IProductService`/`ProductService` + ports `IProductRepository`, `IProductSearch`. `AddApplication()` | Domain |
| `EsCdc.Infrastructure` | Adapters: Npgsql snapshot reader, replication connection + pgoutput decoder, `HttpClient` bulk writer, `AddInfrastructure()` DI extension | Application |
| `EsCdc.Presentation` | `Program.cs`, `Controllers/` (per `../api-spec.md`), `Workers/` (`BackgroundService` running `StreamChanges`) | Application, Infrastructure |

Rule of thumb when unsure where code goes: *does it know about Postgres, HTTP or ASP.NET?*
Yes → Infrastructure/Presentation. *Is it a decision about CDC semantics (ordering, idempotency,
when to confirm an LSN)?* → Application. *Is it a fact about the data itself?* → Domain.

Names above are the plan; they appear as milestones land (no empty folders "for later").

**Two styles, on purpose:**
- **CDC = hexagonal (ports & adapters).** Interfaces only where Application needs the outside world
  (ports); Infrastructure implements them (adapters); use cases (`StreamChanges`, `RunSnapshot`) are
  concrete classes.
- **Products = classic registration.** `IProductService` + `ProductService`, registered with
  `AddScoped<IProductService, ProductService>()` in `AddApplication()`.

Each layer registers its own services; Presentation calls `AddApplication()` and `AddInfrastructure()`.

## Layout

```
dotnet/
├── EsCdc.slnx
├── src/
│   ├── EsCdc.Domain/
│   ├── EsCdc.Application/
│   ├── EsCdc.Infrastructure/
│   └── EsCdc.Presentation/        # web SDK; port 8080 set in appsettings.json (Kestrel)
└── tests/
    ├── EsCdc.Domain.Tests/        # pure unit tests
    ├── EsCdc.Application.Tests/   # use cases against in-memory fake ports
    ├── EsCdc.Infrastructure.Tests/# pgoutput byte[] → message; integration vs docker-compose
    ├── EsCdc.Presentation.Tests/  # HTTP contract (api-spec.md) in-process, ports faked
    └── EsCdc.Architecture.Tests/  # dependency rule
```

## Run

```sh
cd ..                     # feature folder
docker compose up -d      # Postgres :5432, Elasticsearch :9200
cd dotnet
dotnet run --project src/EsCdc.Presentation    # http://localhost:8080/health
```

Config (env vars, per shared spec): `PG_DSN`, `ES_URL`, `CDC_SLOT` (default `cdc_dotnet`), `CDC_PUBLICATION`.

## Test

```sh
dotnet test EsCdc.slnx                                   # everything
dotnet test tests/EsCdc.Architecture.Tests               # dependency rule only
dotnet test EsCdc.slnx --filter "Category!=Integration"  # skip tests that need docker-compose
```

Integration tests (`[Trait("Category", "Integration")]`) need `docker compose up -d` in the feature
folder (`ES_URL` overrides Elasticsearch's address the same way `PG_DSN` does for Postgres). If port 5432 is taken locally, run Postgres elsewhere and point the tests at it:
`PG_DSN="Host=localhost;Port=55432;Username=cdc;Password=cdc;Database=shop" dotnet test EsCdc.slnx`.

Change-stream tests create their own `cdc_test_*` replication slots and drop them afterwards. A
killed test run can leave one behind, and a slot nobody reads keeps WAL forever, so check with
`select slot_name from pg_replication_slots` and clean up with
`select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name like 'cdc_test_%'`.

## Dependencies

| Package | Layer | Why not build it |
|---|---|---|
| ASP.NET Core (shared framework) | Presentation | Hosting, DI, config and HTTP are not the point of this exercise. |
| Microsoft.Extensions.DependencyInjection.Abstractions 10.0.x | Application | `AddApplication()` describes registrations; the host owns the container. Pinned to 10.x to match the ASP.NET Core 10 shared framework (`dotnet add` defaults to 11.x). |
| xUnit (+ Microsoft.Extensions.DependencyInjection in tests) | tests | Template default; the container verifies `AddApplication()` wiring. |
| Microsoft.AspNetCore.Mvc.Testing 10.0.x | tests | `WebApplicationFactory` hosts the real pipeline in memory, so the API contract is tested over HTTP without opening a port. |
| Npgsql 10.0.x | Infrastructure | Plain SQL for the product repository, snapshot and slot management. Pinned to 10.x: Npgsql 11 pulls `Microsoft.Extensions.*` 11.x into a .NET 10 app. M3 uses its `LogicalReplicationConnection` for the replication protocol (handshake, CopyBoth, keepalives, status updates) through the raw `StartLogicalReplication` API, and decodes pgoutput itself (`PgOutputDecoder`) instead of Npgsql's built-in decoder: the binary format is the lesson, the socket plumbing isn't. |

No MediatR / AutoMapper: use cases are plain classes called directly, mapping is explicit code.

## Learnings (.NET)

_Filled in per milestone: Clean Architecture costs vs benefits on a pipeline, `Channel<T>` and
`IAsyncEnumerable` for streaming, `BinaryPrimitives` for pgoutput, cancellation and shutdown._
