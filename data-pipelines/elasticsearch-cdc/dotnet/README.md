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

The initial load runs once per slot; later starts resume the slot. To load again from scratch,
delete the index (`curl -X DELETE localhost:9200/dotnet-products`) and restart: the missing
completion marker makes the worker recreate the slot and snapshot again. That is also how an
existing index picks up a mapping change (M7 switched `dynamic` from `strict` to `false`).

`curl localhost:8080/cdc/status` shows the slot's lag and the dead-letter count (M8). Rejected
changes are in `dotnet-dead-letter`: `curl 'localhost:9200/dotnet-dead-letter/_search?pretty'`.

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

**Clean Architecture on a pipeline.** Worth it where the outside world is swapped or faked: the
CDC loop (`StreamChanges`) was written and tested against in-memory ports before any Postgres code
existed, and M2 → M3 replaced the whole change stream without touching Application or Presentation
logic. Ceremony where nothing varies: product CRUD is a pass-through, and the worker has to reach
for concrete adapters (`EnsureSlotAsync`, `ElasticsearchIndex`) because setup steps don't fit the
ports.

**`IAsyncEnumerable` is the natural shape of a change stream.** `ReadAsync` yields a transaction,
and the consumer's `await foreach` pulls the next one only after it has applied and confirmed the
current one — backpressure for free, no `Channel<T>` needed so far. `[EnumeratorCancellation]`
carries the token into the iterator; breaking out of the loop disposes the replication connection.

**`BinaryPrimitives` + a `ref struct` reader** decode pgoutput without copies: big-endian reads
straight off a `ReadOnlySpan<byte>`.

**Npgsql replication API.** `LogicalReplicationConnection` handles the protocol;
`StartLogicalReplication` (namespace `Npgsql.Replication.Internal`) hands over raw XLogData
payloads, each a stream that must be read before the next message. `SetReplicationStatus` alone
only records progress: it's sent with the next periodic status update (10s) and *not* on dispose,
so `SendStatusUpdate` right after is what makes a confirm stick (a mutation test caught this).
`NpgsqlDataSource.ConnectionString` omits the password, so the replication connection gets the raw
string. `CreatePgOutputReplicationSlot(…, LogicalSlotSnapshotInitMode.Export)` returns the snapshot
name and consistent point (M6); `DropReplicationSlot(…, wait: true)` waits for a closing session to
let go of the slot instead of failing. Npgsql's `BeginTransactionAsync` sends `BEGIN` lazily with
the next command, so `SET TRANSACTION SNAPSHOT` is still the transaction's first statement. Breaking
out of the replication enumeration makes Npgsql send a cancel request ("canceling statement due to
user request" in the Postgres log), which can overtake the last `SendStatusUpdate` still in the
socket: a test reading `confirmed_flush_lsn` after the session closed was flaky until it waited for
the confirm while the session was still open (M7). M8 moved that wait into the stream itself.
Npgsql also aborts the session as soon as the token passed to `StartLogicalReplication` is
cancelled, not only at the next read: cancelling it while a transaction was being written to
Elasticsearch made the following confirm vanish, so shutdown cancels that token only between
transactions.

**Async iterators know when the consumer leaves.** `yield return` inside `try/finally` with a flag
set after it: if the consumer asks for the next item the flag is set; if it breaks out (or throws),
`DisposeAsync` runs the `finally` with the flag unset, and `await` is allowed there. That's how
the change stream waits for its last confirm before Npgsql's own clean-up runs (M8).

**Npgsql does track keepalives**, contrary to an earlier note here: a keepalive's WAL position
lands in `LastReceivedLsn` (a probe showed it move right after writes to an unpublished table),
even though the raw API never yields keepalives. The change stream doesn't `await foreach` the
messages: it races `MoveNextAsync()` against a 1s `Task.Delay`, and each time the delay wins with
every handed-out transaction confirmed, it confirms `LastReceivedLsn`. `SendStatusUpdate` while a
read is pending is fine; Npgsql's own periodic feedback does the same. Test gotcha: a
non-transactional `pg_logical_emit_message` isn't flushed on its own, so `pg_current_wal_lsn()`
doesn't move until something else flushes; `flush => true` (PG 17+) fixes that.

**Hosting.** An exception escaping `BackgroundService.ExecuteAsync` stops the whole host (.NET 6+
default), so the worker retries; `Task.Delay(…, stoppingToken)` makes shutdown end the wait.
Minimal API vs controllers: controllers were chosen; `[ApiController]`'s ProblemDetails 400 had to
be reshaped to the spec's `{error}`. UUID v7 has millisecond precision and random bits below it, so
two ids from the same millisecond have no defined order (a flaky test found it).

**Testing pipelines.** Mutation checks (break the code on purpose, expect a red test) found three
tests that passed for the wrong reason: a snapshot-gap test that never hit the gap, `operator: and`
on infix search not pinned, and crash tests that reached the sink through the snapshot instead of
the stream. In M6 the same habit confirmed the snapshot-completion marker is load-bearing: resuming
whenever the slot exists, or writing the marker before the load, both turn a stop mid-load into a
half-empty index.
