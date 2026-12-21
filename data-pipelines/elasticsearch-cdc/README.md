# elasticsearch-cdc

Stream row changes from **PostgreSQL** into **Elasticsearch** in near real time using
**logical replication** — no polling of `updated_at`, no dual writes from the app.

Why build it: CDC (Debezium, Airbyte, PeerDB…) is a black box until you've read the WAL
yourself. This exercise covers the Postgres replication protocol, binary message decoding,
exactly-where-did-I-stop checkpointing, and the snapshot-vs-stream consistency problem.

## Architecture

```
 ┌────────────┐  WAL   ┌──────────────────┐ pgoutput  ┌───────────┐  _bulk   ┌───────────────┐
 │ app writes │ ─────▶ │ Postgres         │ ────────▶ │ CDC       │ ───────▶ │ Elasticsearch │
 │ (SQL)      │        │ publication+slot │ ◀──────── │ consumer  │ ◀─────── │ index per     │
 └────────────┘        └──────────────────┘ flush LSN └───────────┘   ack    │ table         │
                                                                             └───────────────┘
```

## Components

| Component | Role |
|---|---|
| Postgres (`wal_level=logical`) | Source. A **publication** picks the tables; a **replication slot** keeps WAL until we confirm it. |
| Replication reader | Opens a replication connection, `START_REPLICATION … LOGICAL`, receives `CopyData` frames, answers keepalives. |
| pgoutput decoder | Turns binary messages (`Relation`, `Begin`, `Insert`, `Update`, `Delete`, `Commit`, `Truncate`) into typed change events. |
| Transformer | Row tuple + relation metadata → JSON document; primary key → document `_id`. |
| ES sink | Batches events per transaction into `_bulk` requests; handles partial failures. |
| Checkpointer | Sends standby status updates with the flushed LSN — **only after ES acknowledged** the batch. |

## Shared spec (all languages)

- Infra: `docker compose up -d` in this folder. Postgres `localhost:5432` (db `shop`, user/pass `cdc`), ES `localhost:9200`.
- Config via env vars: `PG_DSN`, `ES_URL`, `CDC_SLOT` (default `cdc_<lang>`), `CDC_PUBLICATION` (default `cdc_pub`).
  Each language uses **its own slot** so all three can run side by side.
- Source schema: `customers`, `products`, `orders` (defined in `docs/` when M0 lands).
- Index name = table name (with a per-language prefix while experimenting, e.g. `go-orders`). Document `_id` = primary key.
- `INSERT`/`UPDATE` → index the full row. `DELETE` → delete the document. `TRUNCATE` → delete-by-query on the index.
- Delivery: **at-least-once**; writes must be idempotent so replays are harmless.
- Restart: resumes from the slot's `confirmed_flush_lsn` without losing or permanently duplicating changes.

## Milestones (simple → advanced)

| # | Milestone | You learn |
|---|---|---|
| M0 | Infra + seed: compose up, schema, seed script, publication | `wal_level`, publications, `REPLICA IDENTITY` |
| M1 | One-shot snapshot: `SELECT *` → ES `_bulk` | ES mappings, bulk API and its partial-failure response |
| M2 | Poll logical decoding over SQL with `test_decoding`: `pg_logical_slot_peek_changes`, then `pg_replication_slot_advance` once ES has the changes (`get_changes` would consume them before they are safe) | slots, LSNs, why an unconsumed slot bloats WAL |
| M3 | Streaming replication protocol: `START_REPLICATION` + pgoutput binary decoding | pgwire `CopyBoth`, XLogData/keepalive frames, big-endian parsing |
| M4 | Apply to ES, batched per transaction | Begin/Commit boundaries, idempotent upserts by `_id` |
| M5 | Checkpointing + crash safety: flush LSN after ES ack | write vs flush vs apply LSN, at-least-once semantics |
| M6 | Consistent initial load: slot `EXPORT_SNAPSHOT` → snapshot under that txn → stream from slot point | MVCC snapshots, the snapshot/stream gap |
| M7 | Hard cases: `REPLICA IDENTITY FULL`, unchanged TOAST columns (`'u'`), schema change mid-stream, type mapping (numeric, timestamptz, json, arrays) | what pgoutput *doesn't* send you |
| M8 | Production-ish: backpressure, ordering via ES external versioning (version = LSN), retries + dead-letter, slot-lag metrics, graceful shutdown | the operational half of CDC |

## Learnings

_Filled in as milestones land — the why, the surprises, and how the three languages differed._
