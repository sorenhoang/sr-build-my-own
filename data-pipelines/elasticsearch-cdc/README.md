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
- Ordering (M8): every write carries its commit LSN as the document version (`version_type=external_gte`),
  so an older write never overwrites a newer one. Snapshot rows use the slot's consistent point.
- Failures (M8): a write Elasticsearch may accept later (429, 5xx, unreachable) is retried with backoff,
  forever. A change it rejects as malformed (other 4xx) goes to the `{prefix}dead-letter` index with
  the error and the row, and the pipeline moves on.
- Lag (M8): `GET /cdc/status` (see [api-spec.md](api-spec.md)), also shown in the test UI's header.
  While idle, the backend confirms the walsender's keepalive position, so lag settles near 0. Stopping the app finishes and confirms
  the transaction in hand instead of abandoning it.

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

**M1 — snapshot.** A `_bulk` response is HTTP 200 even when items failed; the real result is the
per-item `errors` flag. Search is near-real-time: a document is retrievable by id at once
(`GET _doc` reads the translog) but searchable only after the next refresh (1s by default), which
is most of the end-to-end latency from M3 on. `_delete_by_query` (used for TRUNCATE) only sees
refreshed documents, so refresh first.

**M2 — logical decoding over SQL.** The slot is the bookmark *and* the liability: it keeps WAL
from its confirmed position on, also while the consumer is down, so an abandoned slot fills the
disk. `pg_logical_slot_get_changes` consumes what it returns — a crash before the sink write loses
it; `peek` + `pg_replication_slot_advance` after the write is the safe pair. Advancing to a
transaction's COMMIT LSN skips exactly that transaction. Create the slot *before* the snapshot,
or a row written between "snapshot finished reading" and "slot exists" is lost for good (a test
reproduces it). `test_decoding` prints every value as text with its type name; converting it is
what keeps streamed documents identical to snapshot ones.

**M3 — streaming + pgoutput.** The server pushes each transaction at commit; no poll interval.
pgoutput is binary, big-endian, NUL-terminated strings, values still in text format. Relation
messages (table → columns, types, key flags) come once per session, not per change, so the decoder
is stateful and must be per session. Key columns come from the Relation's flags; tables from the
publication (test_decoding ignored publications). A slot's plugin is fixed at creation, so moving
from M2 to M3 means a new slot. Only one session can read a slot at a time.

**M4 — apply per transaction.** One transaction is the unit of confirmation, not of HTTP
requests: a large transaction is split into several `_bulk` requests (ES rejects requests over
100 MB, which would otherwise stall the pipeline forever) and the LSN is confirmed after the last
one. Half-applied transactions are safe because every write is an idempotent upsert/delete by `_id`.

**M5 — checkpointing.** A standby reports three positions: *write* (received), *flush* (durably
stored), *apply* (applied). For a CDC sink "stored" and "applied" are the same event — Elasticsearch
acknowledged the write — so flush = apply = the last applied COMMIT LSN, and the slot's
`confirmed_flush_lsn` follows flush. Apply-then-confirm gives at-least-once: a crash in between
replays the transaction (tested end to end); confirm-then-apply would be at-most-once and lose it.
Testing it end to end needs care: a write made while the snapshot is still running reaches the
sink through the snapshot, not the stream, and quietly hides the bug under test.

**M6 — consistent initial load.** `CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT` returns a snapshot
name next to the slot's consistent point. A second session imports it (`BEGIN ISOLATION LEVEL
REPEATABLE READ; SET TRANSACTION SNAPSHOT '…'`) and sees the database exactly as of that point —
MVCC makes this cheap, nothing is locked or copied — while the slot streams exactly what committed
after it: no gap, no overlap. The catch is lifetime: the snapshot is importable only while the
creating replication connection stays open and idle, so the load runs *inside* slot creation. And
"the slot exists" no longer means "the load finished" (the slot exists from the moment the load
starts), so completion needs its own marker, written after the last batch; without it a load cut
short is never redone (found by a test that stops the worker mid-load).

**M7 — what pgoutput doesn't send.** Probed on real WAL before coding:
- *Unchanged TOAST.* A value over ~2 KB is stored out of line; an UPDATE that doesn't touch it sends
  the column as "unchanged" with no value. Indexing that row as-is would blank the field, so the
  update is marked partial and merged into the stored document (`_bulk` `update` + `doc`).
- *REPLICA IDENTITY FULL* logs the whole old row, TOASTed values included, so the missing value can
  be copied from it and the row is complete again — paid for with a bigger WAL on every UPDATE and
  DELETE. Surprise: under FULL the Relation message flags *every* column as identity, so the flags
  stop telling you the primary key; it has to come from the catalog (`pg_index`).
- *Primary key change* arrives as old key + new row. In the index that's a move: delete the old
  `_id`, write the new one, or a ghost document stays behind.
- *DDL is not in the stream.* `ALTER TABLE` produces an empty transaction; the only sign is a fresh
  Relation message before the next change, whose rows simply carry the new column. A `strict`
  mapping then rejects every write until someone updates it; `dynamic: false` keeps the new field in
  `_source`, unindexed, and the pipeline keeps flowing.
- *Types* travel as text: jsonb is its text form, arrays are `{1,NULL,3}` literals, timestamps can
  be `infinity`. Whatever the stream does must match what the snapshot reader produces for the same
  value, or a row looks different depending on which path indexed it.

Side finding: ending a replication session can lose its last status update (Npgsql stops streaming
with a cancel request on another connection, which can overtake the update still in the socket).
The transaction is then delivered again next session: exactly the case at-least-once exists for.

**M8 — the operational half.**
- *Backpressure is the pull loop.* The next transaction is read only after the current one is
  confirmed. Until then nobody reads the socket, TCP flow control stops the walsender, and the
  backlog waits in Postgres's WAL (where `lagBytes` shows it), not in the consumer's memory.
- *Ordering via versions.* LSNs only grow, which makes the commit LSN a ready-made document version:
  `external_gte` lets Elasticsearch drop any write older than what it holds (a 409, which the sink
  counts as success). `gte`, not `external`, because one transaction can write a row twice under the
  same LSN, and a replay repeats it. Gaps: the update API (partial rows, M7) has no external
  versioning, and a delete's tombstone (which blocks a late older write) lives only 60s
  (`index.gc_deletes`).
- *Transient vs permanent.* Retrying forever is right for an outage and wrong for a malformed
  change: that one fails on every retry and blocks every transaction behind it (head-of-line
  blocking). The `_bulk` item status tells them apart; a permanent failure becomes a dead letter,
  keyed by LSN + document so a replay doesn't duplicate it.
- *Lag has two meanings.* `confirmed_flush_lsn` behind the WAL head is work not yet in Elasticsearch;
  `restart_lsn` behind it is WAL the server keeps on disk for the slot. With a publication on some
  tables only, writes elsewhere grow the first while there is nothing to do: pgoutput skips those
  transactions entirely, so nothing would get confirmed until the next published change. The
  walsender's keepalives still say how far it has read, and once every transaction handed out is
  confirmed, confirming that position is safe (a published commit before it was already sent, and
  a transaction still arriving never reports a position past its own commit). So an idle session
  confirms it every second, and an idle pipeline settles near `lagBytes` 0 (Postgres keeps writing a few bytes of background records). A test that writes WAL
  pgoutput never sends (`pg_logical_emit_message`) checks it, and another one that a transaction
  handed out but not confirmed still comes back after a restart.
- *Graceful stop.* Stopping should finish the transaction in hand, not cancel it. The trap in .NET:
  Npgsql aborts the replication session the moment the read's cancellation token fires, even while
  the consumer is busy elsewhere, so the confirm after the write goes nowhere and the next start
  replays it (a test caught it). The read token is now cancelled only between transactions. The
  M7 side finding (last confirm overtaken by the cancel request) is guarded too: the session waits
  for the slot to show its last confirm before letting go. That race no longer reproduced in ~90
  tries, so this guard is defensive, not proven by a failing test.
