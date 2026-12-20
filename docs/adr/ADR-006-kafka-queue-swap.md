# ADR-006: Queue-source prototype and the cost of switching

* Status: partially implemented; end-to-end queue run not verified
* Date: 2026-12-20
* Related: the lab brief (queue stretch), `docker-compose.yml`, `event_generator.py`,
  `jobs/stream_events.py`, ADR-001, ADR-002, ADR-004

## Context

The folder feed is sufficient at the measured volume. The brief's stretch asks
whether a future queue would require rebuilding the pipeline. The current code
contains a Kafka-compatible source branch and the generator can publish to
Redpanda, but this submission has no successful queue replay/reconciliation
evidence. Treat the path as a prototype, not a production-ready migration.

## Decision

Keep the folder source as the default. The Spark job can select a Kafka topic
with `--kafka-topic <topic>`; its parser and PostgreSQL transaction sink remain
the same. Each message contains one CSV row, and the generator adds a
`batch_file` header. The source branch uses that header as `source_file` and
the broker message timestamp as `landed_ts`.

The sink's guarantees are independent of the source:

* Raw events are keyed by `event_id` in PostgreSQL.
* Scoreboard increments are in the same PostgreSQL transaction and only use
  newly inserted events.
* A batch retry is guarded by the PostgreSQL batch ledger.

These safeguards should make a replay safe, but the queue path has not yet
been run through a replay and independent reconciliation. Do not present that
claim as tested until the queue drill has been completed.

## Offsets, ordering, partitions, and recovery

Spark Structured Streaming records Kafka offset ranges in its **checkpoint**.
It does not use broker consumer-group committed offsets as the source of truth
for this query. `startingOffsets=earliest` applies when creating a query with
a new checkpoint; an existing checkpoint resumes from its own recorded
offsets. Preserve the checkpoint across normal restarts. If it is lost, the
query starts from the earliest offsets still retained by the topic, and the
PostgreSQL event key makes overlap safe; messages already expired from the
topic cannot be recovered from that topic.

The compose example creates a topic with three partitions. A keyed producer
can preserve ordering for one session within its assigned partition, but
there is no total order across partitions. A streaming source can read
partitions in parallel; the current `foreachBatch` sink collects each batch
on one driver and writes it in one database transaction, so more partitions
do not make PostgreSQL writes parallel or remove that single-writer limit.

The compose file does not set topic retention. Therefore this project does
not promise a recovery window: inspect the effective Redpanda topic settings
and configure retention explicitly before relying on replay. Production
retention must exceed the longest expected outage plus the time needed to
detect, repair, and catch up, with capacity sized for peak traffic.

## What remains source-specific

The existing freshness checker and reconciliation command scan landing
folders. They do not measure broker-to-queryable latency or independently
reconcile topic offsets. A real queue deployment needs equivalent
source-aware freshness telemetry and a replay/reconciliation procedure before
it can claim the brief's full queue guarantees.

## Alternatives and recommendation

| Option | Assessment |
|---|---|
| Keep the folder feed | Recommended now: it meets the measured freshness target without a broker, and the poll loader is a simpler fallback (ADR-004). |
| Move to Kafka/Redpanda now | Not recommended: it adds broker operations, retention and offset management without solving a current volume problem. |
| Revisit when the storefront needs durable buffering, multiple independent consumers, or a queue-based contract | Re-evaluate the source adapter, retention objective, reconciliation, and operational ownership together; the shared parser and sink can remain. |

**Recommendation as of 2026-12-20:** do not switch Kloud Kart's production
feed to a queue yet. Before any switch, run the topic ingestion and whole-feed
replay, prove raw and scoreboard equality against an independent source
reconciliation, configure and record retention, and adapt freshness alerts.
