# Architecture

## Data flow

```mermaid
flowchart LR
  G["Storefront feed<br/>(event_generator.py)<br/>CSV file every ~3 s"] --> L[("landing/live/<br/>events_*.csv")]
  L --> S["Spark job, every 5 s<br/>read new files as text<br/>parse + normalise<br/>mark rejects"]
  S -->|"one transaction<br/>per micro-batch"| T{{"kk_sink.write_batch"}}
  T --> E[("live.events<br/>one row per event_id")]
  T --> Q[("live.quarantine<br/>raw line + reason")]
  T --> C[("live.event_conflicts")]
  T --> B[("live.scoreboard_minute<br/>minute x category")]
  T --> F[("live.ingested_files<br/>live.batches (ledger)")]
  E --> V["views: daily_category,<br/>scoreboard_today, ..."]
  B --> V
  V --> A["Analyst / Nana"]
  L -.-> W["freshness_alert.py<br/>every 10 s"]
  F -.-> W
  W -->|"fire / repeat / clear"| M["Mailpit inbox<br/>(on-call)"]
```

Spark holds no state of its own beyond which files it has read (its
checkpoint). Every decision that has to survive a crash, a replay or a
re-upload is made inside PostgreSQL, in the same transaction that stores the
rows (ADR-001, ADR-002).

## One micro-batch, and where a crash can land

```mermaid
sequenceDiagram
  participant FS as landing folder
  participant SP as Spark (driver)
  participant CK as checkpoint
  participant PG as PostgreSQL
  SP->>FS: list new files
  SP->>CK: offsets/N (batch N = these files)
  SP->>SP: parse lines, collect to driver
  SP->>PG: BEGIN
  SP->>PG: INSERT live.batches (query_id, N)
  Note over SP,PG: row already there? batch N committed before: ROLLBACK, skip
  SP->>PG: COPY lines to temp stage, classify each line
  SP->>PG: INSERT events (new ids only)
  SP->>PG: bump scoreboard from those inserted rows
  SP->>PG: quarantine, conflicts, ingested_files, batch totals
  SP->>PG: COMMIT
  SP->>CK: commits/N
  Note over SP,CK: crash before COMMIT: nothing visible, Spark re-runs N on restart<br/>crash after COMMIT, before commits/N: Spark re-runs N, ledger skips it
```

## Tables

```mermaid
erDiagram
  BATCHES ||--o{ INGESTED_FILES : "committed in"
  INGESTED_FILES ||--o{ EVENTS : "first copy came from"
  INGESTED_FILES ||--o{ QUARANTINE : "rejected lines of"
  INGESTED_FILES ||--o{ EVENT_CONFLICTS : "conflicting lines of"
  EVENTS }o--|| SCOREBOARD_MINUTE : "counted into (if counted_live)"
  BATCHES {
    text query_id PK
    bigint batch_id PK
    timestamptz committed_at
  }
  INGESTED_FILES {
    text file_name PK
    text query_id PK
    timestamptz landed_at
    timestamptz committed_at
    int data_rows "= inserted + duplicates + conflicts + quarantined"
  }
  EVENTS {
    text event_id PK
    timestamptz event_time
    date event_date_accra
    text event_type
    text category
    int quantity
    numeric revenue_ghs
    boolean counted_live
  }
  SCOREBOARD_MINUTE {
    timestamptz minute PK
    text category PK
    int views
    int cart_adds
    int purchases
  }
  QUARANTINE {
    text source_file PK
    text line_md5 PK
    int line_occ PK
    text reason
  }
  EVENT_CONFLICTS {
    text source_file PK
    text line_md5 PK
    int line_occ PK
    text event_id
  }
```

The feed's source table (what the storefront sends) is one CSV row per
event with the 12 columns listed in `event_generator.py`, sometimes a 13th
(`ab_variant`), sometimes no header; see data_findings.md.
