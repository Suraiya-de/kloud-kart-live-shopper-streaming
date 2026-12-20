# Architecture

## Data flow

![Kloud Kart data flow](architecture/data-flow.svg)

Editable source: [data-flow.drawio](architecture/data-flow.drawio) (spec:
`architecture/data-flow.yaml`). The queue source in ADR-006 is a prototype and
is not drawn.

Spark holds no state of its own beyond which files it has read (its
checkpoint). Every decision that has to survive a crash, a replay or a
re-upload is made inside PostgreSQL, in the same transaction that stores the
rows (ADR-001, ADR-002).

## One micro-batch, and where a crash can land

![One micro-batch and where a crash can land](architecture/micro-batch.svg)

Editable source: [micro-batch.drawio](architecture/micro-batch.drawio) (spec: `architecture/micro-batch.yaml`).

## Tables

![The live schema](architecture/tables.svg)

Editable source: [tables.drawio](architecture/tables.drawio) (spec: `architecture/tables.yaml`).

The feed's source table (what the storefront sends) is one CSV row per
event with the 12 columns listed in `event_generator.py`, sometimes a 13th
(`ab_variant`), sometimes no header; see data_findings.md.
