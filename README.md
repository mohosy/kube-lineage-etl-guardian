# kube-lineage-etl-guardian

Kubernetes ETL project focused on **lineage manifest integrity**.

## Core idea
Before publish, the pipeline recomputes lineage on replay and blocks promotion if provenance no longer matches.

Flow:
- Ingest telemetry envelopes with source metadata.
- Normalize canonical events (drop source gaps).
- Build primary lineage manifest (counts + signature).
- Recompute replay manifest.
- Gate publish on missing-source pressure + manifest mismatch.

## Why this is distinct
This repo emphasizes provenance trust and reproducibility, not just DAG execution.

## DAG (`lineage_guardian_etl`)
1. `t01_generate`
2. `t02_ingest`
3. `t03_transform`
4. `t04_replay`
5. `t05_gate`
6. `t06_publish`
7. `t07_audit`

## Gate metrics
- `missing_source_ratio`
- `manifest_mismatch_ratio`

## Quick demo
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`
6. `make failcase` (lineage gap + replay tamper)

## Commands
- `make bootstrap`
- `make deploy`
- `make seed`
- `make trigger`
- `make verify`
- `make failcase`
- `make teardown`
