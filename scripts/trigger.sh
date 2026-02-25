#!/usr/bin/env bash
set -euo pipefail

RUN_ID="manual-$(date -u +%Y%m%dT%H%M%SZ)"
CONF='{"inject_lineage_gap": false, "tamper_replay_manifest": false}'

kubectl -n airflow exec deploy/airflow-scheduler -- \
  airflow dags trigger lineage_guardian_etl --run-id "$RUN_ID" --conf "$CONF"

echo "Triggered run: $RUN_ID"
