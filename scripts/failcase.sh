#!/usr/bin/env bash
set -euo pipefail

RUN_ID="lineage-fail-$(date -u +%Y%m%dT%H%M%SZ)"
CONF='{"inject_lineage_gap": true, "tamper_replay_manifest": true}'

kubectl -n airflow exec deploy/airflow-scheduler -- \
  airflow dags trigger lineage_guardian_etl --run-id "$RUN_ID" --conf "$CONF"

echo "Triggered failcase: $RUN_ID"
