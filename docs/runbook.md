# Runbook: kube-lineage-etl-guardian

## Normal flow
1. `cp .env.example .env`
2. `make bootstrap`
3. `make deploy`
4. `make trigger`
5. `make verify`

## Failcase
1. `make failcase`
2. Verify run blocks at `t05_gate`.
3. Inspect metrics + manifests in audit artifacts.

## Local dry run
1. Keep `config/settings.yaml` with `storage_backend: local`.
2. `python3 -m pip install -r requirements-dev.txt`
3. `PYTHONPATH=src python3 -m etl.pipeline run-all --run-id local-001 --inject-lineage-gap --tamper-replay-manifest`

## Teardown
- `make teardown`
