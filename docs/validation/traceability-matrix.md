# Traceability Matrix

| Requirement | Implementation | Evidence |
|---|---|---|
| Lineage manifest generation | `src/etl/lineage.py::build_manifest` | `tests/unit/test_lineage.py` |
| Replay mismatch detection | `src/etl/lineage.py::manifest_mismatch_ratio` | `tests/unit/test_lineage.py` |
| Gate enforcement | `src/quality/gate.py`, `src/etl/pipeline.py::stage_gate` | `tests/unit/test_gate.py` |
| Replay-safe serving writes | `src/etl/publish.py` | `tests/integration/test_postgres_upsert.py` |
