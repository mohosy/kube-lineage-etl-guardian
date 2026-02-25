import pandas as pd

from etl.lineage import build_manifest, manifest_mismatch_ratio


def _frame() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"event_id": "a", "source_system": "motion", "source_file_id": "m-1", "batch_seq": 1},
            {"event_id": "b", "source_system": "motion", "source_file_id": "m-1", "batch_seq": 2},
            {"event_id": "c", "source_system": "vision", "source_file_id": "v-1", "batch_seq": 1},
        ]
    )


def test_manifest_signature_is_stable() -> None:
    first = build_manifest(_frame())
    second = build_manifest(_frame())
    assert first["signature"] == second["signature"]


def test_manifest_mismatch_ratio_nonzero_when_changed() -> None:
    left = build_manifest(_frame())
    changed = _frame().copy()
    changed.loc[0, "source_file_id"] = "tampered"
    right = build_manifest(changed)
    assert manifest_mismatch_ratio(left, right) > 0.0
