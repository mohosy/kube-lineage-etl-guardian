from __future__ import annotations

import hashlib
import json

import pandas as pd


def build_manifest(frame: pd.DataFrame) -> dict[str, object]:
    source_system_counts = frame.groupby("source_system").size().sort_index().to_dict()
    source_file_counts = frame.groupby("source_file_id").size().sort_index().to_dict()

    rows = []
    for _, row in frame.sort_values("event_id").iterrows():
        rows.append(
            {
                "event_id": row["event_id"],
                "source_system": row["source_system"],
                "source_file_id": row["source_file_id"],
                "batch_seq": int(row["batch_seq"]),
            }
        )

    signature = hashlib.sha256(json.dumps(rows, sort_keys=True).encode("utf-8")).hexdigest()

    return {
        "event_count": int(len(frame)),
        "source_system_counts": source_system_counts,
        "source_file_counts": source_file_counts,
        "signature": signature,
    }


def manifest_mismatch_ratio(left: dict[str, object], right: dict[str, object]) -> float:
    mismatches = 0
    keys = ["event_count", "source_system_counts", "source_file_counts", "signature"]
    for key in keys:
        if left.get(key) != right.get(key):
            mismatches += 1
    return mismatches / float(len(keys))
