from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from etl.contracts import SEVERITY, TelemetryEnvelope

SYSTEMS = ["vision", "motion", "safety", "network"]


def generate_telemetry(
    run_id: str,
    count: int,
    seed: int,
    inject_lineage_gap: bool = False,
) -> list[TelemetryEnvelope]:
    rng = random.Random(seed)
    severity_levels = sorted(SEVERITY)
    start = datetime.now(timezone.utc)

    records: list[TelemetryEnvelope] = []
    for idx in range(count):
        source_system = SYSTEMS[rng.randint(0, len(SYSTEMS) - 1)]
        source_file_id = f"{source_system}-file-{idx // 25:03d}"
        if inject_lineage_gap and idx % 11 == 0:
            source_file_id = ""

        records.append(
            TelemetryEnvelope(
                event_id=str(uuid4()),
                event_ts_utc=(start + timedelta(seconds=idx)).isoformat().replace("+00:00", "Z"),
                source_system=source_system,
                source_file_id=source_file_id,
                batch_seq=idx,
                session_id=f"session-{run_id}-{idx // 20:03d}",
                robot_id=f"dv5-{rng.randint(1, 10):03d}",
                signal_mv=round(rng.uniform(160.0, 460.0), 4),
                packet_loss_pct=round(rng.uniform(0.0, 4.8), 4),
                severity=severity_levels[rng.randint(0, len(severity_levels) - 1)],
            )
        )

    return records
