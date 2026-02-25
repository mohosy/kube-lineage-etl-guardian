import os

import pandas as pd
import psycopg
import pytest

from etl.publish import TABLE_NAME, upsert


@pytest.mark.integration
def test_postgres_upsert_idempotent() -> None:
    dsn = os.getenv("INTEG_POSTGRES_DSN")
    if not dsn:
        pytest.skip("INTEG_POSTGRES_DSN not set")

    frame = pd.DataFrame(
        [
            {
                "batch_id": "batch-x",
                "source_system": "motion",
                "event_count": 2,
                "avg_signal_mv": 210.0,
                "max_packet_loss_pct": 1.4,
                "critical_events": 1,
                "quality_status": "PASS",
                "loaded_at_utc": "2026-01-01T00:00:00Z",
            }
        ]
    )

    upsert(frame, dsn)
    upsert(frame, dsn)

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                f"SELECT COUNT(*) FROM {TABLE_NAME} WHERE batch_id=%s AND source_system=%s",
                ("batch-x", "motion"),
            )
            count = cursor.fetchone()[0]

    assert count == 1
