from __future__ import annotations

from collections.abc import Iterable

import pandas as pd
import psycopg

TABLE_NAME = "source_lineage_summary"


def ensure_table(conn: psycopg.Connection[tuple]) -> None:
    with conn.cursor() as cursor:
        cursor.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                batch_id TEXT NOT NULL,
                source_system TEXT NOT NULL,
                event_count INTEGER NOT NULL,
                avg_signal_mv DOUBLE PRECISION NOT NULL,
                max_packet_loss_pct DOUBLE PRECISION NOT NULL,
                critical_events INTEGER NOT NULL,
                quality_status TEXT NOT NULL,
                loaded_at_utc TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (batch_id, source_system)
            )
            """
        )


def upsert(frame: pd.DataFrame, dsn: str) -> int:
    if frame.empty or not dsn:
        return 0

    rows: Iterable[tuple] = frame[
        [
            "batch_id",
            "source_system",
            "event_count",
            "avg_signal_mv",
            "max_packet_loss_pct",
            "critical_events",
            "quality_status",
            "loaded_at_utc",
        ]
    ].itertuples(index=False, name=None)

    with psycopg.connect(dsn) as conn:
        ensure_table(conn)
        with conn.cursor() as cursor:
            cursor.executemany(
                f"""
                INSERT INTO {TABLE_NAME} (
                    batch_id,
                    source_system,
                    event_count,
                    avg_signal_mv,
                    max_packet_loss_pct,
                    critical_events,
                    quality_status,
                    loaded_at_utc
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (batch_id, source_system)
                DO UPDATE SET
                    event_count = EXCLUDED.event_count,
                    avg_signal_mv = EXCLUDED.avg_signal_mv,
                    max_packet_loss_pct = EXCLUDED.max_packet_loss_pct,
                    critical_events = EXCLUDED.critical_events,
                    quality_status = EXCLUDED.quality_status,
                    loaded_at_utc = EXCLUDED.loaded_at_utc
                """,
                list(rows),
            )
        conn.commit()

    return len(frame)
