import pandas as pd

from etl.transform import build_source_summary


def test_transform_summary_schema() -> None:
    frame = pd.DataFrame(
        [
            {
                "event_id": "e1",
                "source_system": "motion",
                "signal_mv": 200.0,
                "packet_loss_pct": 0.6,
                "severity": "CRITICAL",
            },
            {
                "event_id": "e2",
                "source_system": "motion",
                "signal_mv": 220.0,
                "packet_loss_pct": 1.4,
                "severity": "INFO",
            },
        ]
    )

    summary = build_source_summary(frame, batch_id="b1", quality_status="PASS")
    assert len(summary) == 1
    assert int(summary["critical_events"].iloc[0]) == 1
