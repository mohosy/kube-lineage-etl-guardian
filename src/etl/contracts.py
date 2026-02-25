from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

SEVERITY = {"INFO", "WARN", "CRITICAL"}


@dataclass(frozen=True)
class TelemetryEnvelope:
    event_id: str
    event_ts_utc: str
    source_system: str
    source_file_id: str
    batch_seq: int
    session_id: str
    robot_id: str
    signal_mv: float
    packet_loss_pct: float
    severity: str

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> TelemetryEnvelope:
        required = {
            "event_id",
            "event_ts_utc",
            "source_system",
            "source_file_id",
            "batch_seq",
            "session_id",
            "robot_id",
            "signal_mv",
            "packet_loss_pct",
            "severity",
        }
        missing = required - payload.keys()
        if missing:
            raise ValueError(f"Missing fields: {sorted(missing)}")

        UUID(str(payload["event_id"]))
        datetime.fromisoformat(str(payload["event_ts_utc"]).replace("Z", "+00:00"))

        severity = str(payload["severity"])
        if severity not in SEVERITY:
            raise ValueError(f"Unsupported severity: {severity}")

        batch_seq = int(payload["batch_seq"])
        if batch_seq < 0:
            raise ValueError("batch_seq must be >= 0")

        return cls(
            event_id=str(payload["event_id"]),
            event_ts_utc=str(payload["event_ts_utc"]),
            source_system=str(payload["source_system"]),
            source_file_id=str(payload["source_file_id"]),
            batch_seq=batch_seq,
            session_id=str(payload["session_id"]),
            robot_id=str(payload["robot_id"]),
            signal_mv=float(payload["signal_mv"]),
            packet_loss_pct=float(payload["packet_loss_pct"]),
            severity=severity,
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_ts_utc": self.event_ts_utc,
            "source_system": self.source_system,
            "source_file_id": self.source_file_id,
            "batch_seq": self.batch_seq,
            "session_id": self.session_id,
            "robot_id": self.robot_id,
            "signal_mv": self.signal_mv,
            "packet_loss_pct": self.packet_loss_pct,
            "severity": self.severity,
        }


@dataclass(frozen=True)
class LineageGateCheck:
    run_id: str
    check_id: str
    status: str
    observed_value: float
    threshold: float
    checked_at_utc: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "check_id": self.check_id,
            "status": self.status,
            "observed_value": self.observed_value,
            "threshold": self.threshold,
            "checked_at_utc": self.checked_at_utc,
        }
