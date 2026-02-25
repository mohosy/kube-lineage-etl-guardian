from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import yaml

from etl.contracts import LineageGateCheck


class LineageGateFailure(RuntimeError):
    pass


@dataclass(frozen=True)
class Rule:
    id: str
    threshold: float
    hard_fail: bool


def _load_rules(path: Path) -> list[Rule]:
    with path.open("r", encoding="utf-8") as handle:
        payload = yaml.safe_load(handle) or {}

    checks = payload.get("checks", [])
    if not isinstance(checks, list):
        raise ValueError("gate rules must include checks list")

    parsed: list[Rule] = []
    for raw in checks:
        if not isinstance(raw, dict):
            raise ValueError("rule entry must be object")
        parsed.append(
            Rule(
                id=str(raw["id"]),
                threshold=float(str(raw["threshold"])),
                hard_fail=bool(raw.get("hard_fail", False)),
            )
        )
    return parsed


def evaluate_gate(
    run_id: str,
    metrics: dict[str, float],
    rules_path: Path,
) -> tuple[list[LineageGateCheck], bool]:
    rules = _load_rules(rules_path)
    timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    checks: list[LineageGateCheck] = []
    failures: list[str] = []

    for rule in rules:
        observed = metrics.get(rule.id)
        if observed is None:
            raise ValueError(f"Missing metric for rule: {rule.id}")
        passed = observed <= rule.threshold
        if rule.hard_fail and not passed:
            failures.append(rule.id)

        checks.append(
            LineageGateCheck(
                run_id=run_id,
                check_id=rule.id,
                status="PASS" if passed else "FAIL",
                observed_value=round(float(observed), 8),
                threshold=rule.threshold,
                checked_at_utc=timestamp,
            )
        )

    return checks, not failures
