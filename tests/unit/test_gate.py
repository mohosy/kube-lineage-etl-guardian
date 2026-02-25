from pathlib import Path

from quality.gate import evaluate_gate

RULES = Path(__file__).resolve().parents[2] / "src" / "quality" / "gate_rules.yaml"


def test_gate_passes_clean_metrics() -> None:
    checks, passed = evaluate_gate(
        run_id="r1",
        metrics={"missing_source_ratio": 0.0, "manifest_mismatch_ratio": 0.0},
        rules_path=RULES,
    )
    assert passed is True
    assert all(check.status == "PASS" for check in checks)


def test_gate_blocks_bad_metrics() -> None:
    checks, passed = evaluate_gate(
        run_id="r2",
        metrics={"missing_source_ratio": 0.3, "manifest_mismatch_ratio": 0.25},
        rules_path=RULES,
    )
    assert passed is False
    assert any(check.status == "FAIL" for check in checks)
