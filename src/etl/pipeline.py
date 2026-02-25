from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from etl.contracts import TelemetryEnvelope
from etl.lineage import build_manifest, manifest_mismatch_ratio
from etl.publish import upsert
from etl.settings import Settings, load_settings
from etl.storage import build_store
from etl.transform import build_source_summary
from generator.stream import generate_telemetry
from quality.gate import LineageGateFailure, evaluate_gate


def today_utc() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _rules_path() -> Path:
    return Path(__file__).resolve().parents[1] / "quality" / "gate_rules.yaml"


def _staging_key(run_id: str, ds: str) -> str:
    return f"staging/date={ds}/run_id={run_id}/events.jsonl"


def _bronze_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/events.jsonl"


def _silver_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/canonical.parquet"


def _primary_manifest_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/manifest_primary.json"


def _replay_manifest_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/manifest_replay.json"


def _metrics_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/metrics.json"


def _gate_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/gate_checks.json"


def _gold_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/source_lineage_summary.parquet"


def _audit_key(run_id: str, ds: str) -> str:
    return f"date={ds}/run_id={run_id}/audit_bundle.json"


def stage_generate(
    run_id: str,
    count: int,
    seed: int,
    inject_lineage_gap: bool,
    settings: Settings,
    ds: str,
) -> dict[str, object]:
    store = build_store(settings)
    rows = generate_telemetry(
        run_id=run_id,
        count=count,
        seed=seed,
        inject_lineage_gap=inject_lineage_gap,
    )
    payload = [row.as_dict() for row in rows]
    store.put_jsonl(settings.bronze_bucket, _staging_key(run_id, ds), payload)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(payload),
        "staging_key": _staging_key(run_id, ds),
    }


def stage_ingest(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    staged = store.get_jsonl(settings.bronze_bucket, _staging_key(run_id, ds))
    canonical = [TelemetryEnvelope.from_dict(row).as_dict() for row in staged]
    store.put_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds), canonical)
    return {
        "run_id": run_id,
        "date": ds,
        "rows": len(canonical),
        "bronze_key": _bronze_key(run_id, ds),
    }


def _bronze_df(run_id: str, settings: Settings, ds: str) -> pd.DataFrame:
    store = build_store(settings)
    rows = store.get_jsonl(settings.bronze_bucket, _bronze_key(run_id, ds))
    frame = pd.DataFrame(rows)
    if frame.empty:
        raise RuntimeError("No bronze records available")
    return frame


def stage_transform_and_manifest(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    frame = _bronze_df(run_id, settings, ds)
    canonical = frame[frame["source_file_id"].astype(str).str.len() > 0].copy()

    store.put_parquet_df(settings.silver_bucket, _silver_key(run_id, ds), canonical)
    manifest = build_manifest(canonical)
    store.put_json(settings.audit_bucket, _primary_manifest_key(run_id, ds), manifest)

    missing_source_ratio = float((frame["source_file_id"].astype(str).str.len() == 0).sum()) / max(
        float(len(frame)), 1.0
    )
    store.put_json(
        settings.audit_bucket,
        _metrics_key(run_id, ds),
        {"missing_source_ratio": missing_source_ratio, "manifest_mismatch_ratio": 0.0},
    )

    return {
        "run_id": run_id,
        "date": ds,
        "canonical_rows": len(canonical),
        "missing_source_ratio": missing_source_ratio,
    }


def stage_replay_manifest(
    run_id: str,
    settings: Settings,
    ds: str,
    tamper_replay_manifest: bool,
) -> dict[str, object]:
    store = build_store(settings)
    canonical = store.get_parquet_df(settings.silver_bucket, _silver_key(run_id, ds))
    replay_manifest = build_manifest(canonical)

    if tamper_replay_manifest:
        replay_manifest["signature"] = "tampered-signature"

    store.put_json(settings.audit_bucket, _replay_manifest_key(run_id, ds), replay_manifest)

    primary_manifest = store.get_json(settings.audit_bucket, _primary_manifest_key(run_id, ds))
    mismatch_ratio = manifest_mismatch_ratio(primary_manifest, replay_manifest)

    metrics = store.get_json(settings.audit_bucket, _metrics_key(run_id, ds))
    metrics["manifest_mismatch_ratio"] = float(mismatch_ratio)
    store.put_json(settings.audit_bucket, _metrics_key(run_id, ds), metrics)

    return {
        "run_id": run_id,
        "date": ds,
        "manifest_mismatch_ratio": float(mismatch_ratio),
    }


def stage_gate(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    metrics = store.get_json(settings.audit_bucket, _metrics_key(run_id, ds))
    typed_metrics = {key: float(value) for key, value in metrics.items()}

    checks, passed = evaluate_gate(run_id=run_id, metrics=typed_metrics, rules_path=_rules_path())
    payload = [asdict(check) for check in checks]
    store.put_json(
        settings.audit_bucket, _gate_key(run_id, ds), {"checks": payload, "passed": passed}
    )

    if not passed:
        raise LineageGateFailure(f"Lineage gate blocked run_id={run_id}")

    return {"run_id": run_id, "date": ds, "checks": len(payload), "passed": passed}


def stage_publish(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    canonical = store.get_parquet_df(settings.silver_bucket, _silver_key(run_id, ds))
    gate = store.get_json(settings.audit_bucket, _gate_key(run_id, ds))
    quality_status = "PASS" if bool(gate.get("passed")) else "FAIL"

    summary = build_source_summary(canonical, batch_id=run_id, quality_status=quality_status)
    store.put_parquet_df(settings.gold_bucket, _gold_key(run_id, ds), summary)
    upserted = upsert(summary, settings.postgres_dsn)

    return {
        "run_id": run_id,
        "date": ds,
        "summary_rows": len(summary),
        "upserted_rows": upserted,
        "gold_key": _gold_key(run_id, ds),
    }


def stage_audit(run_id: str, settings: Settings, ds: str) -> dict[str, object]:
    store = build_store(settings)
    bundle: dict[str, object] = {
        "run_id": run_id,
        "date": ds,
        "generated_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "artifacts": {
            "bronze": _bronze_key(run_id, ds),
            "silver": _silver_key(run_id, ds),
            "manifest_primary": _primary_manifest_key(run_id, ds),
            "manifest_replay": _replay_manifest_key(run_id, ds),
            "metrics": _metrics_key(run_id, ds),
            "gate": _gate_key(run_id, ds),
            "gold": _gold_key(run_id, ds),
        },
    }
    store.put_json(settings.audit_bucket, _audit_key(run_id, ds), bundle)
    return bundle


def run_all(
    run_id: str,
    settings: Settings,
    ds: str,
    count: int,
    seed: int,
    inject_lineage_gap: bool,
    tamper_replay_manifest: bool,
) -> None:
    stage_generate(
        run_id=run_id,
        count=count,
        seed=seed,
        inject_lineage_gap=inject_lineage_gap,
        settings=settings,
        ds=ds,
    )
    stage_ingest(run_id=run_id, settings=settings, ds=ds)
    stage_transform_and_manifest(run_id=run_id, settings=settings, ds=ds)
    stage_replay_manifest(
        run_id=run_id,
        settings=settings,
        ds=ds,
        tamper_replay_manifest=tamper_replay_manifest,
    )
    stage_gate(run_id=run_id, settings=settings, ds=ds)
    stage_publish(run_id=run_id, settings=settings, ds=ds)
    stage_audit(run_id=run_id, settings=settings, ds=ds)


def main() -> int:
    parser = argparse.ArgumentParser(description="Lineage guardian ETL runner")
    parser.add_argument(
        "command",
        choices=[
            "run-all",
            "generate",
            "ingest",
            "transform",
            "replay",
            "gate",
            "publish",
            "audit",
        ],
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--date", default=today_utc())
    parser.add_argument("--count", type=int, default=400)
    parser.add_argument("--seed", type=int, default=41)
    parser.add_argument("--inject-lineage-gap", action="store_true")
    parser.add_argument("--tamper-replay-manifest", action="store_true")
    args = parser.parse_args()

    settings = load_settings()

    try:
        if args.command == "run-all":
            run_all(
                run_id=args.run_id,
                settings=settings,
                ds=args.date,
                count=args.count,
                seed=args.seed,
                inject_lineage_gap=args.inject_lineage_gap,
                tamper_replay_manifest=args.tamper_replay_manifest,
            )
            print(json.dumps({"status": "ok", "run_id": args.run_id}))
        elif args.command == "generate":
            print(
                json.dumps(
                    stage_generate(
                        run_id=args.run_id,
                        count=args.count,
                        seed=args.seed,
                        inject_lineage_gap=args.inject_lineage_gap,
                        settings=settings,
                        ds=args.date,
                    )
                )
            )
        elif args.command == "ingest":
            print(json.dumps(stage_ingest(args.run_id, settings, args.date)))
        elif args.command == "transform":
            print(json.dumps(stage_transform_and_manifest(args.run_id, settings, args.date)))
        elif args.command == "replay":
            print(
                json.dumps(
                    stage_replay_manifest(
                        run_id=args.run_id,
                        settings=settings,
                        ds=args.date,
                        tamper_replay_manifest=args.tamper_replay_manifest,
                    )
                )
            )
        elif args.command == "gate":
            print(json.dumps(stage_gate(args.run_id, settings, args.date)))
        elif args.command == "publish":
            print(json.dumps(stage_publish(args.run_id, settings, args.date)))
        elif args.command == "audit":
            print(json.dumps(stage_audit(args.run_id, settings, args.date)))
    except LineageGateFailure as exc:
        print(json.dumps({"status": "blocked", "run_id": args.run_id, "reason": str(exc)}))
        return 2

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
