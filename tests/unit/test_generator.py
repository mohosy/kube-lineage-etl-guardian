from generator.stream import generate_telemetry


def test_generator_determinism_with_seed() -> None:
    left = generate_telemetry("r1", count=80, seed=77)
    right = generate_telemetry("r1", count=80, seed=77)

    for left_row, right_row in zip(left, right):
        assert left_row.source_system == right_row.source_system
        assert left_row.source_file_id == right_row.source_file_id
        assert left_row.signal_mv == right_row.signal_mv
        assert left_row.packet_loss_pct == right_row.packet_loss_pct
        assert left_row.severity == right_row.severity


def test_generator_inject_lineage_gap() -> None:
    rows = generate_telemetry("r2", count=60, seed=77, inject_lineage_gap=True)
    assert any(row.source_file_id == "" for row in rows)
