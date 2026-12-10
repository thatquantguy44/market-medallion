"""OTC-AC10 native source authority and C07 frozen fixture parity."""

import pytest
from test_otc_pipeline import PROFILES, payload, run
from test_otc_postgres import migrate
from test_otc_snapshots import artifact_bytes, expected, publish, read, recover, source_files
from test_postgres_primary import native_settings as native_settings

from market_data_pipeline.pipelines.finra_otc_transparency.io import warehouse
from market_data_pipeline.shared.postgres import connect

__all__ = ["native_settings"]


def source_state(settings):
    with connect(settings, read_only=True) as db:
        tables = [
            r[0]
            for r in db.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname=current_schema() "
                "ORDER BY tablename"
            )
        ]
        return {t: sorted(tuple(r) for r in db.execute(f"SELECT * FROM {t}")) for t in tables}


def test_ac10_native_six_profile_snapshot_preserves_every_source_table(tmp_path, native_settings):
    for p in PROFILES:
        run(tmp_path, p)
    gold = expected(tmp_path, PROFILES)
    migrate(tmp_path, native_settings)
    (tmp_path / "otc.sqlite3").rename(tmp_path / "otc.recovery")
    before, raw = source_state(native_settings), source_files(tmp_path)
    value = publish(tmp_path)
    assert value["gold"] == gold
    assert value == read(tmp_path) == recover(tmp_path) == publish(tmp_path)
    assert source_state(native_settings) == before
    assert source_files(tmp_path) == raw
    assert not (tmp_path / "otc.sqlite3").exists()


@pytest.mark.parametrize(
    "phase",
    ["staged", "before_commit", "committed", "finalized", "pointer", "before_mark", "published"],
)
def test_ac10_native_each_publication_failure_freezes_before_newer_ingestion(
    tmp_path, native_settings, phase
):
    p = PROFILES[0]
    run(tmp_path, p)
    migrate(tmp_path, native_settings)
    old = publish(tmp_path, [p])
    run(tmp_path, p, payload=payload(p).replace(b"12345678901234567890", b"50"))
    frozen = expected(tmp_path, [p])
    before = source_state(native_settings)

    def fail(point):
        if phase == point:
            raise OSError("invented")

    with pytest.raises(OSError):
        publish(tmp_path, [p], _fault=fail)
    assert source_state(native_settings) == before
    run(tmp_path, p, payload=payload(p).replace(b"12345678901234567890", b"70"))
    newer = source_state(native_settings)
    restored = recover(tmp_path)
    assert restored["gold"] == (old["gold"] if phase in {"staged", "before_commit"} else frozen)
    assert source_state(native_settings) == newer


def test_ac10_native_outage_cannot_fall_back_to_retained_sqlite(
    tmp_path, native_settings, monkeypatch
):
    run(tmp_path)
    migrate(tmp_path, native_settings)
    publish(tmp_path, [PROFILES[0]])
    before = artifact_bytes(tmp_path)

    def unavailable(*args, **kw):
        raise ValueError("primary unavailable")

    monkeypatch.setattr(warehouse, "_connection", unavailable)
    for operation in [read, recover, lambda root: publish(root, [PROFILES[0]])]:
        with pytest.raises(ValueError, match="unavailable"):
            operation(tmp_path)
    assert artifact_bytes(tmp_path) == before
