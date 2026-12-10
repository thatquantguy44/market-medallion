"""SSV-AC16: exact daily reuse, frozen references and compatible generation recovery."""

import json
from datetime import timedelta

import pytest
from test_ssv_bronze import NOW
from test_ssv_gold_query import NQ, NY
from test_ssv_gold_query import load as load
from test_ssv_parser import manifest as manifest
from test_ssv_publication import OPTIONS, publish, read, recover

from market_data_pipeline.pipelines.finra_short_sale_volume import publication
from market_data_pipeline.pipelines.finra_short_sale_volume.io import catalog, snapshot

__all__ = ["manifest", "load"]


def description(root, generation):
    return json.loads((root / "parquet/snapshots" / generation / "manifest.json").read_text())


def objects(root, generation):
    result = {}
    for ref in description(root, generation)["partitions"]:
        base = root / "parquet/partitions" / ref["trade_date"] / ref["facility_key"]
        bundle = json.loads((base / "bundles" / (ref["bundle_id"] + ".json")).read_text())
        for name, item in bundle["files"].items():
            path = base / name / item["object_id"] / "data.parquet"
            result[(ref["trade_date"], ref["facility_key"], name)] = path
    return result


def frozen_rows(root, manifest):
    with catalog.connect(root, manifest, **OPTIONS) as db:
        return db.execute("SELECT COUNT(*) FROM snapshot_rows").fetchone()[0]


def historical(root, manifest, generation):
    return publication.read(root, manifest, **OPTIONS, generation_id=generation)


def test_ac16_same_values_reuse_silver_and_keep_new_capture_audit(tmp_path, manifest, load):
    load()
    first = publish(tmp_path, manifest, layout="daily_partitions")
    original = objects(tmp_path, first["generation_id"])
    silver = original[("2026-11-09", NY, "silver")]
    before = (silver.read_bytes(), silver.stat().st_mtime_ns)
    assert first["publication_layout"] == "daily_partitions"
    assert frozen_rows(tmp_path, manifest) == 0
    load()  # Actual new observation receipt, even with unchanged values.
    second = publish(tmp_path, manifest)
    updated = objects(tmp_path, second["generation_id"])
    assert updated[("2026-11-09", NY, "silver")] == silver
    assert (silver.read_bytes(), silver.stat().st_mtime_ns) == before
    assert updated[("2026-11-09", NY, "audit")] != original[("2026-11-09", NY, "audit")]
    current = read(tmp_path, manifest)
    assert len(current["tables"]["silver"]) == 1
    assert len(current["tables"]["captures"]) == len(current["tables"]["audit"]) == 2
    assert len(current["tables"]["membership"]) == 2
    assert first["generation_id"] != second["generation_id"]
    assert frozen_rows(tmp_path, manifest) == 0
    assert len(historical(tmp_path, manifest, first["generation_id"])["tables"]["captures"]) == 1


def test_ac16_correction_new_versions_and_prior_generation_readable(tmp_path, manifest, load):
    load()
    first = publish(tmp_path, manifest, layout="daily_partitions")
    old = historical(tmp_path, manifest, first["generation_id"])
    before = {
        p: (p.read_bytes(), p.stat().st_mtime_ns)
        for p in objects(tmp_path, first["generation_id"]).values()
    }
    load(values=[("SYN", "50.125000", "0.000125", "100.500000")])
    second = publish(tmp_path, manifest)
    assert (
        objects(tmp_path, second["generation_id"])[("2026-11-09", NY, "silver")]
        != objects(tmp_path, first["generation_id"])[("2026-11-09", NY, "silver")]
    )
    assert len(read(tmp_path, manifest)["tables"]["silver"]) == 2
    assert read(tmp_path, manifest)["tables"]["gold"][0]["short_volume"] == "50.125000"
    assert historical(tmp_path, manifest, first["generation_id"]) == old
    assert all((p.read_bytes(), p.stat().st_mtime_ns) == value for p, value in before.items())
    load(values=[("SYN", "40", "5", "100")])
    third = publish(tmp_path, manifest)
    assert len({first["generation_id"], second["generation_id"], third["generation_id"]}) == 3
    assert len(read(tmp_path, manifest)["tables"]["silver"]) == 3
    assert frozen_rows(tmp_path, manifest) == 0


def test_ac16_interleaved_dates_scopes_and_new_day_preserve_exact_table_order(
    tmp_path, manifest, load, monkeypatch
):
    import test_ssv_gold_query

    original = test_ssv_gold_query.receipt
    monkeypatch.setattr(
        test_ssv_gold_query,
        "receipt",
        lambda payload, **options: original(payload, limit=max(2, options["total"]), **options),
    )
    symbols = [(n, "40.125", "0.125", "100") for n in ["A.A", "AA", "A-A", "a", "Z"]]
    load("2026-11-09", facility=NY, values=symbols, clock=NOW)
    load("2026-11-06", facility=NQ, values=symbols, clock=NOW)
    load("2026-11-06", facility=NY, values=symbols, clock=NOW)
    load("2026-11-09", facility=NQ, values=symbols, clock=NOW)
    expected = snapshot.collect(
        tmp_path, manifest, **OPTIONS, trade_date="2026-11-09", scopes=[NY, NQ]
    )
    first = publication.publish(
        tmp_path,
        manifest,
        **OPTIONS,
        trade_date="2026-11-09",
        scopes=[NY, NQ],
        layout="daily_partitions",
    )
    selected = read(tmp_path, manifest)
    assert selected["tables"] == expected["tables"]
    assert (
        description(tmp_path, first["generation_id"])["source_state_sha256"]
        == expected["state_sha256"]
    )
    old = objects(tmp_path, first["generation_id"])
    load("2026-11-10", facility=NY, clock=NOW + timedelta(seconds=1))
    load("2026-11-10", facility=NQ, clock=NOW + timedelta(seconds=1))
    second = publication.publish(
        tmp_path, manifest, **OPTIONS, trade_date="2026-11-10", scopes=[NY, NQ]
    )
    current = objects(tmp_path, second["generation_id"])
    assert current[("2026-11-06", NY, "silver")] == old[("2026-11-06", NY, "silver")]
    assert current[("2026-11-09", NQ, "membership")] == old[("2026-11-09", NQ, "membership")]
    assert read(tmp_path, manifest)["research"]["prior_trade_date"] == "2026-11-09"


def test_ac16_legacy_daily_transition_and_idempotency(tmp_path, manifest, load):
    load()
    legacy = publish(tmp_path, manifest)
    rows = frozen_rows(tmp_path, manifest)
    old = read(tmp_path, manifest)
    daily = publish(tmp_path, manifest, layout="daily_partitions")
    assert daily["generation_id"] != legacy["generation_id"]
    assert read(tmp_path, manifest)["tables"] == old["tables"]
    assert historical(tmp_path, manifest, legacy["generation_id"]) == old
    assert publish(tmp_path, manifest)["generation_id"] == daily["generation_id"]
    assert frozen_rows(tmp_path, manifest) == rows
    with pytest.raises(ValueError):
        publish(
            tmp_path, manifest, layout="daily_partitions", generation_id=legacy["generation_id"]
        )
    assert read(tmp_path, manifest)["generation_id"] == daily["generation_id"]


@pytest.mark.parametrize(
    "phase",
    ["staged", "before_commit", "committed", "finalized", "pointer", "before_mark", "published"],
)
def test_ac16_recovery_finishes_frozen_daily_generation_after_newer_source(
    tmp_path, manifest, load, phase
):
    load()
    first = publish(tmp_path, manifest, layout="daily_partitions")
    load(values=[("SYN", "50", "0", "100")])

    def fail(point):
        if point == phase:
            raise OSError("invented interruption")

    with pytest.raises(OSError):
        publish(tmp_path, manifest, _fault=fail)
    visible = read(tmp_path, manifest)
    assert visible["tables"]["gold"][0]["short_volume"] == (
        "50" if phase in ["pointer", "before_mark", "published"] else "40"
    )
    load(values=[("SYN", "70", "0", "100")])
    recover(tmp_path, manifest)
    selected = read(tmp_path, manifest)
    assert selected["tables"]["gold"][0]["short_volume"] == (
        "40" if phase in ["staged", "before_commit"] else "50"
    )
    assert not selected["recovery_required"]
    assert (
        historical(tmp_path, manifest, first["generation_id"])["tables"]["gold"][0]["short_volume"]
        == "40"
    )
    assert frozen_rows(tmp_path, manifest) == 0


def test_ac16_health_retention_preserve_logical_budget_before_table_load(
    tmp_path, manifest, load, monkeypatch
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import operations
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import operations_snapshot

    load()
    first = publish(tmp_path, manifest)
    legacy_rows = sum(first["row_counts"].values())
    daily = publish(tmp_path, manifest, layout="daily_partitions")
    total = legacy_rows + sum(daily["row_counts"].values())
    with monkeypatch.context() as patch:
        patch.setattr(publication, "_verify", lambda *a, **k: pytest.fail("table loaded"))
        with pytest.raises(ValueError, match="frozen row budget"):
            operations_snapshot._publications(tmp_path, manifest, OPTIONS, total - 1, 128 * 1024**2)
    status, captures, versions = operations_snapshot._publications(
        tmp_path, manifest, OPTIONS, total, 128 * 1024**2
    )
    assert status["current_generation_id"] == daily["generation_id"]
    assert all(len(ids) == 2 for ids in captures.values())
    assert all(len(ids) == 2 for ids in versions.values())
    retained = operations.retention_dry_run(tmp_path, manifest, **OPTIONS)
    objects_held = [f for f in retained["files"] if f["path"].startswith("parquet/partitions/")]
    assert objects_held
    assert all("IMMUTABLE_PUBLICATION_PARTITION_HOLD" in f["reasons"] for f in objects_held)
    assert retained["deletion_enabled"] is False and retained["deletable_bytes"] == 0


def test_ac16_empty_removal_partial_attempt_and_raw_evidence(tmp_path, manifest, load):
    load(values=[("A", "1", "0", "10"), ("B", "2", "0", "10")])
    first = publish(tmp_path, manifest, layout="daily_partitions")
    raw = {p: p.read_bytes() for p in (tmp_path / "bronze/captures").rglob("*") if p.is_file()}
    load(values=[("A", "3", "0", "10")])
    load(values=[("A", "4", "0", "10")], total=2)  # Partial attempt leaves complete head intact.
    partial = publish(tmp_path, manifest)
    tables = read(tmp_path, manifest)["tables"]
    assert [r["symbol_raw"] for r in tables["gold"]] == ["A"]
    assert tables["gold"][0]["short_volume"] == "3"
    assert any(r["status"] == "PARTIAL" for r in tables["audit"])
    assert len(tables["captures"]) == 3
    load(values=[])
    empty = publish(tmp_path, manifest)
    current = read(tmp_path, manifest)
    assert current["tables"]["gold"] == current["tables"]["research"] == []
    assert len(current["tables"]["silver"]) == 5  # Includes observed removal versions.
    assert len(current["tables"]["captures"]) == 4
    assert current["research"]["status"] == "VALID_EMPTY"
    assert historical(tmp_path, manifest, first["generation_id"])["row_counts"]["gold"] == 2
    assert historical(tmp_path, manifest, partial["generation_id"])["row_counts"]["gold"] == 1
    assert all(p.read_bytes() == body for p, body in raw.items())
    assert empty["generation_id"] != partial["generation_id"]


def test_ac16_missing_committed_object_blocks_recovery_without_recollection(
    tmp_path, manifest, load, monkeypatch
):
    load()
    first = publish(tmp_path, manifest, layout="daily_partitions")
    pointer = (tmp_path / "parquet/current.json").read_bytes()
    next(iter(objects(tmp_path, first["generation_id"]).values())).unlink()
    monkeypatch.setattr(snapshot, "collect", lambda *a, **k: pytest.fail("recollected"))
    with pytest.raises(ValueError):
        recover(tmp_path, manifest)
    assert (tmp_path / "parquet/current.json").read_bytes() == pointer


def test_ac16_unknown_layout_and_frozen_rows_refuse(tmp_path, manifest, load):
    load()
    with pytest.raises(ValueError, match="layout"):
        publish(tmp_path, manifest, layout="unknown")
    assert not (tmp_path / "parquet").exists()
    first = publish(tmp_path, manifest, layout="daily_partitions")
    with catalog.connect(tmp_path, manifest, **OPTIONS, create=True) as db:
        db.execute(
            "INSERT INTO snapshot_rows VALUES (?,?,?,?)",
            (first["generation_id"], "silver", 0, "{}"),
        )
        db.commit()
    with pytest.raises(ValueError):
        read(tmp_path, manifest)
