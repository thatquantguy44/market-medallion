"""Finite historical capacity: strict opt-in budgets and preserved failed captures."""

from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from test_ssv_acquisition_config import config_file
from test_ssv_bronze import NOW, fixture_grant
from test_ssv_dagster import execute
from test_ssv_dagster import offline_job as offline_job
from test_ssv_parser import FIXTURES
from test_ssv_parser import manifest as manifest
from test_ssv_pipeline import audits, gold, ingest

from market_data_pipeline.pipelines.finra_short_sale_volume.acquisition_config import load_config
from market_data_pipeline.pipelines.finra_short_sale_volume.data.snapshot import limits
from market_data_pipeline.pipelines.finra_short_sale_volume.io import warehouse
from market_data_pipeline.pipelines.finra_short_sale_volume.io.operations_snapshot import (
    read_snapshot,
)

__all__ = ["manifest", "offline_job"]


def test_version_cap_retains_old_partition_and_failed_raw_without_new_head(
    tmp_path, manifest, monkeypatch
):
    assert warehouse.MAX_VERSIONS == 1_000_000
    monkeypatch.setattr(warehouse, "MAX_VERSIONS", 2)
    ingest(tmp_path, manifest)
    first = gold(tmp_path, manifest)
    # Same values at the ceiling require no additional versions.
    assert ingest(tmp_path, manifest, clock=NOW + timedelta(seconds=1))["new_versions"] == 0
    old = gold(tmp_path, manifest)
    assert [r["version_id"] for r in old["rows"]] == [r["version_id"] for r in first["rows"]]
    capture_id = str(uuid4())
    payload = (FIXTURES / "invented-valid.json").read_bytes().replace(b"2026-11-09", b"2026-11-10")
    with pytest.raises(RuntimeError, match="original capture retained"):
        ingest(
            tmp_path,
            manifest,
            payload=payload,
            day="2026-11-10",
            clock=NOW + timedelta(seconds=2),
            capture_id=capture_id,
        )
    # The previous successful membership changed capture ID but its facts/clocks did not.
    assert gold(tmp_path, manifest)["rows"] == old["rows"]
    assert audits(tmp_path, manifest)[0]["status"] == "FAILED"
    assert (tmp_path / "bronze/captures" / capture_id / "payload.bin").read_bytes() == payload
    with warehouse.connect(
        tmp_path, manifest, approved_use=fixture_grant(), operation="fixture"
    ) as db:
        assert db.execute("SELECT COUNT(*) FROM versions").fetchone()[0] == 2
        assert (
            db.execute("SELECT COUNT(*) FROM partitions WHERE trade_date='2026-11-10'").fetchone()[
                0
            ]
            == 0
        )


def test_explicit_history_limits_keep_defaults_and_accept_finite_ceiling(tmp_path, manifest):
    cfg = load_config(config_file(tmp_path))
    assert (cfg.publication_max_rows, cfg.publication_max_bytes) == (250_000, 128 * 1024**2)
    cfg = load_config(
        config_file(tmp_path, publication_max_rows=2_000_000, publication_max_bytes=1024**3)
    )
    assert cfg.publication_max_rows == 2_000_000
    limits(cfg.publication_max_rows, cfg.publication_max_bytes)
    with read_snapshot(
        tmp_path / "absent",
        manifest,
        approved_use=fixture_grant(),
        operation="fixture",
        max_rows=2_000_000,
        max_total_bytes=2 * 1024**3,
    ):
        pass
    assert not (tmp_path / "absent").exists()


@pytest.mark.parametrize(
    "key,value",
    [
        ("publication_max_rows", True),
        ("publication_max_rows", 0),
        ("publication_max_rows", 2_000_001),
        ("publication_max_rows", "2000000"),
        ("publication_max_bytes", True),
        ("publication_max_bytes", 0),
        ("publication_max_bytes", 1024**3 + 1),
        ("publication_rows", 300_000),
    ],
)
def test_config_bad_publication_budgets_refuse_before_io(tmp_path, key, value):
    with pytest.raises(ValueError):
        load_config(config_file(tmp_path, **{key: value}))
    assert not (tmp_path / "store").exists()


@pytest.mark.parametrize(
    "changes",
    [
        dict(max_rows=True),
        dict(max_rows=2_000_001),
        dict(max_total_bytes=True),
        dict(max_total_bytes=2 * 1024**3 + 1),
    ],
)
def test_operations_over_budget_refuses_before_io(tmp_path, manifest, changes):
    with pytest.raises(ValueError):
        with read_snapshot(
            tmp_path / "absent",
            manifest,
            approved_use=fixture_grant(),
            operation="fixture",
            **changes,
        ):
            pytest.fail("invalid budget accepted")
    assert not (tmp_path / "absent").exists()


def test_actual_offline_job_forwards_validated_publication_budget(offline_job, monkeypatch):
    from market_data_pipeline.pipelines.finra_short_sale_volume import dagster_defs as module

    cfg, _ = offline_job
    cfg = replace(cfg, publication_max_rows=2_000_000, publication_max_bytes=1024**3)
    monkeypatch.setattr(module, "load_config", lambda _: cfg)
    original = module.publication.publish
    calls = []

    def publish(*args, **kwargs):
        calls.append((kwargs["max_rows"], kwargs["max_bytes"]))
        return original(*args, **kwargs)

    monkeypatch.setattr(module.publication, "publish", publish)
    assert execute().success
    assert calls == [(2_000_000, 1024**3)]


def test_operations_larger_aggregate_budget_reads_existing_publication(tmp_path, manifest):
    from market_data_pipeline.pipelines.finra_short_sale_volume import publication

    ingest(tmp_path, manifest)
    result = publication.publish(
        tmp_path,
        manifest,
        approved_use=fixture_grant(),
        operation="fixture",
        trade_date="2026-11-09",
        scopes=["nyse_trf"],
    )
    with read_snapshot(
        tmp_path,
        manifest,
        approved_use=fixture_grant(),
        operation="fixture",
        max_rows=2_000_000,
        max_total_bytes=2 * 1024**3,
    ) as snapshot:
        assert snapshot["publication"]["current_generation_id"] == result["generation_id"]


def test_configured_budgets_reach_both_actual_export_selections(offline_job, monkeypatch, tmp_path):
    import pyarrow.parquet as pq
    from test_additional_exports import selected

    from market_data_pipeline.pipelines.finra_short_sale_volume import dagster_defs as module
    from market_data_pipeline.pipelines.finra_short_sale_volume import exports, research_export
    from market_data_pipeline.shared.exports import ExportSettings

    cfg, _ = offline_job
    destination = tmp_path / "copies"
    cfg = replace(
        cfg,
        publication_max_rows=2_000_000,
        publication_max_bytes=1024**3,
        exports=ExportSettings(
            enabled=True, directories=(destination,), max_rows=10, max_bytes=1_000_000
        ),
    )
    monkeypatch.setattr(module, "load_config", lambda _: cfg)
    original_read, original_table = module.publication.read, exports.table
    reads, conversions = [], []

    def read(*args, **kwargs):
        reads.append((kwargs["max_rows"], kwargs["max_bytes"]))
        return original_read(*args, **kwargs)

    def table(*args, **kwargs):
        conversions.append((kwargs["max_rows"], kwargs["max_bytes"]))
        return original_table(*args, **kwargs)

    monkeypatch.setattr(module.publication, "read", read)
    monkeypatch.setattr(exports, "table", table)
    artifact = tmp_path / "research.json"
    assert execute(export_destination=str(artifact), output_use="invented_fixture").success
    assert reads == [(2_000_000, 1024**3)] * 2
    assert conversions == [(2_000_000, 1024**3)] * 2
    directory, metadata = selected(destination, "finra-short-sale-volume")
    assert pq.read_table(directory / "silver.parquet").num_rows == 2
    assert pq.read_table(directory / "research.parquet").num_rows == 2
    value = research_export.read(
        artifact,
        expected_scopes=["nyse_trf"],
        output_use="invented_fixture",
        max_rows=2_000_000,
        max_bytes=1024**3,
    )
    assert (
        metadata["source"]["publication"]["generation_id"] == value["publication"]["generation_id"]
    )
