"""EXP-AC04 automatic exports at source-owned offline success boundaries."""

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
import yaml
from test_additional_exports import selected
from test_ssv_gold_query import load as load
from test_ssv_parser import manifest as manifest

from market_data_pipeline.shared.exports import parse_exports

__all__ = ["load", "manifest"]


@pytest.fixture
def export_base(tmp_path_factory):
    return tmp_path_factory.mktemp("additional-export-destinations")


def settings(base, **options):
    return parse_exports({"enabled": True, "directories": ["one", "two"], **options}, base_dir=base)


def add_settings(path, base):
    value = yaml.safe_load(path.read_text())
    value["exports"] = {"enabled": True, "directories": [str(base / "one"), str(base / "two")]}
    path.write_text(yaml.safe_dump(value))


def report(result):
    assert result["additional_exports"]["status"] == "SUCCESS", result
    assert len(result["additional_exports"]["destinations"]) == 2


def test_aaii_success_exports_its_returned_snapshot(tmp_path, export_base):
    from market_data_pipeline.pipelines.aaii.pipeline import run

    result = run(
        Path("tests/fixtures/aaii/sentiment.csv"),
        Path("manifests/aaii-investor-sentiment.yml"),
        tmp_path / "source",
        exports=settings(export_base),
    )
    report(result)
    directory, meta = selected(export_base / "one", "aaii-investor-sentiment")
    assert [f["path"] for f in meta["files"]] == ["audit.parquet", "gold.parquet", "silver.parquet"]
    assert pq.read_table(directory / "gold.parquet").num_rows == result["row_count"]
    assert meta["source"]["run_id"] == result["run_id"]


def test_sec_success_and_failed_run_preserve_export_pointer(tmp_path, export_base):
    from test_sec_ftd_pipeline import configured, invoke

    path, source = configured(tmp_path)
    add_settings(path, export_base)
    value = invoke(path)
    report(value)
    _, meta = selected(export_base / "one", "sec-fails-to-deliver")
    assert meta["source"]["snapshot_id"] == value["snapshot_id"]
    assert meta["source"]["source_coverage"] == "NOT_CERTIFIED"
    pointer = export_base / "one/sec-fails-to-deliver/current.json"
    before = pointer.read_bytes()
    source.write_bytes(b"broken fixture")
    rejected = invoke(path)
    assert rejected["status"] != "SUCCEEDED" and "additional_exports" not in rejected
    assert pointer.read_bytes() == before


def test_thresholds_export_one_capture_cutoff_and_native_types(tmp_path, export_base):
    from test_reg_sho_pipeline import _config

    from market_data_pipeline.pipelines.reg_sho_thresholds.pipeline import run

    path, _ = _config(tmp_path)
    add_settings(path, export_base)
    result = run(path, "fixture", clock=lambda: datetime(2026, 11, 4, 1, tzinfo=UTC))
    report(result)
    directory, meta = selected(export_base / "one", "reg-sho-thresholds")
    assert {f["path"] for f in meta["files"]} == {
        "membership.parquet",
        "coverage.parquet",
        "episodes.parquet",
    }
    assert meta["source"]["capture_sequence"] == result["capture_sequence"]
    assert meta["source"]["sources"][0]["source_page"].startswith("https://www.nasdaqtrader.com/")
    assert pq.read_table(directory / "membership.parquet").num_rows == result["row_count"]


def test_naaim_requires_reference_and_retains_delay(tmp_path, export_base):
    from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import ingest

    raw = Path("tests/fixtures/naaim/delayed_table.html").read_bytes()
    root = tmp_path / "source"
    with pytest.raises(ValueError, match="research_use_reference"):
        ingest(
            raw,
            root,
            permission_reference="invented-fixture",
            captured_at="2026-11-01T12:00:00Z",
            exports=settings(export_base),
        )
    assert not root.exists()
    result = ingest(
        raw,
        root,
        permission_reference="invented-fixture",
        captured_at="2026-11-01T12:00:00Z",
        exports=settings(export_base, research_use_reference="invented-fixture-research"),
    )
    report(result)
    _, meta = selected(export_base / "one", "naaim-exposure-index-public-delayed")
    assert meta["source"]["provider_delay_months"] == 3


def test_otc_preserves_exact_records_and_never_exports_unverified(tmp_path, export_base):
    from test_otc_pipeline import run

    result = run(tmp_path / "source", exports=settings(export_base))
    report(result)
    directory, meta = selected(export_base / "one", "finra-otc-transparency")
    assert meta["source"]["triggering_capture_id"] == result["capture_id"]
    rows = [
        json.loads(r["record_json"])
        for r in pq.read_table(directory / "participants.parquet").to_pylist()
    ]
    assert any(r["weekly_shares"] == "12345678901234567890" for r in rows)
    assert all(isinstance(r["weekly_shares"], str) for r in rows)
    value = run(tmp_path / "source", expected_rows=None, exports=settings(export_base))
    assert value["status"] == "UNVERIFIED" and "additional_exports" not in value


def test_ssv_export_preserves_fixture_admission_and_schema(tmp_path, export_base, load, manifest):
    from test_ssv_publication import publish

    load()
    result = publish(tmp_path, manifest, exports=settings(export_base))
    report(result)
    directory, meta = selected(export_base / "one", "finra-short-sale-volume")
    assert meta["source"]["publication"]["generation_id"] == result["generation_id"]
    assert meta["source"]["rights"]["data_kind"] == "INVENTED_FIXTURE"
    assert pq.read_table(directory / "research.parquet").num_rows > 0


def test_presidential_baseline_table_mapping(tmp_path, export_base):
    from test_presidential_publication import NOW, setup_fixture

    from market_data_pipeline.pipelines.presidential_research.publication import publish_baseline

    root, capture, review = setup_fixture(tmp_path)
    result = publish_baseline(
        root,
        capture["capture_id"],
        review["review_id"],
        profile_id="fixture-v1",
        created_at=NOW,
        exports=settings(export_base),
    )
    report(result)
    directory, meta = selected(export_base / "one", "presidential-research")
    assert meta["source"]["catalog"]["snapshotId"] == result["snapshotId"]
    for original, name in meta["source"]["table_bindings"].items():
        assert name == original.replace("-", "_") and (directory / (name + ".parquet")).is_file()


def test_presidential_full_bundle_retains_five_datasets_and_artifact_inventory(
    tmp_path, export_base, monkeypatch
):
    from test_presidential_bundle_assembly import NOW, fixture

    from market_data_pipeline.pipelines.presidential_research.publication import publish_full_bundle

    root, ids, review = fixture(tmp_path, monkeypatch)
    value = publish_full_bundle(
        root,
        ids,
        review["review_id"],
        profile_id="fixture-complete",
        created_at=NOW,
        exports=settings(export_base),
    )
    report(value)
    directory, meta = selected(export_base / "one", "presidential-research")
    assert len(meta["source"]["table_bindings"]) == 5 and len(meta["files"]) == 6
    assert pq.read_table(directory / "artifacts.parquet").num_rows == 7


def fomc_runner(tmp_path, export_settings, monkeypatch, source_failure=False):
    from market_data_pipeline.pipelines.fomc_meeting_minutes import operations

    before = {"inventory": None, "text": None, "chunk": None}
    after = {"inventory": "i1", "text": "t1", "chunk": "c1"}
    audits = []
    cfg = SimpleNamespace(root=tmp_path / "source", manifest="invented", exports=export_settings)
    store = SimpleNamespace(
        config=SimpleNamespace(schema="fomc_meeting_minutes_test_exports"),
        connection=SimpleNamespace(execute=lambda *a: SimpleNamespace(fetchone=lambda: [True])),
    )

    class Audit:
        def __init__(self, store):
            pass

        def pointers(self):
            return before

        def begin(self, value, **kw):
            return "run-fixture"

        def append(self, identity, value, **kw):
            audits.append(dict(value))

    class Batch:
        def __init__(self, cfg, *args, **kwargs):
            self.cfg = cfg
            self.run = None
            self.unknown_capture_bytes = False
            self.received = 0
            self.startup_attempt_id = "fixture"
            self.selected_documents = 1
            self.outcomes = {}
            self.source_outcomes = {}
            self.excluded = []

            def text_read(*args, **kwargs):
                if source_failure:
                    raise ValueError("SECRET source fault")
                return {
                    "catalog_id": "t1",
                    "representations": [{"source_url": "https://example.invalid/invented"}],
                    "gaps": [],
                }

            self.text_catalog = SimpleNamespace(read=text_read)
            self.chunk_catalog = SimpleNamespace(
                read=lambda *a, **kw: {
                    "catalog_id": "c1",
                    "text_catalog_id": "t1",
                    "selections": [{"set_id": "s1"}],
                }
            )
            self.chunks = SimpleNamespace(
                read_set=lambda *a, **kw: {
                    "chunks": [{"text": "invented fixture", "eligible": True}]
                }
            )

        def load_cache(self):
            pass

        def start(self):
            pass

        def inventories(self):
            return []

        def publish(self, previous, finalize):
            finalize(after)

    monkeypatch.setattr(operations, "validate_run", lambda *a, **kw: (1990,))
    monkeypatch.setattr(operations, "load_manifest", lambda *a: SimpleNamespace(to_dict=lambda: {}))
    monkeypatch.setattr(operations, "OperationStore", Audit)
    monkeypatch.setattr(operations, "Batch", Batch)

    def run():
        return operations.run_operation(
            cfg,
            SimpleNamespace(to_dict=lambda: {}),
            inventory_store=store,
            start_year=1990,
            end_year=1990,
            live=True,
        )

    return run, audits, after


@pytest.mark.parametrize("source_failure", [False, True])
def test_fomc_export_failure_does_not_rewrite_completed_audit(
    tmp_path, export_base, monkeypatch, source_failure
):
    run, audits, after = fomc_runner(tmp_path, settings(export_base), monkeypatch, source_failure)
    result = run()
    assert result["status"] == "completed" and result["pointers_after"] == after
    assert [a["status"] for a in audits] == ["completed"]
    assert result["additional_exports"]["status"] == ("FAILED" if source_failure else "SUCCESS")
    assert "SECRET" not in json.dumps(result)


def test_aaii_cli_config_is_opt_in_and_copy_failure_is_nonzero(tmp_path, export_base, capsys):
    from market_data_pipeline.pipelines.aaii.cli import main

    path = tmp_path / "runtime.yml"
    path.write_text(
        yaml.safe_dump(
            {
                "warehouse": "sqlite",
                "root": str(tmp_path / "source"),
                "exports": {
                    "enabled": True,
                    "directories": [str(export_base / "one"), str(export_base / "two")],
                    "file_type": "jsonl",
                },
            }
        )
    )
    (export_base / "one").write_text("blocked directory")
    code = main(["run", "--input", "tests/fixtures/aaii/sentiment.csv", "--config", str(path)])
    value = json.loads(capsys.readouterr().out)
    assert code == 2 and value["status"] == "succeeded"
    assert value["additional_exports"]["status"] == "PARTIAL"
    assert Path(value["snapshot"]).is_dir()
    _, meta = selected(export_base / "two", "aaii-investor-sentiment")
    assert meta["file_type"] == "jsonl"


def test_otc_cli_reads_its_own_export_config(tmp_path, export_base, capsys):
    from test_otc_cli import FIXTURE, MANIFEST

    from market_data_pipeline.pipelines.finra_otc_transparency.cli import main

    path = tmp_path / "exports.yml"
    path.write_text(
        yaml.safe_dump(
            {
                "pipeline": "finra-otc-transparency",
                "exports": {
                    "enabled": True,
                    "directories": [str(export_base / "one")],
                    "file_type": "csv",
                },
            }
        )
    )
    code = main(
        [
            "run",
            "--root",
            str(tmp_path / "source"),
            "--invented-fixture",
            "--manifest",
            str(MANIFEST),
            "--input",
            str(FIXTURE),
            "--week",
            "2026-10-19",
            "--product",
            "ATS_WEEKLY_DETAIL",
            "--tier",
            "T1",
            "--expected-rows",
            "3",
            "--exports-config",
            str(path),
        ]
    )
    value = json.loads(capsys.readouterr().out)
    assert code == 0 and value["status"] == "PUBLISHED"
    _, meta = selected(export_base / "one", "finra-otc-transparency")
    assert meta["file_type"] == "csv"


def test_ssv_changed_publication_identity_writes_no_destinations(
    tmp_path, export_base, load, manifest, monkeypatch
):
    from test_ssv_bronze import fixture_grant
    from test_ssv_publication import publish

    from market_data_pipeline.pipelines.finra_short_sale_volume import exports, publication

    load()
    value = publish(tmp_path, manifest)
    read = publication.read

    def changed(*args, **kw):
        return {**read(*args, **kw), "generation_id": "changed-generation"}

    monkeypatch.setattr(publication, "read", changed)
    result = exports.after_run(
        value,
        settings(export_base),
        root=tmp_path,
        manifest=manifest,
        approved_use=fixture_grant(),
        operation="fixture",
    )
    assert result["state"] == "PUBLISHED" and result["additional_exports"]["status"] == "FAILED"
    assert list(export_base.iterdir()) == []
