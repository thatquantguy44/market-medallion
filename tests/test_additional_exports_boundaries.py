"""Every automatic native boundary keeps its committed state on export failure."""

import hashlib
import importlib
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from test_pipeline_additional_exports import export_base as export_base
from test_pipeline_additional_exports import fomc_runner, settings
from test_ssv_gold_query import load as load
from test_ssv_parser import manifest as manifest

from market_data_pipeline.shared import exports as delivery

__all__ = ["export_base", "load", "manifest"]
PACKAGES = (
    "aaii",
    "sec_fails_to_deliver",
    "reg_sho_thresholds",
    "naaim_exposure_public_delayed",
    "finra_otc_transparency",
    "finra_short_sale_volume",
    "presidential_research",
    "fomc_meeting_minutes",
)


def fingerprint(root):
    return {
        str(p.relative_to(root)): (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns)
        for p in root.rglob("*")
        if p.is_file()
    }


def configured(path, options):
    raw = yaml.safe_load(path.read_text())
    raw["exports"] = dict(
        enabled=options.enabled,
        directories=[str(p) for p in options.directories],
        file_type=options.file_type,
        research_use_reference=options.research_use_reference,
    )
    path.write_text(yaml.safe_dump(raw))


def runner(package, root, options, monkeypatch, load, manifest):
    if package == "aaii":
        from market_data_pipeline.pipelines.aaii.pipeline import run

        return lambda: run(
            Path("tests/fixtures/aaii/sentiment.csv"),
            Path("manifests/aaii-investor-sentiment.yml"),
            root,
            exports=options,
        )
    if package == "sec_fails_to_deliver":
        from test_sec_ftd_pipeline import configured as config
        from test_sec_ftd_pipeline import invoke

        path, _ = config(root.parent)
        configured(path, options)
        return lambda: invoke(path)
    if package == "reg_sho_thresholds":
        from test_reg_sho_pipeline import _config

        from market_data_pipeline.pipelines.reg_sho_thresholds.pipeline import run

        path, _ = _config(root.parent)
        configured(path, options)
        return lambda: run(path, "fixture", clock=lambda: datetime(2026, 11, 4, 1, tzinfo=UTC))
    if package == "naaim_exposure_public_delayed":
        from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import ingest

        return lambda: ingest(
            Path("tests/fixtures/naaim/delayed_table.html").read_bytes(),
            root,
            permission_reference="invented-fixture",
            captured_at="2026-11-01T12:00:00Z",
            exports=options,
        )
    if package == "finra_otc_transparency":
        from test_otc_pipeline import run

        return lambda: run(root, exports=options)
    if package == "finra_short_sale_volume":
        from test_ssv_publication import publish

        load()
        return lambda: publish(root, manifest, exports=options)
    if package == "presidential_research":
        from test_presidential_publication import NOW, setup_fixture

        from market_data_pipeline.pipelines.presidential_research.publication import (
            publish_baseline,
        )

        source, capture, review = setup_fixture(root.parent)
        assert source == root
        return lambda: publish_baseline(
            source,
            capture["capture_id"],
            review["review_id"],
            profile_id="fixture-v1",
            created_at=NOW,
            exports=options,
        )
    run, _, _ = fomc_runner(root.parent, options, monkeypatch)
    return run


@pytest.mark.parametrize("package", PACKAGES)
@pytest.mark.parametrize("mode", ["disabled", "source_failure", "destination_failure"])
def test_each_native_success_boundary_preserves_evidence(
    tmp_path, export_base, monkeypatch, package, mode, load, manifest
):
    module = importlib.import_module("market_data_pipeline.pipelines." + package + ".exports")
    options = settings(
        export_base, enabled=mode != "disabled", research_use_reference="invented-fixture-research"
    )
    root = tmp_path if package == "finra_short_sale_volume" else tmp_path / "root"
    if package == "fomc_meeting_minutes":
        root = tmp_path / "source"
    # The fixture's reviewed presidential workspace has its own native folder.
    if package == "presidential_research":
        root = tmp_path / "store"
    calls = []
    original = module.after_run

    def audited(result, *args, **kwargs):
        before = fingerprint(root)
        value = original(result, *args, **kwargs)
        assert fingerprint(root) == before
        assert {k: v for k, v in value.items() if k != "additional_exports"} == result
        calls.append(value)
        return value

    monkeypatch.setattr(module, "after_run", audited)
    if mode in ("disabled", "source_failure"):

        def forbidden(*args, **kwargs):
            raise AssertionError("SECRET source read forbidden")

        monkeypatch.setattr(module, "tables", forbidden)
    else:

        def fail(*args, **kwargs):
            raise OSError("SECRET directory write failure")

        monkeypatch.setattr(delivery, "_publish", fail)
    run = runner(package, root, options, monkeypatch, load, manifest)
    value = run()
    assert len(calls) == 1
    if mode == "disabled":
        assert "additional_exports" not in value
    else:
        assert value["additional_exports"]["status"] == "FAILED"
        assert all(
            d["error_code"]
            == ("SOURCE_READ_FAILED" if mode == "source_failure" else "DESTINATION_WRITE_FAILED")
            for d in value["additional_exports"]["destinations"]
        )
    assert not list(export_base.iterdir())
    assert "SECRET" not in str(value)
