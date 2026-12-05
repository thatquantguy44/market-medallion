"""Enabled copy failures are surfaced without provider retries in Dagster."""

from types import SimpleNamespace

import dagster as dg
import pytest


@pytest.mark.parametrize(
    "package,asset_name,class_name",
    [
        ("sec_fails_to_deliver", "sec_fails_to_deliver", "SecFtdConfig"),
        ("reg_sho_thresholds", "reg_sho_threshold_list", "ThresholdConfig"),
    ],
)
def test_config_driven_assets_report_additional_export_phase(
    monkeypatch, package, asset_name, class_name
):
    from importlib import import_module

    module = import_module("market_data_pipeline.pipelines." + package + ".dagster_defs")
    result = {"status": "SUCCEEDED", "additional_exports": {"status": "FAILED"}}
    monkeypatch.setattr(module, "acquire_and_run", lambda *a: result)
    config = getattr(module, class_name)(config_path="unused.yml", partition="fixture")
    with pytest.raises(dg.Failure) as error:
        getattr(module, asset_name).op.compute_fn.decorated_fn(SimpleNamespace(), config)
    assert error.value.allow_retries is False
    assert error.value.metadata["phase"].value == "additional_exports"
    assert result["status"] == "SUCCEEDED"


def test_presidential_op_surfaces_copy_failure_after_native_commit(monkeypatch):
    from market_data_pipeline.pipelines.presidential_research import dagster_defs as module

    result = {"snapshotId": "fixture", "additional_exports": {"status": "PARTIAL"}}
    monkeypatch.setattr(module, "publish_full_bundle", lambda *a, **kw: result)
    config = module.PresidentialRebuildConfig(
        workspace="unused",
        ff_capture_id="a",
        shiller_capture_id="b",
        fedfunds_capture_id="c",
        review_id="r",
        profile_id="fixture",
    )
    with pytest.raises(dg.Failure) as error:
        module.presidential_offline_rebuild.compute_fn.decorated_fn(config)
    assert error.value.allow_retries is False
    assert error.value.metadata["phase"].value == "additional_exports"


def test_aaii_asset_forwards_runtime_exports_and_stops_retries(monkeypatch, tmp_path):
    from market_data_pipeline.pipelines.aaii import dagster_defs as module
    from market_data_pipeline.shared.exports import ExportSettings

    marker = ExportSettings()
    result = {"status": "succeeded", "additional_exports": {"status": "FAILED"}}
    monkeypatch.setattr(module, "load_config", lambda *a: SimpleNamespace(exports=marker))
    monkeypatch.setattr(module, "resolve_runtime", lambda **kw: (tmp_path, "sqlite", None))

    def run(*a, **kw):
        assert kw["exports"] is marker
        return result

    monkeypatch.setattr(module, "run", run)
    with pytest.raises(dg.Failure) as error:
        module.aaii_sentiment.op.compute_fn.decorated_fn(
            SimpleNamespace(), module.AaiiConfig(config_path="fixture.yml")
        )
    assert error.value.allow_retries is False
    assert error.value.metadata["phase"].value == "additional_exports"
    assert result["status"] == "succeeded"


def test_naaim_asset_forwards_export_file_without_retry_or_retention(monkeypatch, tmp_path):
    from market_data_pipeline.pipelines.naaim_exposure_public_delayed import dagster_defs as module
    from market_data_pipeline.shared.exports import ExportSettings

    marker = ExportSettings()
    monkeypatch.setattr(module, "load_exports", lambda *a, **kw: marker)

    def run(*a, **kw):
        assert kw["exports"] is marker
        return {"additional_exports": {"status": "FAILED"}}

    monkeypatch.setattr(module, "run_live", run)
    monkeypatch.setattr(
        module, "retain_captures", lambda *a, **kw: pytest.fail("retention after copy failure")
    )
    with pytest.raises(dg.Failure) as error:
        module.naaim_delayed_capture.op.compute_fn.decorated_fn(
            SimpleNamespace(),
            module.NaaimDelayedConfig(
                root=str(tmp_path),
                permission_reference="invented",
                exports_config_path="fixture.yml",
            ),
        )
    assert error.value.allow_retries is False
    assert error.value.metadata["phase"].value == "additional_exports"


def test_ssv_job_forwards_acquisition_settings_to_publication(monkeypatch, tmp_path):
    from market_data_pipeline.pipelines.finra_short_sale_volume import dagster_defs as module
    from market_data_pipeline.shared.exports import ExportSettings

    marker = ExportSettings()
    settings = SimpleNamespace(
        root=tmp_path,
        manifest=None,
        approved_use={},
        operation="fixture",
        exports=marker,
        publication_max_rows=250000,
        publication_max_bytes=134217728,
    )
    monkeypatch.setattr(module, "_enabled", lambda *a: None)
    monkeypatch.setattr(module, "load_config", lambda *a: settings)
    monkeypatch.setattr(module, "acquire", lambda *a, **kw: {"status": "COMPLETE"})

    def publish(*a, **kw):
        assert kw["exports"] is marker
        assert (kw["max_rows"], kw["max_bytes"]) == (250000, 134217728)
        return {
            "state": "PUBLISHED",
            "recovery_required": False,
            "additional_exports": {"status": "FAILED"},
        }

    monkeypatch.setattr(module.publication, "publish", publish)
    with pytest.raises(dg.Failure) as error:
        module.finra_short_sale_volume.op.compute_fn.decorated_fn(
            SimpleNamespace(),
            module.SsvConfig(
                config_path="fixture.yml",
                start_date="2026-11-09",
                end_date="2026-11-09",
                scopes=["nyse_trf"],
            ),
        )
    assert error.value.allow_retries is False
    assert error.value.metadata["phase"].value == "additional_exports"


@pytest.mark.parametrize("health_raises", [False, True])
def test_fomc_job_forwards_runtime_and_enforces_after_completed_operation(
    monkeypatch, health_raises
):
    from contextlib import nullcontext

    from market_data_pipeline.pipelines.fomc_meeting_minutes import dagster_defs as module
    from market_data_pipeline.shared.exports import ExportSettings

    cfg = SimpleNamespace(postgres=None, exports=ExportSettings())
    result = {"status": "completed", "additional_exports": {"status": "FAILED"}}
    monkeypatch.setattr(module, "load_config", lambda *a: cfg)
    monkeypatch.setattr(module, "load_operations", lambda *a: object())
    monkeypatch.setattr(module, "_run_years", lambda *a: (1990, 1990))
    monkeypatch.setattr(module, "validate_run", lambda *a, **kw: None)
    monkeypatch.setattr(module, "PostgresInventoryStore", lambda *a: nullcontext(object()))

    def run(selected, *a, **kw):
        assert selected.exports is cfg.exports
        return result

    monkeypatch.setattr(module, "run_operation", run)
    health_calls = []

    def health(*a, **kw):
        health_calls.append(True)
        if health_raises:
            raise ValueError("private catalog fault")
        return {"status": "healthy"}

    monkeypatch.setattr(module, "health", health)
    monkeypatch.setattr(module, "_operation_metadata", lambda *a: {})
    with pytest.raises(dg.Failure) as error:
        module.fomc_meeting_minutes_refresh.op.compute_fn.decorated_fn(
            SimpleNamespace(),
            module.FomcConfig(config_path="fixture.yml", operations_path="unused.yml"),
        )
    assert error.value.allow_retries is False
    assert error.value.metadata["phase"].value == "additional_exports"
    assert result["status"] == "completed"
    assert health_calls == []


@pytest.mark.parametrize("phase", ["fetch", "publish"])
def test_presidential_invalid_export_config_precedes_source_work(monkeypatch, tmp_path, phase):
    from market_data_pipeline.pipelines.presidential_research import dagster_defs as module

    config_file = tmp_path / "exports.yml"
    config_file.write_text("pipeline: wrong-pipeline\nexports:\n  enabled: false\n")

    def forbidden(*a, **kw):
        pytest.fail("source work before export configuration validation")

    for name in ("fetch_selected", "ingest_capture", "load_review_version"):
        monkeypatch.setattr(module, name, forbidden)
    with pytest.raises(ValueError, match="pipeline"):
        if phase == "fetch":
            module.presidential_live_fetch.compute_fn.decorated_fn(
                module.PresidentialFetchConfig(
                    workspace=str(tmp_path),
                    source_config="unused.yml",
                    source_ids=["FF_MKT_001", "FEDFUNDS_001", "SHILLER_001"],
                    review_id="r",
                    profile_id="local-fixture",
                    exports_config_path=str(config_file),
                )
            )
        else:
            module.presidential_live_publish.compute_fn.decorated_fn(
                {"exports_config_path": str(config_file)}
            )
