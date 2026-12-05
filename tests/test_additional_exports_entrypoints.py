"""Pipeline-specific config and CLI forwarding for optional automatic delivery."""

import importlib
import json
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from market_data_pipeline.shared.exports import ExportSettings


@pytest.mark.parametrize(
    "package,example",
    [
        ("aaii", "config/postgres.example.yml"),
        ("sec_fails_to_deliver", "config/sec_fails_to_deliver/pipeline.example.yml"),
        ("reg_sho_thresholds", "config/reg_sho_thresholds/pipeline.example.yml"),
        ("fomc_meeting_minutes", "config/fomc_meeting_minutes/pipeline.example.yml"),
        ("finra_short_sale_volume", "config/finra_short_sale_volume/pipeline.example.yml"),
        (
            "finra_short_sale_volume.acquisition",
            "config/finra_short_sale_volume/acquisition.example.yml",
        ),
    ],
)
def test_runtime_configs_independently_parse_export_block(tmp_path, package, example):
    value = yaml.safe_load(Path(example).read_text())
    value["exports"] = {"enabled": True, "directories": ["first", "second"]}
    if package.startswith("finra_short_sale_volume"):
        from test_ssv_bronze import fixture_grant

        value.update(
            operation="fixture",
            approved_use=fixture_grant(),
            manifest=str(Path("manifests/finra-short-sale-volume.yml").resolve()),
        )
    path = tmp_path / "pipeline.yml"
    path.write_text(yaml.safe_dump(value))
    module = (
        "finra_short_sale_volume.acquisition_config"
        if package.endswith(".acquisition")
        else package + ".config"
    )
    settings = importlib.import_module("market_data_pipeline.pipelines." + module).load_config(path)
    assert settings.exports.enabled is True and settings.exports.file_type == "parquet"
    assert settings.exports.directories == (tmp_path / "first", tmp_path / "second")
    assert not (tmp_path / "first").exists() and not (tmp_path / "second").exists()


@pytest.mark.parametrize("package", ["sec_fails_to_deliver", "reg_sho_thresholds"])
def test_inline_config_clis_keep_native_success_and_report_failed_copy(
    monkeypatch, capsys, package
):
    module = importlib.import_module("market_data_pipeline.pipelines." + package + ".cli")
    result = {"status": "SUCCEEDED", "additional_exports": {"status": "FAILED"}}

    def run(path, partition):
        assert path == Path("unused.yml") and partition == "fixture"
        return result

    monkeypatch.setattr(module, "run", run)
    assert module.main(["run", "--config", "unused.yml", "--partition", "fixture"]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "SUCCEEDED"


def test_naaim_cli_loads_separate_pipeline_delivery_settings(tmp_path, monkeypatch, capsys):
    from market_data_pipeline.pipelines.naaim_exposure_public_delayed import cli

    cfg = tmp_path / "exports.yml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "pipeline": "naaim-exposure-index-public-delayed",
                "exports": {
                    "enabled": True,
                    "directories": ["one"],
                    "file_type": "csv",
                    "research_use_reference": "invented-research",
                },
            }
        )
    )

    def run(*a, **kw):
        assert kw["exports"].enabled and kw["exports"].file_type == "csv"
        assert kw["exports"].research_use_reference == "invented-research"
        return {"run_id": "fixture", "additional_exports": {"status": "FAILED"}}

    monkeypatch.setattr(cli, "run_live", run)
    assert (
        cli.main(
            [
                "--root",
                str(tmp_path / "source"),
                "--permission-reference",
                "invented-fixture",
                "--exports-config",
                str(cfg),
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().out)["run_id"] == "fixture"
    assert not (tmp_path / "source").exists()


def test_presidential_cli_loads_its_own_delivery_settings(tmp_path, monkeypatch, capsys):
    from market_data_pipeline.pipelines.presidential_research import cli

    cfg = tmp_path / "exports.yml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "pipeline": "presidential-research",
                "exports": {"enabled": True, "directories": ["one"], "file_type": "jsonl"},
            }
        )
    )

    def publish(*a, **kw):
        assert kw["exports"].enabled and kw["exports"].file_type == "jsonl"
        return {"snapshotId": "fixture", "additional_exports": {"status": "FAILED"}}

    monkeypatch.setattr(cli, "publish_baseline", publish)
    assert (
        cli.main(
            [
                "publish-baseline",
                "--workspace",
                str(tmp_path / "source"),
                "--capture-id",
                "fixture",
                "--review-id",
                "fixture",
                "--profile",
                "fixture-v1",
                "--exports-config",
                str(cfg),
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().out)["snapshotId"] == "fixture"
    assert not (tmp_path / "source").exists()


def test_ssv_cli_forwards_delivery_settings_only_to_publication(tmp_path, monkeypatch, capsys):
    from market_data_pipeline.pipelines.finra_short_sale_volume import cli

    marker = ExportSettings()
    cfg = SimpleNamespace(
        root=tmp_path, manifest=None, approved_use={}, transform_operation="fixture", exports=marker
    )
    monkeypatch.setattr(cli, "load_config", lambda *a: cfg)

    def publish(*a, **kw):
        assert kw["exports"] is marker
        return {"state": "PUBLISHED", "additional_exports": {"status": "FAILED"}}

    monkeypatch.setattr(cli.publication, "publish", publish)
    assert (
        cli.main(
            [
                "publish",
                "--config",
                "unused.yml",
                "--trade-date",
                "2026-11-09",
                "--scope",
                "nyse_trf",
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().out)["state"] == "PUBLISHED"


def test_fomc_cli_forwards_runtime_exports_and_retains_completed_result(monkeypatch, capsys):
    from market_data_pipeline.pipelines.fomc_meeting_minutes import cli

    cfg = SimpleNamespace(postgres=None, exports=ExportSettings())
    monkeypatch.setattr(cli, "load_config", lambda *a: cfg)
    monkeypatch.setattr(cli, "load_operations", lambda *a: object())
    monkeypatch.setattr(cli, "validate_run", lambda *a, **kw: None)
    monkeypatch.setattr(cli, "PostgresInventoryStore", lambda *a: nullcontext(object()))

    def run(selected, *a, **kw):
        assert selected.exports is cfg.exports
        return {"status": "completed", "additional_exports": {"status": "FAILED"}}

    monkeypatch.setattr(cli, "run_operation", run)
    assert (
        cli.main(
            [
                "run",
                "--config",
                "unused.yml",
                "--operations",
                "unused.yml",
                "--start-year",
                "1990",
                "--end-year",
                "1990",
                "--live",
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().out)["status"] == "completed"
