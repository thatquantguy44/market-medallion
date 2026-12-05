"""NAAIM Exposure Index: 3-month-delayed public data for internal research."""

import argparse
import json
from pathlib import Path

from market_data_pipeline.pipelines.naaim_exposure_public_delayed.operations import health_report
from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import run_live
from market_data_pipeline.pipelines.naaim_exposure_public_delayed.research_export import (
    export_research_artifact,
)
from market_data_pipeline.shared.exports import failed_exports, load_exports
from market_data_pipeline.shared.http import load_network_config


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="pipeline-owned output directory")
    parser.add_argument("--network-config", type=Path, help="pipeline-owned network YAML")
    parser.add_argument(
        "--permission-reference",
        help="nonsecret reference to NAAIM permission for this live request",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="read local capture and publication health without contacting NAAIM",
    )
    parser.add_argument(
        "--max-capture-age-days",
        type=int,
        default=14,
        help="maximum local-capture age for --check (default: 14)",
    )
    parser.add_argument(
        "--export-research",
        type=Path,
        metavar="PATH",
        help="write the approved, attributed current-vintage research artifact to PATH",
    )
    parser.add_argument(
        "--research-use-reference",
        help="nonsecret reference to permission for the downstream research display",
    )
    parser.add_argument(
        "--migrate-postgres",
        type=Path,
        metavar="CONFIG",
        help="offline explicit PG primary migration",
    )
    parser.add_argument("--exports-config", type=Path)
    arguments = parser.parse_args(argv)
    if arguments.migrate_postgres:
        if (
            arguments.check
            or arguments.export_research
            or arguments.permission_reference
            or arguments.exports_config
        ):
            parser.error("--migrate-postgres cannot be combined with capture/check/export")
        from market_data_pipeline.shared.postgres import load_settings

        from .postgres import migrate

        print(
            json.dumps(
                migrate(arguments.root, load_settings(arguments.migrate_postgres)), sort_keys=True
            )
        )
        return 0
    if arguments.exports_config and (arguments.check or arguments.export_research):
        parser.error("--exports-config applies only to successful captures")
    if arguments.check and arguments.export_research:
        parser.error("--check and --export-research cannot be combined")
    if arguments.check:
        result = health_report(
            arguments.root,
            max_capture_age_days=arguments.max_capture_age_days,
        )
        print(json.dumps(result, sort_keys=True))
        return 0 if result["healthy"] else 1
    if arguments.export_research:
        if not arguments.research_use_reference:
            parser.error("--research-use-reference is required with --export-research")
        result = export_research_artifact(
            arguments.root,
            arguments.export_research,
            research_use_reference=arguments.research_use_reference,
        )
        print(json.dumps(result, sort_keys=True))
        return 0
    if not arguments.permission_reference:
        parser.error("--permission-reference is required unless --check is used")
    network = load_network_config(arguments.network_config) if arguments.network_config else None
    exports = (
        load_exports(arguments.exports_config, pipeline="naaim-exposure-index-public-delayed")
        if arguments.exports_config
        else None
    )
    result = run_live(
        arguments.root,
        permission_reference=arguments.permission_reference,
        network=network,
        exports=exports,
    )
    print(json.dumps(result, sort_keys=True))
    return 2 if failed_exports(result) else 0
