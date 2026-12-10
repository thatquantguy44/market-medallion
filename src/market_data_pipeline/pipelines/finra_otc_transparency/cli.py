"""OTC-T06 explicit fixture-only local commands. No environment or network access."""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from market_data_pipeline.pipelines.finra_otc_transparency import pipeline, publication
from market_data_pipeline.pipelines.finra_otc_transparency.catalog import (
    PROFILES,
    select_partitions,
)
from market_data_pipeline.pipelines.finra_otc_transparency.io.bronze import _read
from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import DEFAULT_BYTES, limits
from market_data_pipeline.pipelines.finra_otc_transparency.manifest import load_manifest
from market_data_pipeline.shared.exports import failed_exports, load_exports


def fixture_use():
    return {
        "dataset": "finra-otc-transparency",
        "purpose": "personal_noncommercial_internal_research",
        "route": "invented_fixture",
        "authorization": "pending",
        "permission_reference": None,
        "credential_type": None,
        "provider_dataset": None,
        "attribution": None,
        "operations": ["fixture"],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="FINRA OTC local invented-fixture panel (no live source)"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    validate = commands.add_parser("validate", help="Validate the current fixture manifest")
    validate.add_argument("--manifest", type=Path, required=True)
    initialize = commands.add_parser(
        "init-postgres", help="Initialize empty PG storage; no observations"
    )
    initialize.add_argument("--root", type=Path, required=True)
    initialize.add_argument("--postgres-config", type=Path, required=True)
    for name in (
        "run",
        "ingest-capture",
        "inspect",
        "gold",
        "history",
        "migrate-warehouse",
        "migrate-postgres",
        "publish-snapshot",
        "snapshot",
        "recover-snapshot",
    ):
        command = commands.add_parser(name)
        command.add_argument("--root", type=Path, required=True)
        command.add_argument(
            "--invented-fixture",
            action="store_true",
            required=True,
            help="Acknowledge invented data only; this cannot admit real observations",
        )
        if name in ("run", "ingest-capture"):
            command.add_argument("--exports-config", type=Path)
        if name == "run":
            command.add_argument("--manifest", type=Path, required=True)
            command.add_argument("--input", type=Path, required=True)
            command.add_argument("--week", required=True)
            command.add_argument(
                "--product", choices=sorted({p.product for p in PROFILES}), required=True
            )
            command.add_argument("--tier", choices=("T1", "T2", "OTCE"), required=True)
            command.add_argument(
                "--expected-rows",
                type=int,
                help="Explicit synthetic complete-population assertion; 0 admits fixture empty",
            )
            command.add_argument("--max-bytes", type=int, default=DEFAULT_BYTES)
            command.add_argument("--max-rows", type=int, default=10000)
            command.add_argument("--run-id")
            command.add_argument("--capture-id")
        elif name == "ingest-capture":
            command.add_argument("--capture-id", required=True)
            command.add_argument("--max-bytes", type=int, default=DEFAULT_BYTES)
        elif name == "migrate-warehouse":
            command.add_argument("--max-captures", type=int, default=1000)
        elif name == "migrate-postgres":
            command.add_argument("--postgres-config", type=Path, required=True)
        elif name in ("snapshot", "recover-snapshot"):
            command.add_argument("--max-rows", type=int, default=10000)
            command.add_argument("--max-bytes", type=int, default=64 * 1024**2)
            if name == "snapshot":
                command.add_argument("--generation-id")
        else:
            command.add_argument(
                "--partition",
                action="append",
                required=True,
                help="Explicit WEEK:PRODUCT:TIER; repeat for bounded multi-population selection",
            )
            if name == "history":
                command.add_argument("--max-versions", type=int, default=10000)
            else:
                command.add_argument("--max-rows", type=int, default=10000)
            if name == "publish-snapshot":
                command.add_argument("--max-bytes", type=int, default=64 * 1024**2)
            command.add_argument("--as-of")
            command.add_argument("--as-of-sequence", type=int)
    args = parser.parse_args(argv)
    try:
        exports = (
            load_exports(args.exports_config, pipeline="finra-otc-transparency")
            if getattr(args, "exports_config", None)
            else None
        )
        if args.command == "validate":
            manifest = load_manifest(args.manifest)
            value = {
                "status": "VALID",
                "source_conformance": "NOT_CHECKED",
                "profiles": [p.to_dict() for p in manifest.profiles],
            }
        elif args.command in ("init-postgres", "migrate-postgres"):
            from market_data_pipeline.pipelines.finra_otc_transparency.io.postgres import (
                initialize_empty,
                migrate,
            )
            from market_data_pipeline.shared.postgres import load_settings

            settings = load_settings(args.postgres_config)
            value = (
                initialize_empty(args.root, settings)
                if args.command == "init-postgres"
                else migrate(args.root, settings, approved_use=fixture_use())
            )
        elif args.command == "run":
            limits(args.max_bytes, args.max_rows)
            if args.max_rows > 10000:
                raise ValueError("OTC local panel supports at most 10000 rows")
            manifest = load_manifest(args.manifest)
            (partition,) = select_partitions(
                [{"reporting_week_start": args.week, "product": args.product, "tier": args.tier}]
            )
            value = pipeline.run_fixture(
                args.root,
                payload=_read(args.input, args.max_bytes),
                partition=partition,
                manifest=manifest,
                approved_use=fixture_use(),
                expected_rows=args.expected_rows,
                run_id=args.run_id,
                capture_id=args.capture_id,
                max_bytes=args.max_bytes,
                max_rows=args.max_rows,
                exports=exports,
            )
        elif args.command == "ingest-capture":
            value = pipeline.publish_capture(
                args.root,
                args.capture_id,
                approved_use=fixture_use(),
                max_bytes=args.max_bytes,
                exports=exports,
            )
        elif args.command == "migrate-warehouse":
            value = pipeline.migrate_warehouse(
                args.root, approved_use=fixture_use(), max_captures=args.max_captures
            )
        elif args.command in ("snapshot", "recover-snapshot"):
            options = dict(
                approved_use=fixture_use(), max_rows=args.max_rows, max_bytes=args.max_bytes
            )
            if args.command == "snapshot":
                value = publication.read(args.root, generation_id=args.generation_id, **options)
            else:
                value = publication.recover(args.root, **options)
        else:
            selections = []
            for token in args.partition:
                fields = token.split(":")
                if len(fields) != 3:
                    raise ValueError("OTC inspect partition must be WEEK:PRODUCT:TIER")
                selections.append(
                    dict(zip(("reporting_week_start", "product", "tier"), fields, strict=True))
                )
            selected = select_partitions(selections)
            if args.command == "publish-snapshot":
                value = publication.publish(
                    args.root,
                    partitions=selected,
                    approved_use=fixture_use(),
                    as_of=args.as_of,
                    as_of_sequence=args.as_of_sequence,
                    max_rows=args.max_rows,
                    max_bytes=args.max_bytes,
                )
            elif args.command == "history":
                value = pipeline.observation_history(
                    args.root,
                    partitions=selected,
                    approved_use=fixture_use(),
                    max_versions=args.max_versions,
                    as_of=args.as_of,
                    as_of_sequence=args.as_of_sequence,
                )
                value["status"] = "HISTORY"
            else:
                read = pipeline.gold_panel if args.command == "gold" else pipeline.inspect_panel
                value = read(
                    args.root,
                    partitions=selected,
                    approved_use=fixture_use(),
                    max_rows=args.max_rows,
                    as_of=args.as_of,
                    as_of_sequence=args.as_of_sequence,
                )
    except (ValueError, OSError, sqlite3.Error):
        print(
            json.dumps({"status": "ERROR", "error": "OTC_LOCAL_OPERATION_FAILED"}), file=sys.stderr
        )
        return 1
    print(json.dumps(value, ensure_ascii=False, sort_keys=True))
    if failed_exports(value) or value.get("recovery_required", False):
        return 2
    return (
        0
        if value["status"]
        in (
            "VALID",
            "PUBLISHED",
            "COMPLETE_FIXTURE",
            "MIGRATED",
            "ALREADY_CURRENT",
            "HISTORY",
            "INITIALIZED",
            "ALREADY_PRIMARY",
        )
        else 2
    )
