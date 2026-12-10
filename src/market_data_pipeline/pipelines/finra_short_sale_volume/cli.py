"""SSV-AC06 source-owned local commands. No environment loading or live access."""

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

from market_data_pipeline.pipelines.finra_short_sale_volume import (
    operations,
    pipeline,
    publication,
    replay,
    research,
    research_export,
    source,
)
from market_data_pipeline.pipelines.finra_short_sale_volume.acquisition_config import (
    load_config as load_acquisition_config,
)
from market_data_pipeline.pipelines.finra_short_sale_volume.config import load_config
from market_data_pipeline.shared.exports import failed_exports


def _read(path, limit):
    with Path(path).open("rb") as stream:
        value = stream.read(limit + 1)
    if len(value) > limit:
        raise ValueError("FINRA local input exceeds byte budget")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description="FINRA short-sale-volume local pipeline")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in (
        "validate-config",
        "migrate-postgres",
        "run",
        "ingest-capture",
        "gold",
        "coverage",
        "audit",
        "history",
        "research-gold",
        "export-research",
        "publish",
        "published",
        "recover-publication",
        "replay",
        "acquisition-plan",
        "acquire",
        "health",
        "retention-dry-run",
        "snapshot-retention",
    ):
        command = commands.add_parser(name)
        command.add_argument("--config", required=True, type=Path)
        if name == "migrate-postgres":
            command.add_argument("--postgres-config", required=True, type=Path)
        if name in ("acquisition-plan", "acquire", "health"):
            command.add_argument("--start-date", required=True)
            command.add_argument("--end-date", required=True)
            command.add_argument("--scope", action="append", required=True)
            if name != "health":
                command.add_argument("--overlap-days", type=int, default=2)
        if name in ("health", "retention-dry-run"):
            command.add_argument("--policy", type=Path)
            command.add_argument("--max-captures", type=int, default=1000)
            command.add_argument("--max-state-rows", type=int, default=250000)
            command.add_argument("--max-publication-rows", type=int, default=10_000_000)
            command.add_argument("--max-total-bytes", type=int, default=128 * 1024 * 1024)
            command.add_argument("--max-files", type=int, default=50000)
            command.add_argument("--max-runs", type=int, default=1000)
            command.add_argument("--max-events", type=int, default=10000)
        if name == "snapshot-retention":
            command.add_argument("--archive-directory", type=Path)
            command.add_argument("--keep-last", type=int)
            command.add_argument("--pin-generation-id", action="append", default=[])
            command.add_argument("--apply", action="store_true")
            command.add_argument("--plan", type=Path)
        if name == "export-research":
            command.add_argument("--destination", required=True, type=Path)
            command.add_argument("--output-use", required=True)
            command.add_argument("--expected-generation-id")
            command.add_argument("--scope", action="append", required=True)
        if name == "acquire":
            command.add_argument("--live", action="store_true")
        if name == "replay":
            command.add_argument("--source-root", required=True, type=Path)
            command.add_argument("--max-captures", type=int, default=1000)
            command.add_argument("--max-total-bytes", type=int, default=128 * 1024 * 1024)
            command.add_argument("--max-state-rows", type=int, default=250000)
        if name == "run":
            command.add_argument("--input", required=True, type=Path)
            command.add_argument("--receipt", required=True, type=Path)
            command.add_argument("--capture-id")
            command.add_argument("--run-id")
        if name == "ingest-capture":
            command.add_argument("--capture-id", required=True)
        if name in ("gold", "coverage", "history", "research-gold", "publish"):
            command.add_argument("--trade-date", required=True)
        if name in ("gold", "coverage", "history"):
            command.add_argument("--facility", required=True)
        if name in ("research-gold", "publish"):
            command.add_argument("--scope", action="append", required=True)
            command.add_argument("--lookback-days", type=int, default=366)
            command.add_argument("--max-symbols", type=int, default=15000)
        if name in ("gold", "research-gold", "publish"):
            command.add_argument("--as-of", type=datetime.fromisoformat)
            command.add_argument("--as-of-sequence", type=int)
        if name in ("publish", "published", "recover-publication", "export-research"):
            command.add_argument("--max-rows", type=int, default=250000)
            command.add_argument("--max-bytes", type=int, default=128 * 1024 * 1024)
        if name in ("publish", "published"):
            command.add_argument("--generation-id")
        if name == "publish":
            command.add_argument(
                "--layout", choices=("auto", "legacy", "daily_partitions"), default="auto"
            )
        if name == "published":
            command.add_argument("--table", choices=tuple(publication.FIELDS))
        if name == "coverage":
            command.add_argument("--symbol")
        if name == "history":
            command.add_argument("--symbol", required=True)
            command.add_argument("--limit", type=int, default=100)
        if name == "audit":
            command.add_argument("--limit", type=int, default=20)
    args = parser.parse_args(argv)
    try:
        if args.command in ("acquisition-plan", "acquire"):
            config = load_acquisition_config(args.config)
            options = dict(
                start=args.start_date,
                end=args.end_date,
                scopes=args.scope,
                overlap_days=args.overlap_days,
            )
            result = (
                source.make_plan(config, **options)
                if args.command == "acquisition-plan"
                else source.acquire(config, **options, live=args.live)
            )
            print(json.dumps(result, sort_keys=True, allow_nan=False))
            return 2 if result.get("status") == "INCOMPLETE" else 0
        config = load_config(args.config)
        shared = {"approved_use": config.approved_use, "operation": config.transform_operation}
        if args.command == "validate-config":
            result = {
                "schema_id": "finra-ssv-local-config/1",
                "operation": config.operation,
                "scopes": list(config.manifest.scopes),
                "max_bytes": config.max_bytes,
                "max_rows": config.max_rows,
            }
        elif args.command == "migrate-postgres":
            from market_data_pipeline.pipelines.finra_short_sale_volume.io.postgres import migrate
            from market_data_pipeline.shared.postgres import load_settings

            result = migrate(
                config.root, load_settings(args.postgres_config), config.manifest, **shared
            )
        elif args.command == "snapshot-retention":
            from market_data_pipeline.pipelines.finra_short_sale_volume import snapshot_retention

            if args.apply:
                if (
                    args.plan is None
                    or args.archive_directory is not None
                    or args.keep_last is not None
                    or args.pin_generation_id
                ):
                    raise ValueError("Apply requires only a saved retention plan")
                result = snapshot_retention.apply(
                    config.root,
                    config.manifest,
                    **shared,
                    planned=json.loads(_read(args.plan, 1024**2)),
                )
            else:
                if args.plan is not None or args.archive_directory is None:
                    raise ValueError("Dry-run requires an archive directory")
                result = snapshot_retention.plan(
                    config.root,
                    config.manifest,
                    **shared,
                    archive_directory=args.archive_directory,
                    keep_last=2 if args.keep_last is None else args.keep_last,
                    pinned_generation_ids=args.pin_generation_id,
                )
        elif args.command in ("health", "retention-dry-run"):
            options = dict(
                policy=operations.load_policy(args.policy) if args.policy else None,
                max_captures=args.max_captures,
                max_rows=args.max_state_rows,
                max_publication_rows=args.max_publication_rows,
                max_total_bytes=args.max_total_bytes,
                max_bytes=config.max_bytes,
                max_files=args.max_files,
                max_runs=args.max_runs,
                max_events=args.max_events,
            )
            if args.command == "health":
                result = operations.health(
                    config.root,
                    config.manifest,
                    **shared,
                    **options,
                    start=args.start_date,
                    end=args.end_date,
                    scopes=args.scope,
                )
            else:
                result = operations.retention_dry_run(
                    config.root, config.manifest, **shared, **options
                )
        elif args.command == "replay":
            result = replay.replay(
                args.source_root,
                config.root,
                config.manifest,
                **shared,
                max_captures=args.max_captures,
                max_total_bytes=args.max_total_bytes,
                max_state_rows=args.max_state_rows,
                max_bytes=config.max_bytes,
                max_rows=config.max_rows,
            )
        elif args.command == "run":
            payload = _read(args.input, config.max_bytes)
            receipt = json.loads(_read(args.receipt, 65536))
            result = pipeline.run(
                config.root,
                payload,
                config.manifest,
                receipt,
                approved_use=config.approved_use,
                operation=config.operation,
                run_id=args.run_id,
                capture_id=args.capture_id,
                max_bytes=config.max_bytes,
                max_rows=config.max_rows,
            )
        elif args.command == "ingest-capture":
            result = pipeline.ingest_capture(
                config.root,
                args.capture_id,
                config.manifest,
                **shared,
                max_bytes=config.max_bytes,
                max_rows=config.max_rows,
            )
        elif args.command in ("publish", "published", "recover-publication"):
            options = dict(max_rows=args.max_rows, max_bytes=args.max_bytes)
            if args.command == "publish":
                result = publication.publish(
                    config.root,
                    config.manifest,
                    **shared,
                    **options,
                    trade_date=args.trade_date,
                    scopes=args.scope,
                    as_of=args.as_of,
                    as_of_sequence=args.as_of_sequence,
                    lookback_days=args.lookback_days,
                    max_symbols=args.max_symbols,
                    generation_id=args.generation_id,
                    layout=args.layout,
                    exports=config.exports,
                )
            elif args.command == "published":
                result = publication.read(
                    config.root,
                    config.manifest,
                    **shared,
                    **options,
                    table=args.table,
                    generation_id=args.generation_id,
                )
            else:
                result = publication.recover(config.root, config.manifest, **shared, **options)
        elif args.command == "export-research":
            result = research_export.export(
                config.root,
                config.manifest,
                **shared,
                destination=args.destination,
                output_use=args.output_use,
                expected_generation_id=args.expected_generation_id,
                scopes=args.scope,
                max_rows=args.max_rows,
                max_bytes=args.max_bytes,
            )
        elif args.command == "research-gold":
            result = research.research_gold(
                config.root,
                config.manifest,
                **shared,
                trade_date=args.trade_date,
                scopes=args.scope,
                as_of=args.as_of,
                as_of_sequence=args.as_of_sequence,
                lookback_days=args.lookback_days,
                max_symbols=args.max_symbols,
            )
        elif args.command == "gold":
            result = pipeline.read_gold(
                config.root,
                config.manifest,
                **shared,
                trade_date=args.trade_date,
                facility_id=args.facility,
                as_of=args.as_of,
                as_of_sequence=args.as_of_sequence,
            )
        elif args.command == "history":
            result = pipeline.history(
                config.root,
                config.manifest,
                **shared,
                trade_date=args.trade_date,
                facility_id=args.facility,
                symbol=args.symbol,
                limit=args.limit,
            )
        elif args.command == "coverage":
            result = pipeline.coverage(
                config.root,
                config.manifest,
                **shared,
                trade_date=args.trade_date,
                facility_id=args.facility,
                symbol=args.symbol,
            )
        else:
            result = pipeline.audit(config.root, config.manifest, **shared, limit=args.limit)
        print(json.dumps(result, sort_keys=True, allow_nan=False))
        if failed_exports(result):
            return 2
        return (
            2
            if isinstance(result, dict)
            and result.get("status")
            in {"PARTIAL", "REJECTED", "INCOMPLETE_POPULATION", "DEGRADED", "UNKNOWN"}
            else 0
        )
    except (OSError, ValueError, PermissionError, RuntimeError, RecursionError):
        print(
            "FINRA local command failed; check admitted configuration, input and retaine"
            "d audit evidence",
            file=sys.stderr,
        )
        return 2
