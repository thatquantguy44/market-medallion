"""Additional exports use this run's immutable, checksummed SEC generation."""

import json
from pathlib import Path

import pyarrow.parquet as pq

from market_data_pipeline.pipelines.sec_fails_to_deliver.research_export import SOURCE_PAGE, _digest
from market_data_pipeline.shared.exports import deliver


def tables(config, result):
    snapshot = Path(result["snapshot"]).resolve()
    if not snapshot.is_relative_to((config.root / "parquet/snapshots").resolve()):
        raise ValueError("SEC export snapshot outside source")
    manifest = json.loads((snapshot / "manifest.json").read_text())
    if manifest["snapshot_id"] != result["snapshot_id"]:
        raise ValueError("SEC export generation mismatch")
    output = {}
    for name in ("gold", "coverage"):
        path = snapshot / f"{name}.parquet"
        if path.is_symlink() or _digest(path) != manifest["files"][name]:
            raise ValueError("SEC export file checksum mismatch")
        output[name] = pq.read_table(path)
    return output, dict(
        provider="U.S. Securities and Exchange Commission",
        dataset="sec-fails-to-deliver",
        source_page=SOURCE_PAGE,
        knowledge_basis="CURRENT_VINTAGE",
        source_coverage="NOT_CERTIFIED",
        unit="shares outstanding as of settlement date",
        price_basis="provider previous close",
        missing_rows="UNKNOWN_NOT_ZERO",
        interpretation=(
            "outstanding balances, not daily flows; no inferred fail age or short-sale cause"
        ),
        publication=manifest,
        run_id=result["run_id"],
        snapshot_id=result["snapshot_id"],
    )


def after_run(result, config):
    if result["status"] != "SUCCEEDED":
        return result
    return deliver(
        result,
        config.exports,
        pipeline="sec-fails-to-deliver",
        root=config.root,
        load_tables=lambda: tables(config, result),
    )
