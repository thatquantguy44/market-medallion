"""Additional exports of the immutable AAII snapshot returned by this run."""

import json
from pathlib import Path

import pyarrow.parquet as pq

from market_data_pipeline.pipelines.aaii.io.parquet import (
    GOLD_COLUMNS,
    RUN_COLUMNS,
    SILVER_COLUMNS,
    _table,
)
from market_data_pipeline.shared.exports import deliver


def tables(root, result):
    snapshot = Path(result["snapshot"]).resolve()
    if not snapshot.is_relative_to((Path(root) / "parquet/snapshots").resolve()):
        raise ValueError("AAII export snapshot outside source")
    manifest = json.loads((snapshot / "manifest.json").read_text())
    output = {}
    for name, columns in (
        ("silver", SILVER_COLUMNS),
        ("gold", GOLD_COLUMNS),
        ("audit", RUN_COLUMNS),
    ):
        path = snapshot / f"{name}.parquet"
        if path.is_symlink():
            raise ValueError("unsafe AAII export snapshot")
        table = pq.read_table(path)
        if table.schema != _table([], columns).schema or (
            name + "_rows" in manifest and table.num_rows != manifest[name + "_rows"]
        ):
            raise ValueError("AAII snapshot schema or count mismatch")
        output[name] = table
    return output, dict(manifest=manifest, snapshot_id=snapshot.name, run_id=result["run_id"])


def after_run(result, settings, *, root):
    if result.get("status") != "succeeded":
        return result
    return deliver(
        result,
        settings,
        pipeline="aaii-investor-sentiment",
        root=root,
        load_tables=lambda: tables(root, result),
    )
