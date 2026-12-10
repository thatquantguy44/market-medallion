"""SSV-AC16 immutable daily bundles and exact typed objects; no warehouse writes."""

import json
import os
import re
import shutil
import tempfile
from pathlib import Path

from market_data_pipeline.pipelines.finra_short_sale_volume.data import daily_partitions as model
from market_data_pipeline.pipelines.finra_short_sale_volume.data.capture import digest, encoded
from market_data_pipeline.pipelines.finra_short_sale_volume.data.snapshot import FIELDS, limits
from market_data_pipeline.pipelines.finra_short_sale_volume.io import parquet
from market_data_pipeline.pipelines.finra_short_sale_volume.io.bronze import (
    _identity,
    _json,
    _put,
    _read,
    _sync,
    _write,
)

MAX_DOCUMENT = 65536
METRICS = ("rows", "bytes", "arrow_bytes")


def _sha(value):
    if type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError("invalid FINRA daily content identity")
    return value


def _directory(root, path, *, create=False):
    base = root / "parquet"
    if base.is_symlink() or not base.is_dir():
        raise ValueError("FINRA daily catalog directory is unsafe")
    current = base
    for name in path.relative_to(base).parts:
        if name in (".", ".."):
            raise ValueError("FINRA daily path escapes its store")
        current = current / name
        if not current.exists() and not current.is_symlink() and create:
            current.mkdir(mode=0o700)
            _sync(current.parent)
        if current.is_symlink() or not current.is_dir():
            raise ValueError("FINRA daily directory is missing or unsafe")
    return path


def _document(path):
    try:
        body = _read(path, MAX_DOCUMENT)
        value = json.loads(body)
        if not isinstance(value, dict) or encoded(value) != body:
            raise ValueError
        return value
    except (OSError, ValueError, TypeError, RecursionError):
        raise ValueError("FINRA daily document is missing or corrupt") from None


def _catalog_id(root):
    return _identity(_json(root / "parquet/identity.json").get("catalog_id"))


def _owner(catalog_id, name, key, identity):
    return dict(
        schema_id=model.OBJECT,
        catalog_id=catalog_id,
        table=name,
        trade_date=key[0],
        facility_key=key[1],
        object_id=identity,
    )


def _object(root, catalog_id, name, key, identity, *, max_rows, max_bytes, receipt=None):
    path = _directory(root, root / "parquet/partitions" / key[0] / key[1] / name / _sha(identity))
    if {p.name for p in path.iterdir()} != {"owner.json", "receipt.json", "data.parquet"}:
        raise ValueError("FINRA daily object has unexpected contents")
    if _document(path / "owner.json") != _owner(catalog_id, name, key, identity):
        raise ValueError("FINRA daily object owner differs")
    stored = _document(path / "receipt.json")
    if receipt is not None and stored != receipt:
        raise ValueError("FINRA daily receipt differs from frozen bundle")
    rows = parquet.read_table(
        path / "data.parquet", name, stored, max_rows=max_rows, max_bytes=max_bytes
    )
    if model.object_id(name, key, rows) != identity:
        raise ValueError("FINRA daily logical object identity differs")
    return stored, rows


def _install(root, catalog_id, name, key, rows, *, max_rows, max_bytes):
    identity = model.object_id(name, key, rows)
    parent = _directory(root, root / "parquet/partitions" / key[0] / key[1] / name, create=True)
    final = parent / identity
    if final.exists() or final.is_symlink():
        receipt, existing = _object(
            root, catalog_id, name, key, identity, max_rows=max_rows, max_bytes=max_bytes
        )
        if existing != rows:
            raise ValueError("FINRA daily object conflicts with expected rows")
        return dict(object_id=identity, receipt=receipt)
    staging = _directory(root, root / "parquet/.partition-staging", create=True)
    work = Path(tempfile.mkdtemp(prefix="object-", dir=staging))
    try:
        receipt = parquet.write_table(
            work / "data.parquet", name, rows, max_rows=max_rows, max_bytes=max_bytes
        )
        _write(work / "owner.json", encoded(_owner(catalog_id, name, key, identity)))
        _write(work / "receipt.json", encoded(receipt))
        _sync(work)
        if final.exists() or final.is_symlink():
            stored, existing = _object(
                root, catalog_id, name, key, identity, max_rows=max_rows, max_bytes=max_bytes
            )
            if existing != rows:
                raise ValueError("FINRA daily object conflicts with expected rows")
            return dict(object_id=identity, receipt=stored)
        os.rename(work, final)
        _sync(parent)
        _sync(staging)
        return dict(object_id=identity, receipt=receipt)
    finally:
        if work.exists():
            shutil.rmtree(work)
            _sync(staging)


def _empty_stats():
    return {name: {metric: 0 for metric in METRICS} for name in FIELDS}


def _account(stats, name, receipt, max_rows, max_bytes):
    for metric in METRICS:
        value = receipt[metric]
        if type(value) is not int or value < 0:
            raise ValueError("invalid FINRA daily table counters")
        stats[name][metric] += value
        if sum(r[metric] for r in stats.values()) > (max_rows if metric == "rows" else max_bytes):
            raise ValueError("FINRA daily publication row/byte budget exceeded")


def write(root, projected, *, max_rows, max_bytes):
    limits(max_rows, max_bytes)
    groups = model.group_tables(projected)
    if sum(len(rows) for tables in groups.values() for rows in tables.values()) > max_rows:
        raise ValueError("FINRA daily publication row budget exceeded")
    root = Path(root)
    catalog_id = _catalog_id(root)
    _directory(root, root / "parquet/partitions", create=True)
    refs, stats = [], _empty_stats()
    for key, tables in sorted(groups.items()):
        files = {}
        for name, rows in tables.items():
            files[name] = _install(
                root, catalog_id, name, key, rows, max_rows=max_rows, max_bytes=max_bytes
            )
            _account(stats, name, files[name]["receipt"], max_rows, max_bytes)
        bundle = dict(schema_id=model.BUNDLE, trade_date=key[0], facility_key=key[1], files=files)
        body, identity = encoded(bundle), digest(bundle)
        if len(body) > MAX_DOCUMENT:
            raise ValueError("FINRA daily bundle byte budget exceeded")
        parent = _directory(
            root, root / "parquet/partitions" / key[0] / key[1] / "bundles", create=True
        )
        _put(parent / (identity + ".json"), body)
        refs.append(dict(trade_date=key[0], facility_key=key[1], bundle_id=identity))
    return dict(partitions=refs, files=stats)


def logical_rows(manifest):
    """Read aggregate metadata without allocating any generation table."""
    stats = manifest["files"]
    if set(stats) != set(FIELDS):
        raise ValueError("FINRA daily generation requires seven table counters")
    for value in stats.values():
        if set(value) != set(METRICS) or any(type(n) is not int or n < 0 for n in value.values()):
            raise ValueError("invalid FINRA daily generation counters")
    return sum(value["rows"] for value in stats.values())


def read(root, manifest, *, max_rows, max_bytes):
    limits(max_rows, max_bytes)
    try:
        root = Path(root)
        catalog_id = _catalog_id(root)
        logical_rows(manifest)
        refs, request = manifest["partitions"], manifest["request"]
        if not isinstance(refs, list) or len(refs) > model.MAX_PARTITIONS:
            raise ValueError("FINRA daily partition budget exceeded")
        groups, stats, previous = {}, _empty_stats(), None
        for ref in refs:
            if set(ref) != {"trade_date", "facility_key", "bundle_id"}:
                raise ValueError("invalid FINRA daily bundle reference")
            key = model.grain(ref["trade_date"], ref["facility_key"], request)
            if previous is not None and key <= previous:
                raise ValueError("FINRA daily references are duplicated or unordered")
            previous = key
            parent = _directory(root, root / "parquet/partitions" / key[0] / key[1] / "bundles")
            bundle = _document(parent / (_sha(ref["bundle_id"]) + ".json"))
            if (
                set(bundle) != {"schema_id", "trade_date", "facility_key", "files"}
                or bundle["schema_id"] != model.BUNDLE
                or (bundle["trade_date"], bundle["facility_key"]) != key
                or digest(bundle) != ref["bundle_id"]
                or not isinstance(bundle["files"], dict)
                or not bundle["files"]
                or not set(bundle["files"]) <= set(FIELDS)
            ):
                raise ValueError("FINRA daily bundle differs from frozen reference")
            tables = {}
            for name, item in bundle["files"].items():
                if set(item) != {"object_id", "receipt"} or item["receipt"]["rows"] < 1:
                    raise ValueError("invalid FINRA daily object reference")
                _account(stats, name, item["receipt"], max_rows, max_bytes)
                _, tables[name] = _object(
                    root,
                    catalog_id,
                    name,
                    key,
                    item["object_id"],
                    max_rows=max_rows,
                    max_bytes=max_bytes,
                    receipt=item["receipt"],
                )
            groups[key] = tables
        if stats != manifest["files"]:
            raise ValueError("FINRA daily aggregate counters differ")
        return model.assemble(groups, request)
    except (KeyError, TypeError, RecursionError, OSError):
        raise ValueError("FINRA daily partition verification failed") from None
