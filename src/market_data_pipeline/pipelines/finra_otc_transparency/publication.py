"""OTC-AC10/C07 explicit fixture-only typed snapshots; no source warehouse writes."""

import fcntl
import os
import sqlite3
import stat
from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import uuid4

from market_data_pipeline.pipelines.finra_otc_transparency.catalog import select_partitions
from market_data_pipeline.pipelines.finra_otc_transparency.data import snapshot as model
from market_data_pipeline.pipelines.finra_otc_transparency.data.gold import derive_features
from market_data_pipeline.pipelines.finra_otc_transparency.io import (
    history_read,
    parquet,
    warehouse,
)
from market_data_pipeline.pipelines.finra_otc_transparency.io import snapshot_catalog as catalog
from market_data_pipeline.pipelines.finra_otc_transparency.io.bronze import _read, _sync, _write
from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import (
    clock,
    digest,
    encoded,
    identity,
)
from market_data_pipeline.pipelines.finra_otc_transparency.manifest import require_approved_use

FORMAT = "finra-otc-snapshot/1"
FILES = {"owner.json", "manifest.json", *(n + ".parquet" for n in model.TABLES)}


def _stamp():
    return clock(datetime.now(UTC))


@contextmanager
def _source(root, approved_use, max_rows, max_bytes):
    require_approved_use(approved_use, operation="fixture")
    model.limits(max_rows, max_bytes)
    root = warehouse._root(root).resolve()
    warehouse._base(root)
    fd = os.open(root / ".writer.lock", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    locked = False
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("OTC snapshot writer lock is unsafe")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("OTC snapshot source is busy") from None
        locked = True
        with warehouse._connection(root) as db:
            db.execute("BEGIN")
            if (
                getattr(db, "backend", None) != "postgres"
                and db.execute("PRAGMA user_version").fetchone()[0] != 2
            ):
                raise ValueError("OTC snapshots require explicit source migration")
            yield root, db
    except sqlite3.Error:
        raise ValueError("OTC snapshot storage is invalid or unavailable") from None
    finally:
        if locked:
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _json(path):
    return catalog.document(_read(path, model.METADATA_BYTES).decode(), model.METADATA_BYTES)


def _pointer(record):
    return dict(
        format="finra-otc-snapshot-pointer/1",
        generation_id=record["generation_id"],
        ordinal=record["ordinal"],
        manifest_sha256=record["manifest_sha256"],
    )


def _head(root, db):
    rows = catalog.entries(db)
    published = [r for r in rows if r["state"] == "PUBLISHED"]
    path = root / "parquet/current.json"
    if not path.exists() and not path.is_symlink():
        if published:
            raise ValueError("OTC current snapshot pointer is missing")
        return None
    pointer = _json(path)
    record = next((r for r in rows if r["generation_id"] == pointer.get("generation_id")), None)
    if (
        record is None
        or pointer != _pointer(record)
        or record["generation_id"]
        != rows[-1 if record["state"] == "COMMITTED" else len(published) - 1]["generation_id"]
    ):
        raise ValueError("OTC snapshot pointer differs from catalog")
    return record


def _owner(root, gid):
    m = catalog.marker(root)
    return dict(
        format="finra-otc-snapshot-owner/1",
        catalog_id=m["catalog_id"],
        root_sha256=m["root_sha256"],
        generation_id=gid,
    )


def _body(value, max_rows, max_bytes):
    if set(value) != {"gold", "request"}:
        raise ValueError("OTC frozen snapshot body differs")
    request = value["request"]
    if set(request) != {"partitions", "as_of", "as_of_sequence"}:
        raise ValueError("OTC frozen snapshot request differs")
    select_partitions(request["partitions"])
    bound = history_read.cutoff(request["as_of"], request["as_of_sequence"])
    gold = model.validate(value["gold"], max_rows=max_rows, max_bytes=max_bytes)
    if request["partitions"] != [p["partition"] for p in gold["partitions"]]:
        raise ValueError("OTC frozen snapshot selection differs")
    for p in gold["partitions"]:
        for item in (p["publication"], p["latest_attempt"]):
            if (item["captured_at"], item["capture_sequence"]) > bound:
                raise ValueError("OTC frozen snapshot exceeds cutoff")
    return gold


def _verify(root, record, directory, max_rows, max_bytes):
    catalog.directory(directory.parent)
    catalog.directory(directory)
    if {p.name for p in directory.iterdir()} != FILES or any(
        p.is_symlink() or not p.is_file() for p in directory.iterdir()
    ):
        raise ValueError("OTC generation file ownership differs")
    if _json(directory / "owner.json") != _owner(root, record["generation_id"]):
        raise ValueError("OTC snapshot generation owner differs")
    manifest = record["manifest"]
    m = catalog.marker(root)
    required = {
        "format",
        "catalog_id",
        "root_sha256",
        "generation_id",
        "ordinal",
        "previous_id",
        "generated_at",
        "request",
        "body_sha256",
        "files",
        "schemas",
    }
    if (
        set(manifest) != required
        or manifest["format"] != model.CONTRACT
        or any(
            manifest[k] != record[k]
            for k in ("generation_id", "ordinal", "previous_id", "generated_at", "body_sha256")
        )
        or manifest["catalog_id"] != m["catalog_id"]
        or manifest["root_sha256"] != m["root_sha256"]
        or manifest["request"] != record["body"]["request"]
        or manifest["schemas"] != {n: parquet.fingerprint(n) for n in model.TABLES}
        or _json(directory / "manifest.json") != manifest
    ):
        raise ValueError("OTC snapshot immutable manifest differs")
    gold = _body(record["body"], max_rows, max_bytes)
    parquet.verify(directory, gold, manifest["files"], max_rows=max_rows, max_bytes=max_bytes)
    return gold


def _summary(db, record):
    pending = any(r["state"] == "COMMITTED" for r in catalog.entries(db))
    return dict(
        format=FORMAT,
        status="PUBLISHED" if record["state"] == "PUBLISHED" else "RECOVERY_REQUIRED",
        generation_id=record["generation_id"],
        ordinal=record["ordinal"],
        state=record["state"],
        generated_at=record["generated_at"],
        published_at=record["published_at"],
        recovery_required=pending,
        manifest_sha256=record["manifest_sha256"],
        request=record["body"]["request"],
        row_counts={n: v["rows"] for n, v in record["manifest"]["files"].items()},
        origin="INVENTED_FIXTURE",
        source_conformance="NOT_CHECKED",
        knowledge_basis="OBSERVED_CAPTURE",
        gold=record["body"]["gold"],
    )


def _select(root, record):
    base = root / "parquet"
    temporary = base / (".pointer-" + uuid4().hex)
    try:
        _write(temporary, encoded(_pointer(record)))
        os.replace(temporary, base / "current.json")
        _sync(base)
    finally:
        temporary.unlink(missing_ok=True)


def _orphans(root, db):
    base = catalog.directory(root / "parquet/.staging")
    stages = list(base.iterdir())
    if len(stages) > catalog.MAX_GENERATIONS:
        raise ValueError("OTC staging generation budget exceeded")
    known = {r["generation_id"] for r in catalog.entries(db)}
    for stage in stages:
        identity(stage.name)
        catalog.directory(stage)
        if stage.name in known:
            continue
        paths = list(stage.iterdir())
        if (
            {p.name for p in paths} - FILES
            or any(p.is_symlink() or not p.is_file() for p in paths)
            or _json(stage / "owner.json") != _owner(root, stage.name)
        ):
            raise ValueError("OTC uncommitted stage has foreign artifacts")
        for path in sorted(paths, key=lambda p: p.name == "owner.json"):
            path.unlink()
        stage.rmdir()
        _sync(base)


def _finish(root, db, record, max_rows, max_bytes, fault):
    stage = root / "parquet/.staging" / record["generation_id"]
    final = root / "parquet/snapshots" / record["generation_id"]
    catalog.directory(stage.parent)
    catalog.directory(final.parent)
    if final.exists() or final.is_symlink():
        if stage.exists() or stage.is_symlink():
            raise ValueError("OTC committed snapshot has ambiguous directories")
        _verify(root, record, final, max_rows, max_bytes)
    else:
        _verify(root, record, stage, max_rows, max_bytes)
        os.rename(stage, final)
    _sync(final)
    _sync(final.parent)
    _sync(stage.parent)
    fault("finalized")
    _verify(root, record, final, max_rows, max_bytes)
    _select(root, record)
    fault("pointer")
    fault("before_mark")
    with catalog.transaction(root, db, _fault=fault):
        db.execute(
            "UPDATE generations SET state='PUBLISHED',published_at=? "
            "WHERE generation_id=? AND state='COMMITTED'",
            (_stamp(), record["generation_id"]),
        )
    fault("published")


def _recover(root, db, max_rows, max_bytes, fault):
    _head(root, db)
    for item in catalog.entries(db):
        if item["state"] == "COMMITTED":
            record = catalog.get(db, item["generation_id"], max_bytes=max_bytes)
            _finish(root, db, record, max_rows, max_bytes, fault)
    _orphans(root, db)
    head = _head(root, db)
    if head is None:
        return None
    record = catalog.get(db, head["generation_id"], max_bytes=max_bytes)
    _verify(root, record, root / "parquet/snapshots" / head["generation_id"], max_rows, max_bytes)
    return record


def publish(
    root,
    *,
    partitions,
    approved_use,
    as_of=None,
    as_of_sequence=None,
    max_rows=model.MAX_ROWS,
    max_bytes=model.MAX_BYTES,
    _fault=lambda point: None,
):
    require_approved_use(approved_use, operation="fixture")
    model.limits(max_rows, max_bytes)
    selected = warehouse.selection(partitions)
    bound = history_read.cutoff(as_of, as_of_sequence)
    request = dict(
        partitions=[
            dict(
                reporting_week_start=p.reporting_week_start.isoformat(),
                product=p.product,
                tier=p.tier,
            )
            for p in selected
        ],
        as_of=bound[0] if as_of is not None else None,
        as_of_sequence=as_of_sequence,
    )
    with _source(root, approved_use, max_rows, max_bytes) as (root, source):
        existing = (root / "parquet/catalog.sqlite").exists() or (
            root / "parquet/catalog.sqlite"
        ).is_symlink()
        projected = None
        if not existing:
            projected = dict(
                request=request,
                gold=derive_features(history_read.inspect(source, selected, max_rows, bound)),
            )
            _body(projected, max_rows, max_bytes)
            parquet.preflight(projected["gold"], max_rows=max_rows, max_bytes=max_bytes)
            if len(encoded(projected)) > max_bytes:
                raise ValueError("OTC snapshot body byte budget exceeded")
        with catalog.connect(root, write=True, create=True) as db:
            head = _recover(root, db, max_rows, max_bytes, _fault)
            if projected is None:
                projected = dict(
                    request=request,
                    gold=derive_features(history_read.inspect(source, selected, max_rows, bound)),
                )
                _body(projected, max_rows, max_bytes)
                parquet.preflight(projected["gold"], max_rows=max_rows, max_bytes=max_bytes)
            if len(encoded(projected)) > max_bytes:
                raise ValueError("OTC snapshot body byte budget exceeded")
            if head is not None and head["body"] == projected:
                return _summary(db, head)
            rows = catalog.entries(db)
            if len(rows) >= catalog.MAX_GENERATIONS:
                raise ValueError("OTC snapshot generation budget exceeded")
            gid = str(uuid4())
            stage = root / "parquet/.staging" / gid
            stage.mkdir(mode=0o700)
            _write(stage / "owner.json", encoded(_owner(root, gid)))
            m = catalog.marker(root)
            generated = _stamp()
            files = parquet.write(stage, projected["gold"], max_rows=max_rows, max_bytes=max_bytes)
            manifest = dict(
                format=model.CONTRACT,
                catalog_id=m["catalog_id"],
                root_sha256=m["root_sha256"],
                generation_id=gid,
                ordinal=len(rows) + 1,
                previous_id=head["generation_id"] if head else None,
                generated_at=generated,
                request=request,
                body_sha256=digest(projected),
                files=files,
                schemas={n: parquet.fingerprint(n) for n in model.TABLES},
            )
            if len(encoded(manifest)) > model.METADATA_BYTES:
                raise ValueError("OTC snapshot manifest budget exceeded")
            _write(stage / "manifest.json", encoded(manifest))
            _sync(stage)
            _sync(stage.parent)
            _fault("staged")
            with catalog.transaction(root, db, _fault=_fault):
                db.execute(
                    "INSERT INTO generations VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (
                        gid,
                        len(rows) + 1,
                        manifest["previous_id"],
                        "COMMITTED",
                        generated,
                        None,
                        encoded(manifest).decode(),
                        digest(manifest),
                        encoded(projected).decode(),
                        digest(projected),
                    ),
                )
                _fault("before_commit")
            _fault("committed")
            record = catalog.get(db, gid, max_bytes=max_bytes)
            _finish(root, db, record, max_rows, max_bytes, _fault)
            return _summary(db, catalog.get(db, gid, max_bytes=max_bytes))


def read(
    root, *, approved_use, generation_id=None, max_rows=model.MAX_ROWS, max_bytes=model.MAX_BYTES
):
    require_approved_use(approved_use, operation="fixture")
    model.limits(max_rows, max_bytes)
    if generation_id is not None:
        identity(generation_id)
    with _source(root, approved_use, max_rows, max_bytes) as (root, _), catalog.connect(root) as db:
        db.execute("BEGIN")
        head = _head(root, db)
        if head is None:
            raise ValueError("OTC snapshot NOT_PUBLISHED")
        record = catalog.get(db, generation_id or head["generation_id"], max_bytes=max_bytes)
        if record["state"] != "PUBLISHED" and record["generation_id"] != head["generation_id"]:
            raise ValueError("OTC requested snapshot is not published")
        final = root / "parquet/snapshots" / record["generation_id"]
        _verify(root, record, final, max_rows, max_bytes)
        return _summary(db, record)


def recover(
    root,
    *,
    approved_use,
    max_rows=model.MAX_ROWS,
    max_bytes=model.MAX_BYTES,
    _fault=lambda point: None,
):
    with (
        _source(root, approved_use, max_rows, max_bytes) as (root, _),
        catalog.connect(root, write=True) as db,
    ):
        record = _recover(root, db, max_rows, max_bytes, _fault)
        if record is None:
            raise ValueError("OTC snapshot NOT_PUBLISHED")
        return _summary(db, record)
