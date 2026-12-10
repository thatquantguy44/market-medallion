"""OTC-AC10 derivative SQLite journal; source authority is validated by its caller.

Hot rollback is first tested on a private copy against durable logical-state
fingerprints. No source warehouse tables or native identity are changed here.
"""

import hashlib
import json
import os
import re
import sqlite3
import stat
import tempfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

from market_data_pipeline.pipelines.finra_otc_transparency.data.snapshot import MAX_BYTES
from market_data_pipeline.pipelines.finra_otc_transparency.io.bronze import _read, _sync, _write
from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import (
    clock_text,
    digest,
    encoded,
    identity,
)

FORMAT = "finra-otc-snapshot-catalog/1"
GUARD = "finra-otc-catalog-transaction/1"
APPLICATION_ID = 0x4F544350
MAX_DB = 256 * 1024**2
MAX_GENERATIONS = 100
DDL = (
    "CREATE TABLE identity (singleton INTEGER PRIMARY KEY CHECK(singleton=1),"
    "body TEXT NOT NULL,sha256 TEXT NOT NULL)",
    "CREATE TABLE generations (generation_id TEXT PRIMARY KEY,"
    "ordinal INTEGER NOT NULL UNIQUE,"
    "previous_id TEXT REFERENCES generations(generation_id),"
    "state TEXT NOT NULL CHECK(state IN ('COMMITTED','PUBLISHED')),"
    "generated_at TEXT NOT NULL,published_at TEXT,manifest TEXT NOT NULL,"
    "manifest_sha256 TEXT NOT NULL,body TEXT NOT NULL,body_sha256 TEXT NOT NULL)",
)


def document(body, limit):
    try:
        if len(body.encode()) > limit:
            raise ValueError
        value = json.loads(body)
        if not isinstance(value, dict) or encoded(value).decode() != body:
            raise ValueError
        return value
    except (ValueError, TypeError, AttributeError, RecursionError):
        raise ValueError("OTC snapshot catalog document is invalid") from None


def directory(path, *, create=False):
    if path.is_symlink() or (path.exists() and not path.is_dir()):
        raise ValueError("OTC snapshot directory is unsafe")
    if create and not path.exists():
        path.mkdir(mode=0o700)
        _sync(path)
        _sync(path.parent)
    if not path.is_dir():
        raise ValueError("OTC snapshot directory is missing")
    return path


def _regular(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError("OTC snapshot file is unsafe or oversized")
    finally:
        os.close(fd)


def marker(root):
    value = document(_read(root / "parquet/identity.json", 65536).decode(), 65536)
    if (
        set(value) != {"format", "catalog_id", "root_sha256", "schema_sha256"}
        or value["format"] != FORMAT
        or value["root_sha256"] != digest(str(root.resolve()))
        or value["schema_sha256"] != digest(list(DDL))
    ):
        raise ValueError("OTC snapshot catalog identity differs")
    identity(value["catalog_id"])
    return value


def _database(path, *, write=False, immutable=False):
    db = sqlite3.connect(
        "file:"
        + quote(str(path), safe="/")
        + "?mode="
        + ("rw" if write else "ro")
        + ("&immutable=1" if immutable else ""),
        uri=True,
        isolation_level=None,
        timeout=5,
    )
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA foreign_keys=ON")
    if write:
        db.execute("PRAGMA synchronous=EXTRA")
        size = db.execute("PRAGMA page_size").fetchone()[0]
        db.execute(f"PRAGMA max_page_count={MAX_DB // size}")
    else:
        db.execute("PRAGMA query_only=ON")
    return db


def _validate(db, expected):
    schema = dict(
        db.execute(
            "SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'"
        )
    )
    if (
        schema != dict(zip(("identity", "generations"), DDL, strict=True))
        or db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
        or db.execute("PRAGMA user_version").fetchone()[0] != 1
    ):
        raise ValueError("OTC snapshot catalog schema differs")
    rows = db.execute("SELECT * FROM identity").fetchall()
    if (
        len(rows) != 1
        or rows[0]["singleton"] != 1
        or document(rows[0]["body"], 65536) != expected
        or rows[0]["sha256"] != digest(expected)
    ):
        raise ValueError("OTC snapshot catalog ownership differs")


def fingerprint(db):
    checksum = hashlib.sha256()
    for table, order in (("identity", "singleton"), ("generations", "ordinal")):
        for row in db.execute(f"SELECT * FROM {table} ORDER BY {order}"):
            checksum.update(encoded(list(row)) + b"\n")
    return checksum.hexdigest()


def _probe(root, expected):
    path = root / "parquet/catalog.sqlite"
    _regular(path, MAX_DB)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        header = os.read(fd, 100)
    finally:
        os.close(fd)
    if header[:16] != b"SQLite format 3\x00" or header[18:20] != b"\x01\x01":
        raise ValueError("OTC snapshot catalog is not rollback-journal SQLite")
    db = _database(path, immutable=True)
    try:
        _validate(db, expected)
    finally:
        db.close()


def _replace(path, value):
    temporary = path.parent / (".transaction-" + uuid4().hex + ".tmp")
    try:
        _write(temporary, encoded(value))
        os.replace(temporary, path)
        _sync(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _sha(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def _guard(root, expected):
    value = document(_read(root / "parquet/transaction.json", 65536).decode(), 65536)
    if (
        set(value) != {"format", "catalog_id", "operation_id", "before_sha256", "after_sha256"}
        or value["format"] != GUARD
        or value["catalog_id"] != expected["catalog_id"]
        or not _sha(value["before_sha256"])
        or (value["after_sha256"] is not None and not _sha(value["after_sha256"]))
    ):
        raise ValueError("OTC snapshot transaction guard differs")
    identity(value["operation_id"])
    return value


def _copy(source, destination, limit):
    _regular(source, limit)
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    total = 0
    with os.fdopen(fd, "rb") as incoming, destination.open("xb") as outgoing:
        while block := incoming.read(1024**2):
            total += len(block)
            if total > limit:
                raise ValueError("OTC catalog recovery copy exceeds budget")
            outgoing.write(block)


def _recovery_state(root, expected):
    base = root / "parquet"
    path = base / "catalog.sqlite"
    journal = base / "catalog.sqlite-journal"
    guard_path = base / "transaction.json"
    if not guard_path.exists() and not guard_path.is_symlink():
        if journal.exists() or journal.is_symlink():
            raise ValueError("OTC snapshot journal has no owned recovery guard")
        return None
    guard = _guard(root, expected)
    allowed = {guard["before_sha256"]}
    if guard["after_sha256"] is not None:
        allowed.add(guard["after_sha256"])
    if journal.exists() or journal.is_symlink():
        with tempfile.TemporaryDirectory(prefix="otc-catalog-recovery-") as stage:
            copy = Path(stage) / "catalog.sqlite"
            _copy(path, copy, MAX_DB)
            _copy(journal, copy.with_name(copy.name + "-journal"), MAX_DB + 16 * 1024**2)
            db = _database(copy, write=True)
            try:
                _validate(db, expected)
                result = fingerprint(db)
            finally:
                db.close()
    else:
        db = _database(path, immutable=True)
        try:
            result = fingerprint(db)
        finally:
            db.close()
    if result not in allowed:
        raise ValueError("OTC catalog recovered state differs from durable guard")
    return result


def _initialize(root, expected):
    base = root / "parquet"
    allowed = {"identity.json", ".staging", "snapshots"}
    private = []
    for p in base.iterdir():
        if p.name in allowed:
            if p.is_symlink():
                raise ValueError("OTC snapshot initialization path is unsafe")
            if p.name != "identity.json" and (not p.is_dir() or any(p.iterdir())):
                raise ValueError("OTC refuses initialization over snapshot artifacts")
        elif (
            re.fullmatch(
                r"\.catalog-init-"
                + re.escape(expected["catalog_id"])
                + r"-[0-9a-f]{32}\.sqlite(?:-journal)?",
                p.name,
            )
            and p.is_file()
            and not p.is_symlink()
        ):
            private.append(p)
        else:
            raise ValueError("OTC snapshot initialization has foreign artifacts")
    if len(private) > 10:
        raise ValueError("OTC snapshot initialization artifact budget exceeded")
    temporary = base / (".catalog-init-" + expected["catalog_id"] + "-" + uuid4().hex + ".sqlite")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    try:
        db = _database(temporary, write=True)
        try:
            db.execute("BEGIN IMMEDIATE")
            for statement in DDL:
                db.execute(statement)
            db.execute(
                "INSERT INTO identity VALUES (1,?,?)",
                (encoded(expected).decode(), digest(expected)),
            )
            db.execute(f"PRAGMA application_id={APPLICATION_ID}")
            db.execute("PRAGMA user_version=1")
            db.commit()
        finally:
            db.close()
        fd = os.open(temporary, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.link(temporary, base / "catalog.sqlite")
        _sync(base)
    finally:
        temporary.unlink(missing_ok=True)


@contextmanager
def connect(root, *, write=False, create=False):
    if create and not write:
        raise ValueError("OTC catalog initialization needs a writer")
    base = directory(root / "parquet", create=create)
    own = base / "identity.json"
    if not own.exists() and not own.is_symlink() and create:
        if any(base.iterdir()):
            raise ValueError("OTC refuses an unowned snapshot directory")
        value = dict(
            format=FORMAT,
            catalog_id=str(uuid4()),
            root_sha256=digest(str(root.resolve())),
            schema_sha256=digest(list(DDL)),
        )
        _write(own, encoded(value))
        _sync(base)
    expected = marker(root)
    path = base / "catalog.sqlite"
    if not path.exists() and not path.is_symlink() and create:
        _initialize(root, expected)
    for suffix in ("-wal", "-shm"):
        side = base / ("catalog.sqlite" + suffix)
        if side.exists() or side.is_symlink():
            raise ValueError("OTC snapshot WAL/shared memory is unsupported")
    _probe(root, expected)
    journal = base / "catalog.sqlite-journal"
    guard = base / "transaction.json"
    if not write and any(p.exists() or p.is_symlink() for p in (journal, guard)):
        raise ValueError("Recover the OTC snapshot catalog before reading")
    recovered = _recovery_state(root, expected) if write else None
    db = _database(path, write=write)
    try:
        _validate(db, expected)
        if recovered is not None:
            if fingerprint(db) != recovered:
                raise ValueError("OTC live catalog recovery differs from verified copy")
            for p in (journal, guard):
                if p.exists():
                    p.unlink()
            _sync(base)
        if create:
            directory(base / ".staging", create=True)
            directory(base / "snapshots", create=True)
        yield db
    except sqlite3.Error:
        raise ValueError("OTC snapshot catalog is unavailable or invalid") from None
    finally:
        db.close()


@contextmanager
def transaction(root, db, *, _fault=lambda point: None):
    before = fingerprint(db)
    path = root / "parquet/transaction.json"
    value = dict(
        format=GUARD,
        catalog_id=marker(root)["catalog_id"],
        operation_id=str(uuid4()),
        before_sha256=before,
        after_sha256=None,
    )
    if path.exists() or path.is_symlink():
        raise ValueError("OTC transaction guard is unresolved")
    _write(path, encoded(value))
    _sync(path.parent)
    try:
        _fault("catalog_before_begin")
        db.execute("BEGIN IMMEDIATE")
        yield
        value["after_sha256"] = fingerprint(db)
        _replace(path, value)
        _fault("catalog_before_commit")
        db.commit()
        fd = os.open(root / "parquet/catalog.sqlite", os.O_RDONLY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        _fault("catalog_committed")
        path.unlink()
        _sync(path.parent)
    except BaseException:
        if db.in_transaction:
            db.rollback()
        if fingerprint(db) == before and path.exists():
            path.unlink()
            _sync(path.parent)
        raise


def entries(db):
    rows = [
        dict(r)
        for r in db.execute(
            "SELECT generation_id,ordinal,previous_id,state,generated_at,published_at,"
            "manifest_sha256,body_sha256 FROM generations ORDER BY ordinal"
        )
    ]
    if len(rows) > MAX_GENERATIONS:
        raise ValueError("OTC snapshot generation budget exceeded")
    previous = None
    pending = False
    for ordinal, r in enumerate(rows, 1):
        identity(r["generation_id"])
        if (
            r["ordinal"] != ordinal
            or r["previous_id"] != previous
            or pending
            or r["state"] not in {"COMMITTED", "PUBLISHED"}
            or (r["state"] == "PUBLISHED") != (r["published_at"] is not None)
        ):
            raise ValueError("OTC snapshot catalog chain differs")
        clock_text(r["generated_at"])
        if r["published_at"] is not None:
            clock_text(r["published_at"])
        for k in ("manifest_sha256", "body_sha256"):
            if not _sha(r[k]):
                raise ValueError("OTC snapshot catalog hash differs")
        pending = r["state"] == "COMMITTED"
        previous = r["generation_id"]
    return rows


def get(db, generation_id, *, max_bytes=MAX_BYTES):
    identity(generation_id)
    row = db.execute("SELECT * FROM generations WHERE generation_id=?", (generation_id,)).fetchone()
    if row is None:
        raise ValueError("OTC snapshot generation is missing")
    value = dict(row)
    body = document(value["body"], max_bytes)
    manifest = document(value["manifest"], 1024**2)
    if digest(body) != value["body_sha256"] or digest(manifest) != value["manifest_sha256"]:
        raise ValueError("OTC frozen snapshot checksum differs")
    value.update(body=body, manifest=manifest)
    return value
