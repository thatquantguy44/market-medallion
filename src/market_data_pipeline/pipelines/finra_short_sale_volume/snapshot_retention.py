"""SSV-AC17: explicit archive-backed retirement of redundant legacy snapshots."""

import fcntl
import hashlib
import os
import stat
import tempfile
import zipfile
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from market_data_pipeline.pipelines.finra_short_sale_volume import publication
from market_data_pipeline.pipelines.finra_short_sale_volume.data.capture import digest, encoded
from market_data_pipeline.pipelines.finra_short_sale_volume.data.snapshot import FIELDS
from market_data_pipeline.pipelines.finra_short_sale_volume.io import bronze, catalog

FORMAT = "finra-ssv-snapshot-retirement/1"
PLAN = "finra-ssv-snapshot-retention-plan/1"
MAX_ROWS = 2_000_000
MAX_BYTES = 1024**3


def _safe(path):
    original = Path(path)
    if not original.is_absolute():
        original = Path.cwd() / original
    if any(item.is_symlink() for item in [*original.parents, original]):
        raise ValueError("FINRA retirement path is unsafe")
    path = Path(os.path.abspath(original))
    for item in [*reversed(path.parents), path]:
        if item.is_symlink() or (item.exists() and item != path and not item.is_dir()):
            raise ValueError("FINRA retirement path is unsafe")
    if path.exists() and not (path.is_dir() or path.is_file()):
        raise ValueError("FINRA retirement path is not regular")
    return path


def _directory(path, *, create=False):
    path = _safe(path)
    if not path.exists() and create:
        _directory(path.parent, create=True)
        path.mkdir(mode=0o700)
    if path.exists() and not path.is_dir():
        raise ValueError("FINRA retirement directory is unsafe")
    if create:
        bronze._sync(path)
        bronze._sync(path.parent)
    return path


def _overlaps(root, archive):
    if archive.is_relative_to(root) or root.is_relative_to(archive):
        return True
    # Also honor filesystem identity on case-insensitive filesystems or aliases.
    if any(p.exists() and os.path.samefile(root, p) for p in [archive, *archive.parents]):
        return True
    return archive.exists() and any(os.path.samefile(archive, p) for p in [root, *root.parents])


@contextmanager
def _locks(root, *, write=False):
    with ExitStack() as stack:
        for name in (".acquire.lock", ".writer.lock", ".ingest.lock"):
            path = _safe(root / name)
            if not path.is_file():
                raise ValueError("FINRA retirement requires existing regular writer locks")
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            stack.callback(os.close, fd)
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError("FINRA retirement lock is unsafe")
            try:
                fcntl.flock(fd, (fcntl.LOCK_EX if write else fcntl.LOCK_SH) | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ValueError("FINRA store is busy; retry snapshot retention later") from None
        yield


def _idle(root, manifest, shared):
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import operations_journal
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import warehouse as store
    from market_data_pipeline.pipelines.finra_short_sale_volume.io.operations_snapshot import (
        _archive,
    )

    kind = bronze._admit(
        manifest, shared["approved_use"], shared["operation"], {"fixture", "transform"}
    )
    runs = operations_journal.read(root, manifest, kind, max_runs=10000, max_events=50000)
    if any(r["status"] == "RUNNING" for r in runs):
        raise ValueError("FINRA retention requires terminal acquisition runs")
    receipts, _ = _archive(root, manifest, shared, 10000, MAX_BYTES, MAX_ROWS)
    with store.connect(root, manifest, **shared) as db:
        if db.execute("SELECT 1 FROM attempts WHERE status='STARTED' LIMIT 1").fetchone():
            raise ValueError("FINRA retention requires terminal source attempts")
        completed = {r[0] for r in db.execute("SELECT capture_id FROM captures")}
    if set(receipts) - completed:
        raise ValueError("FINRA retention requires resolved raw captures")


def _records(root, db):
    head = publication._head(root, db)
    if head is None or catalog.pending(db):
        raise ValueError("FINRA retention requires a published head with no pending generation")
    ids = db.execute("SELECT generation_id FROM generations ORDER BY ordinal").fetchall()
    if len(ids) > 1000:
        raise ValueError("FINRA retirement generation budget exceeded")
    records, previous = [], None
    for index, row in enumerate(ids, 1):
        record = catalog.get(db, row[0])
        if record["ordinal"] != index or record["previous_id"] != previous:
            raise ValueError("FINRA retirement publication chain differs")
        records.append(record)
        previous = record["generation_id"]
    retired = _directory(root / "parquet/retired")
    if retired.exists():
        known = {r["generation_id"] + ".json" for r in records}
        if any(p.name not in known or p.is_symlink() or not p.is_file() for p in retired.iterdir()):
            raise ValueError("FINRA unknown or unsafe retirement receipt")
    return head, records


def _report(root, db, archive_directory, keep_last, pins):
    if type(keep_last) is not int or not 2 <= keep_last <= 1000:
        raise ValueError("FINRA retention must keep at least two generations")
    pins = sorted({bronze._identity(p) for p in pins})
    archive = _safe(archive_directory)
    if _overlaps(root, archive):
        raise ValueError("FINRA snapshot archives must be outside the source root")
    if archive.exists() and not archive.is_dir():
        raise ValueError("FINRA snapshot archive directory is unsafe")
    head, records = _records(root, db)
    if set(pins) - {r["generation_id"] for r in records}:
        raise ValueError("FINRA retention pin is unknown")
    held, candidates, progress = [], [], []
    recent = {r["generation_id"] for r in records[-keep_last:]}
    for record in records:
        gid = record["generation_id"]
        reasons = []
        if gid in recent:
            reasons.append("CURRENT_OR_ROLLBACK_HOLD")
        if gid in pins:
            reasons.append("EXPLICIT_PIN")
        if record["manifest"].get("layout") is not None:
            reasons.append("DAILY_LAYOUT_HOLD")
        if reasons:
            held.append(dict(generation_id=gid, reasons=reasons))
            continue
        candidates.append({k: record[k] for k in ("generation_id", "ordinal", "manifest_sha256")})
        directory = _directory(root / "parquet/snapshots" / gid)
        files = list(directory.iterdir()) if directory.exists() else []
        if any(_safe(p).is_dir() for p in files):
            raise ValueError("FINRA snapshot contains unexpected directory")
        progress.append(
            dict(
                generation_id=gid,
                files=len(files),
                file_bytes=sum(p.stat().st_size for p in files),
                frozen_rows=db.execute(
                    "SELECT COUNT(*) FROM snapshot_rows WHERE generation_id=?", (gid,)
                ).fetchone()[0],
            )
        )
    stable = dict(
        schema_id=PLAN,
        catalog_id=bronze._json(root / "parquet/identity.json")["catalog_id"],
        root_sha256=digest(str(root.resolve())),
        head=publication._pointer(head),
        keep_last=keep_last,
        pins=pins,
        archive_directory=str(archive),
        candidates=candidates,
    )
    return dict(
        plan=stable,
        plan_sha256=digest(stable),
        candidates=progress,
        held=held,
        deletion_enabled=False,
    )


def plan(
    root,
    manifest,
    *,
    approved_use,
    operation,
    archive_directory,
    keep_last=2,
    pinned_generation_ids=(),
):
    root = _safe(publication._gate(root, manifest, approved_use, operation, MAX_ROWS, MAX_BYTES))
    shared = dict(approved_use=approved_use, operation=operation)
    with _locks(root):
        _idle(root, manifest, shared)
        with catalog.connect(root, manifest, **shared) as db:
            return _report(root, db, archive_directory, keep_last, pinned_generation_ids)


def _sha(path, maximum=MAX_BYTES + 2 * catalog.MAX_MANIFEST_BYTES):
    path = _safe(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("FINRA retirement artifact is not regular")
        h, size = hashlib.sha256(), 0
        for block in iter(lambda: stream.read(1024**2), b""):
            size += len(block)
            if size > maximum:
                raise ValueError("FINRA retirement artifact byte budget exceeded")
            h.update(block)
    return size, h.hexdigest()


def frozen_digest(db, record):
    counters = {name: 0 for name in FIELDS}
    hashes = {name: hashlib.sha256() for name in FIELDS}
    count, size = 0, 0
    for name, index, body in db.execute(
        "SELECT table_name,row_number,body FROM snapshot_rows WHERE generation_id=? "
        "ORDER BY table_name,row_number",
        (record["generation_id"],),
    ):
        count += 1
        size += len(body.encode())
        if count > MAX_ROWS or size > MAX_BYTES:
            raise ValueError("FINRA retirement frozen row/byte budget exceeded")
        if name not in counters or index != counters[name]:
            raise ValueError("FINRA retirement frozen membership differs")
        catalog.document(body, catalog.MAX_RECORD_BYTES)
        hashes[name].update(encoded([index, body]) + b"\n")
        counters[name] += 1
    return {name: dict(rows=counters[name], sha256=hashes[name].hexdigest()) for name in FIELDS}


def _sizes(root, record):
    return {
        "owner.json": len(encoded(publication._owner(root, record["generation_id"]))),
        "manifest.json": len(encoded(record["manifest"])),
        **{
            name + ".parquet": value["bytes"] for name, value in record["manifest"]["files"].items()
        },
    }


def _envelope(root, record, path):
    try:
        with zipfile.ZipFile(_safe(path)) as archive:
            members = archive.infolist()
            sizes = _sizes(root, record)
            if (
                len(members) != len(sizes)
                or {m.filename for m in members} != set(sizes)
                or archive.comment
            ):
                raise ValueError("FINRA retirement archive membership differs")
            for member in members:
                mode = stat.S_IFMT(member.external_attr >> 16)
                if (
                    member.is_dir()
                    or member.file_size != sizes[member.filename]
                    or member.flag_bits & 1
                    or mode not in (0, stat.S_IFREG)
                    or member.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
                ):
                    raise ValueError("FINRA retirement archive envelope differs")
            for name, expected in (
                ("owner.json", publication._owner(root, record["generation_id"])),
                ("manifest.json", record["manifest"]),
            ):
                if archive.read(name) != encoded(expected):
                    raise ValueError("FINRA retirement archive identity differs")
    except (OSError, zipfile.BadZipFile, KeyError, RuntimeError):
        raise ValueError("FINRA retirement archive is missing or corrupt") from None


@contextmanager
def restored(root, record, path):
    _envelope(root, record, path)
    with tempfile.TemporaryDirectory(prefix="finra-snapshot-read-") as temporary:
        directory = Path(temporary)
        with zipfile.ZipFile(path) as archive:
            for member in archive.infolist():
                with (
                    archive.open(member) as source,
                    (directory / member.filename).open("xb") as destination,
                ):
                    remaining = member.file_size
                    while remaining:
                        block = source.read(min(1024**2, remaining))
                        if not block:
                            raise ValueError("FINRA retirement archive was truncated")
                        destination.write(block)
                        remaining -= len(block)
                    if source.read(1):
                        raise ValueError("FINRA retirement archive size differs")
        yield directory


def _receipt(root, db, record):
    directory = _directory(root / "parquet/retired")
    path = directory / (record["generation_id"] + ".json")
    if not path.exists() and not path.is_symlink():
        return None
    value = catalog.document(bronze._read(path, catalog.MAX_MANIFEST_BYTES).decode())
    expected = {
        "schema_id",
        "catalog_id",
        "generation_id",
        "manifest_sha256",
        "archive_directory",
        "archive_sha256",
        "archive_bytes",
        "frozen",
        "plan_sha256",
        "retired_at",
        "head",
        "keep_last",
    }
    if (
        set(value) != expected
        or value["schema_id"] != FORMAT
        or value["catalog_id"] != bronze._json(root / "parquet/identity.json")["catalog_id"]
        or any(value[k] != record[k] for k in ("generation_id", "manifest_sha256"))
        or record["state"] != "PUBLISHED"
        or record["manifest"].get("layout") is not None
    ):
        raise ValueError("FINRA retirement receipt identity differs")
    bronze._clock_text(value["retired_at"])
    for field in ("plan_sha256", "archive_sha256", "manifest_sha256"):
        checksum = value[field]
        if (
            type(checksum) is not str
            or len(checksum) != 64
            or any(c not in "0123456789abcdef" for c in checksum)
        ):
            raise ValueError("FINRA retirement checksum field is invalid")
    head = catalog.get(db, bronze._identity(value["head"]["generation_id"]))
    keep = value["keep_last"]
    if (
        head is None
        or value["head"] != publication._pointer(head)
        or type(keep) is not int
        or keep < 2
        or record["ordinal"] > head["ordinal"] - keep
        or bronze._json(root / "parquet/current.json")["generation_id"] == record["generation_id"]
    ):
        raise ValueError("FINRA retirement receipt attempts to retire a protected generation")
    if set(value["frozen"]) != set(FIELDS):
        raise ValueError("FINRA retirement frozen digest shape differs")
    for name, item in value["frozen"].items():
        if (
            set(item) != {"rows", "sha256"}
            or type(item["rows"]) is not int
            or item["rows"] != record["manifest"]["files"][name]["rows"]
            or len(item["sha256"]) != 64
            or any(c not in "0123456789abcdef" for c in item["sha256"])
        ):
            raise ValueError("FINRA retirement frozen digest differs")
    archive = _safe(value["archive_directory"])
    if _overlaps(root, archive):
        raise ValueError("FINRA retirement archive path overlaps its source")
    archive = archive / value["catalog_id"] / (record["generation_id"] + ".zip")
    if _sha(archive) != (value["archive_bytes"], value["archive_sha256"]):
        raise ValueError("FINRA retirement archive checksum differs")
    _envelope(root, record, archive)
    frozen = frozen_digest(db, record)
    if any(v["rows"] for v in frozen.values()) and frozen != value["frozen"]:
        raise ValueError("FINRA retirement residual frozen rows differ")
    return value


def receipt(root, db, record):
    try:
        return _receipt(_safe(root), db, record)
    except (KeyError, TypeError, UnicodeError, RecursionError, OSError):
        raise ValueError("FINRA retirement receipt or archive is invalid") from None


def _remaining(root, record):
    directory = _directory(root / "parquet/snapshots" / record["generation_id"])
    if not directory.exists():
        return []
    paths = list(directory.iterdir())
    if not {p.name for p in paths} <= publication.FILES:
        raise ValueError("FINRA retired snapshot has unexpected files")
    for path in paths:
        if path.name == "owner.json":
            expected = hashlib.sha256(
                encoded(publication._owner(root, record["generation_id"]))
            ).hexdigest()
        elif path.name == "manifest.json":
            expected = record["manifest_sha256"]
        else:
            expected = record["manifest"]["files"][path.stem]["file_sha256"]
        if _sha(path)[1] != expected:
            raise ValueError("FINRA retired snapshot remaining file differs")
    return sorted(paths)


def cleanup_pending(root, record, frozen_rows):
    # An empty generation directory still needs rmdir and parent fsync under
    # the original saved plan; an empty file list does not prove completion.
    _remaining(root, record)
    return bool(frozen_rows or (root / "parquet/snapshots" / record["generation_id"]).exists())


def _install(root, db, record, stable, plan_sha, fault):
    gid = record["generation_id"]
    source = root / "parquet/snapshots" / gid
    publication._verify(root, db, record, source, MAX_ROWS, MAX_BYTES)
    frozen = frozen_digest(db, record)
    parent = _directory(Path(stable["archive_directory"]) / stable["catalog_id"], create=True)
    final = parent / (gid + ".zip")
    if not final.exists() and not final.is_symlink():
        temporary = parent / (".archive-" + uuid4().hex + ".tmp")
        try:
            with temporary.open("xb") as stream:
                with zipfile.ZipFile(
                    stream, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6
                ) as archive:
                    for name in sorted(publication.FILES):
                        archive.write(_safe(source / name), arcname=name)
                stream.flush()
                os.fsync(stream.fileno())
            fault("archive_fsynced")
            with restored(root, record, temporary) as directory:
                publication._verify(root, db, record, directory, MAX_ROWS, MAX_BYTES)
            fault("archive_verified")
            os.link(temporary, final)
            bronze._sync(parent)
        finally:
            temporary.unlink(missing_ok=True)
    # Includes installed-before-receipt orphans: verify, reuse, never overwrite.
    with restored(root, record, final) as directory:
        publication._verify(root, db, record, directory, MAX_ROWS, MAX_BYTES)
    size, checksum = _sha(final)
    bronze._sync(parent)
    fault("archive_installed")
    retired = _directory(root / "parquet/retired", create=True)
    fault("retired_directory_synced")
    value = dict(
        schema_id=FORMAT,
        catalog_id=stable["catalog_id"],
        generation_id=gid,
        manifest_sha256=record["manifest_sha256"],
        archive_directory=stable["archive_directory"],
        archive_sha256=checksum,
        archive_bytes=size,
        frozen=frozen,
        plan_sha256=plan_sha,
        retired_at=bronze._clock(datetime.now(UTC)),
        head=stable["head"],
        keep_last=stable["keep_last"],
    )
    _write_receipt(root, retired / (gid + ".json"), value, fault)
    fault("receipt")
    return receipt(root, db, record)


def apply(root, manifest, *, approved_use, operation, planned, _fault=lambda point: None):
    root = _safe(publication._gate(root, manifest, approved_use, operation, MAX_ROWS, MAX_BYTES))
    shared = dict(approved_use=approved_use, operation=operation)
    if (
        not isinstance(planned, dict)
        or not isinstance(planned.get("plan"), dict)
        or planned.get("plan_sha256") != digest(planned["plan"])
    ):
        raise ValueError("FINRA saved retention plan checksum differs")
    stable = planned["plan"]
    required = {
        "schema_id",
        "catalog_id",
        "root_sha256",
        "head",
        "keep_last",
        "pins",
        "archive_directory",
        "candidates",
    }
    if (
        set(stable) != required
        or stable["schema_id"] != PLAN
        or not isinstance(stable["pins"], list)
        or not isinstance(stable["archive_directory"], str)
    ):
        raise ValueError("FINRA saved retention plan fields are invalid")
    with _locks(root, write=True):
        _idle(root, manifest, shared)
        with catalog.connect(root, manifest, **shared, writable=True) as db:
            current = _report(
                root, db, stable["archive_directory"], stable["keep_last"], stable["pins"]
            )
            if current["plan"] != stable:
                raise ValueError("FINRA saved retention plan is stale")
            # Verify rollback/current artifacts before the first retirement mutation.
            for item in current["held"]:
                record = catalog.get(db, item["generation_id"])
                publication._verify(
                    root,
                    db,
                    record,
                    root / "parquet/snapshots" / item["generation_id"],
                    MAX_ROWS,
                    MAX_BYTES,
                )
            retired = []
            for item in stable["candidates"]:
                record = catalog.get(db, item["generation_id"])
                saved = receipt(root, db, record)
                if saved is None:
                    saved = _install(root, db, record, stable, current["plan_sha256"], _fault)
                if saved["plan_sha256"] != current["plan_sha256"]:
                    residual = db.execute(
                        "SELECT COUNT(*) FROM snapshot_rows WHERE generation_id=?",
                        (record["generation_id"],),
                    ).fetchone()[0]
                    if cleanup_pending(root, record, residual):
                        raise ValueError("FINRA retirement receipt belongs to another plan")
                    # Verified completed archive: read-only skip. A different plan
                    # never authorizes SQL DELETE or unlink for this generation.
                    retired.append(record["generation_id"])
                    continue
                paths = _remaining(root, record)
                _durable_commit(root, record, saved)
                _fault("durable_before_delete")
                db.execute("BEGIN IMMEDIATE")
                try:
                    db.execute(
                        "DELETE FROM snapshot_rows WHERE generation_id=?",
                        (record["generation_id"],),
                    )
                    _fault("before_rows_commit")
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
                _fault("rows_deleted")
                directory = root / "parquet/snapshots" / record["generation_id"]
                for path in paths:
                    path.unlink()
                    _fault("file_deleted")
                if directory.exists():
                    directory.rmdir()
                # A previous rmdir may be visible after a failed parent fsync.
                # Persist absence on every retry, including an already absent path.
                bronze._sync(directory.parent)
                _fault("files_deleted")
                retired.append(record["generation_id"])
            return dict(
                schema_id=FORMAT,
                retired_generations=retired,
                kept_generations=[r["generation_id"] for r in current["held"]],
                plan_sha256=current["plan_sha256"],
                deletion_enabled=True,
            )


def receipt_ids(root, records):
    directory = _directory(root / "parquet/retired")
    if not directory.exists():
        return set()
    known = {r["generation_id"] + ".json" for r in records}
    found = set()
    for path in directory.iterdir():
        if path.name not in known or path.is_symlink() or not path.is_file():
            raise ValueError("FINRA unknown or unsafe retirement receipt")
        found.add(path.stem)
    return found


def logical_rows(record):
    stats = record["manifest"]["files"]
    if set(stats) != set(FIELDS) or any(
        type(v[k]) is not int or v[k] < 0
        for v in stats.values()
        for k in ("rows", "bytes", "arrow_bytes")
    ):
        raise ValueError("FINRA publication aggregate counters differ")
    return sum(v["rows"] for v in stats.values())


def require_completed_cleanup(root, db):
    """Keep saved-plan head identity stable until a committed cleanup finishes."""
    ids = db.execute("SELECT generation_id FROM generations ORDER BY ordinal").fetchall()
    if len(ids) > 1000:
        raise ValueError("FINRA retirement generation budget exceeded")
    records = [catalog.get(db, row[0]) for row in ids]
    retired = receipt_ids(root, records)
    for record in records:
        if record["generation_id"] not in retired:
            continue
        receipt(root, db, record)
        count = db.execute(
            "SELECT COUNT(*) FROM snapshot_rows WHERE generation_id=?", (record["generation_id"],)
        ).fetchone()[0]
        if cleanup_pending(root, record, count):
            raise ValueError("Finish FINRA snapshot retention cleanup before another publication")
    if retired:
        # Establish cleanup durability before a new head can make its plan stale.
        bronze._sync(root / "parquet/snapshots")


def _write_receipt(root, target, value, fault):
    # Staging stays outside the strict canonical receipt inventory. A hard crash
    # may leave a held stage file, but never an ambiguous entry in retired/.
    staging = _directory(root / "parquet/.retirement-staging", create=True)
    temporary = staging / ("receipt-" + value["generation_id"] + "-" + uuid4().hex + ".tmp")
    try:
        bronze._write(temporary, encoded(value))
        fault("receipt_staged")
        os.link(temporary, target)
        fault("receipt_linked")
        bronze._sync(target.parent)
        fault("receipt_committed")
    finally:
        temporary.unlink(missing_ok=True)
        bronze._sync(staging)


def _sync_file(path):
    fd = os.open(_safe(path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("FINRA retirement commit artifact is unsafe")
        os.fsync(fd)
    finally:
        os.close(fd)


def _sync_chain(directory, anchor):
    directory, anchor = _safe(directory), _safe(anchor)
    if not directory.is_relative_to(anchor):
        raise ValueError("FINRA retirement durability path differs")
    while True:
        if not directory.is_dir():
            raise ValueError("FINRA retirement commit directory is missing")
        bronze._sync(directory)
        if directory == anchor:
            return
        directory = directory.parent


def _durable_commit(root, record, saved):
    # Visibility after a failed fsync is not proof of a durable commit. Re-sync
    # files and every created directory edge on all destructive continuations.
    archive = (
        Path(saved["archive_directory"]) / saved["catalog_id"] / (record["generation_id"] + ".zip")
    )
    _sync_file(archive)
    _sync_chain(archive.parent, Path(os.path.commonpath((root, archive.parent))))
    path = root / "parquet/retired" / (record["generation_id"] + ".json")
    _sync_file(path)
    _sync_chain(path.parent, root)
