"""OTC-AC10/C07: a single exact four-file generation and its crash boundaries."""

import hashlib
import json
from pathlib import Path

import pytest
from test_otc_bronze import USE
from test_otc_pipeline import PROFILES, partition, payload, run

from market_data_pipeline.pipelines.finra_otc_transparency import pipeline


def expected(root, profiles):
    return pipeline.gold_panel(root, partitions=[partition(p) for p in profiles], approved_use=USE)


def publish(root, profiles=PROFILES, **options):
    from market_data_pipeline.pipelines.finra_otc_transparency import publication

    return publication.publish(
        root, partitions=[partition(p) for p in profiles], approved_use=USE, **options
    )


def read(root, **options):
    from market_data_pipeline.pipelines.finra_otc_transparency import publication

    return publication.read(root, approved_use=USE, **options)


def recover(root, **options):
    from market_data_pipeline.pipelines.finra_otc_transparency import publication

    return publication.recover(root, approved_use=USE, **options)


def source_files(root):
    paths = [root / "otc.sqlite3", *list((root / "bronze").rglob("*"))]
    return {
        str(p.relative_to(root)): (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns)
        for p in paths
        if p.is_file()
    }


def test_ac10_six_partition_snapshot_is_exact_and_source_immutable(tmp_path):
    for p in PROFILES:
        run(tmp_path, p)
    before = source_files(tmp_path)
    gold = expected(tmp_path, PROFILES)
    result = publish(tmp_path)
    assert result["format"] == "finra-otc-snapshot/1"
    assert result["status"] == result["state"] == "PUBLISHED"
    assert result["recovery_required"] is False and result["published_at"]
    assert result["gold"] == gold
    assert read(tmp_path) == result == recover(tmp_path) == publish(tmp_path)
    assert source_files(tmp_path) == before
    folder = tmp_path / "parquet/snapshots" / result["generation_id"]
    assert {p.name for p in folder.iterdir()} == {
        "owner.json",
        "manifest.json",
        "participants.parquet",
        "populations.parquet",
        "combined.parquet",
        "coverage.parquet",
    }
    assert result["row_counts"]["coverage"] == 6
    pointer = json.loads((tmp_path / "parquet/current.json").read_text())
    assert pointer["generation_id"] == result["generation_id"]


@pytest.mark.parametrize(
    "phase",
    ["staged", "before_commit", "committed", "finalized", "pointer", "before_mark", "published"],
)
def test_ac10_each_failure_recovers_frozen_state_not_newer_source(tmp_path, phase):
    p = PROFILES[0]
    run(tmp_path, p)
    old = publish(tmp_path, [p])
    run(tmp_path, p, payload=payload(p).replace(b"12345678901234567890", b"50"))
    frozen = expected(tmp_path, [p])

    def fail(point):
        if point == phase:
            raise OSError("invented publication interruption")

    with pytest.raises(OSError):
        publish(tmp_path, [p], _fault=fail)
    visible = read(tmp_path)
    advanced = phase in {"pointer", "before_mark", "published"}
    assert visible["gold"] == (frozen if advanced else old["gold"])
    assert visible["recovery_required"] == (
        phase in {"committed", "finalized", "pointer", "before_mark"}
    )
    if phase in {"pointer", "before_mark"}:
        assert visible["status"] == "RECOVERY_REQUIRED" and visible["published_at"] is None
    run(tmp_path, p, payload=payload(p).replace(b"12345678901234567890", b"70"))
    restored = recover(tmp_path)
    assert restored["status"] == "PUBLISHED" and restored["recovery_required"] is False
    assert restored["gold"] == (old["gold"] if phase in {"staged", "before_commit"} else frozen)
    assert read(tmp_path, generation_id=old["generation_id"])["gold"] == old["gold"]


def test_ac10_partial_or_unavailable_selection_cannot_initialize_snapshots(tmp_path):
    run(tmp_path, PROFILES[0])
    with pytest.raises(ValueError, match="complete"):
        publish(tmp_path)
    assert not (tmp_path / "parquet").exists()
    publish(tmp_path, [PROFILES[0]])
    run(tmp_path, PROFILES[0], expected_rows=None)
    pointer = (tmp_path / "parquet/current.json").read_bytes()
    with pytest.raises(ValueError, match="complete"):
        publish(tmp_path, [PROFILES[0]])
    assert (tmp_path / "parquet/current.json").read_bytes() == pointer


def test_ac10_empty_scope_is_a_typed_complete_snapshot(tmp_path):
    p = PROFILES[0]
    run(tmp_path, p, payload=payload(p).splitlines()[0] + b"\n", expected_rows=0)
    value = publish(tmp_path, [p])
    assert value["status"] == "PUBLISHED"
    assert value["row_counts"] == dict(participants=0, populations=0, combined=0, coverage=1)
    assert read(tmp_path) == value


@pytest.mark.parametrize("damage", ["file", "manifest", "owner", "pointer", "extra", "symlink"])
def test_ac10_corrupt_generation_refuses_without_repair(tmp_path, damage):
    p = PROFILES[0]
    run(tmp_path, p)
    value = publish(tmp_path, [p])
    folder = tmp_path / "parquet/snapshots" / value["generation_id"]
    if damage == "file":
        (folder / "participants.parquet").write_bytes(b"broken")
    elif damage in {"manifest", "owner"}:
        (folder / (damage + ".json")).write_text("{}")
    elif damage == "pointer":
        (tmp_path / "parquet/current.json").write_text("{}")
    elif damage == "extra":
        (folder / "unknown.txt").write_text("do not delete")
    else:
        path = folder / "participants.parquet"
        path.rename(folder / "saved.parquet")
        path.symlink_to(folder / "saved.parquet")
    before = {
        str(f): f.read_bytes() for f in tmp_path.rglob("*") if f.is_file() and not f.is_symlink()
    }
    with pytest.raises(ValueError):
        read(tmp_path)
    assert all(f.read_bytes() == body for name, body in before.items() for f in [Path(name)])


def test_ac10_absent_snapshot_and_denied_grant_make_no_files(tmp_path):
    from market_data_pipeline.pipelines.finra_otc_transparency import publication

    root = tmp_path / "absent"
    with pytest.raises(ValueError):
        read(root)
    with pytest.raises(PermissionError):
        publication.read(root, approved_use=None)
    assert not root.exists()


def artifact_bytes(root):
    return {
        str(p.relative_to(root)): p.read_bytes()
        for p in (root / "parquet").rglob("*")
        if p.is_file() and not p.is_symlink()
    }


@pytest.mark.parametrize(
    "phase", ["catalog_before_begin", "catalog_before_commit", "catalog_committed"]
)
def test_ac10_abrupt_exit_preserves_owned_catalog_recovery(tmp_path, phase):
    import subprocess
    import sys

    p = PROFILES[0]
    run(tmp_path, p)
    old = publish(tmp_path, [p])
    run(tmp_path, p, payload=payload(p).replace(b"12345678901234567890", b"50"))
    frozen = expected(tmp_path, [p])
    worker = """
import os, sys
from market_data_pipeline.pipelines.finra_otc_transparency import publication
from market_data_pipeline.pipelines.finra_otc_transparency.cli import fixture_use
from market_data_pipeline.pipelines.finra_otc_transparency.catalog import select_partitions
from market_data_pipeline.pipelines.finra_otc_transparency.io import snapshot_catalog as c
original=c._database
def database(*a, **kw):
    db=original(*a, **kw)
    db.execute('PRAGMA cache_size=1')
    return db
c._database=database
def fault(point):
    if point==sys.argv[2]: os._exit(77)
parts=select_partitions([dict(
    reporting_week_start='2026-10-19', product='ATS_WEEKLY_DETAIL', tier='T1')])
publication.publish(sys.argv[1], partitions=parts, approved_use=fixture_use(), _fault=fault)
"""
    result = subprocess.run([sys.executable, "-c", worker, str(tmp_path), phase], check=False)
    assert result.returncode == 77
    assert (tmp_path / "parquet/transaction.json").is_file()
    if phase == "catalog_before_commit":
        journal = tmp_path / "parquet/catalog.sqlite-journal"
        assert journal.read_bytes()[:8] == bytes.fromhex("d9d505f920a163d7")
    before = artifact_bytes(tmp_path)
    with pytest.raises(ValueError, match="Recover"):
        read(tmp_path)
    assert artifact_bytes(tmp_path) == before
    run(tmp_path, p, payload=payload(p).replace(b"12345678901234567890", b"70"))
    restored = recover(tmp_path)
    assert restored["gold"] == (frozen if phase == "catalog_committed" else old["gold"])
    assert not (tmp_path / "parquet/transaction.json").exists()
    assert not (tmp_path / "parquet/catalog.sqlite-journal").exists()


@pytest.mark.parametrize("compatible", [False, True])
def test_ac10_borrowed_hot_journal_requires_guarded_logical_equivalence(tmp_path, compatible):
    import shutil
    import sqlite3
    import subprocess
    import sys
    from uuid import uuid4

    from market_data_pipeline.pipelines.finra_otc_transparency.io import snapshot_catalog as c
    from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import encoded

    run(tmp_path)
    old = publish(tmp_path, [PROFILES[0]])
    base = tmp_path / "parquet"
    with c.connect(tmp_path) as db:
        before_hash = c.fingerprint(db)
    borrowed = tmp_path / "borrowed.sqlite"
    shutil.copyfile(base / "catalog.sqlite", borrowed)
    if not compatible:
        with sqlite3.connect(borrowed) as db:
            db.execute("UPDATE generations SET published_at='2026-11-01T00:00:00.000000Z'")
    worker = """
import os, sqlite3, sys
c=sqlite3.connect(sys.argv[1])
c.execute('PRAGMA cache_size=1')
c.execute('PRAGMA synchronous=FULL')
c.execute('BEGIN IMMEDIATE')
c.execute("UPDATE generations SET body=body||?", ('x'*2000000,))
os._exit(78)
"""
    result = subprocess.run([sys.executable, "-c", worker, str(borrowed)], check=False)
    assert result.returncode == 78
    journal = borrowed.with_name(borrowed.name + "-journal")
    assert journal.read_bytes()[:8] == bytes.fromhex("d9d505f920a163d7")
    shutil.copyfile(borrowed, base / "catalog.sqlite")
    shutil.copyfile(journal, base / "catalog.sqlite-journal")
    guard = dict(
        format=c.GUARD,
        catalog_id=c.marker(tmp_path)["catalog_id"],
        operation_id=str(uuid4()),
        before_sha256=before_hash,
        after_sha256=None,
    )
    (base / "transaction.json").write_bytes(encoded(guard))
    before = artifact_bytes(tmp_path)
    if compatible:
        assert recover(tmp_path) == old
    else:
        with pytest.raises(ValueError, match="guard"):
            recover(tmp_path)
        assert artifact_bytes(tmp_path) == before


@pytest.mark.parametrize(
    "damage", ["identity", "schema", "journal_without_guard", "guard_hash", "wal"]
)
def test_ac10_foreign_catalog_and_malformed_recovery_are_immutable(tmp_path, damage):
    import sqlite3
    from uuid import uuid4

    from market_data_pipeline.pipelines.finra_otc_transparency.io import snapshot_catalog as c
    from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import encoded

    run(tmp_path)
    publish(tmp_path, [PROFILES[0]])
    base = tmp_path / "parquet"
    if damage == "identity":
        marker = c.marker(tmp_path)
        marker["catalog_id"] = str(uuid4())
        (base / "identity.json").write_bytes(encoded(marker))
    elif damage == "schema":
        with sqlite3.connect(base / "catalog.sqlite") as db:
            db.execute("CREATE TABLE foreign_table (value TEXT)")
    elif damage == "journal_without_guard":
        (base / "catalog.sqlite-journal").write_bytes(b"foreign")
    elif damage == "wal":
        (base / "catalog.sqlite-wal").write_bytes(b"foreign")
    else:
        guard = dict(
            format=c.GUARD,
            catalog_id=c.marker(tmp_path)["catalog_id"],
            operation_id=str(uuid4()),
            before_sha256=5,
            after_sha256=None,
        )
        (base / "transaction.json").write_bytes(encoded(guard))
    before = artifact_bytes(tmp_path)
    with pytest.raises(ValueError):
        recover(tmp_path)
    assert artifact_bytes(tmp_path) == before


def test_ac10_first_initialization_retry_validates_source_before_writes(tmp_path):
    from uuid import uuid4

    from market_data_pipeline.pipelines.finra_otc_transparency.io import snapshot_catalog as c
    from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import digest, encoded

    run(tmp_path, expected_rows=None)
    base = tmp_path / "parquet"
    base.mkdir()
    marker = dict(
        format=c.FORMAT,
        catalog_id=str(uuid4()),
        root_sha256=digest(str(tmp_path.resolve())),
        schema_sha256=digest(list(c.DDL)),
    )
    (base / "identity.json").write_bytes(encoded(marker))
    before = artifact_bytes(tmp_path)
    with pytest.raises(ValueError, match="complete"):
        publish(tmp_path, [PROFILES[0]])
    assert artifact_bytes(tmp_path) == before


def test_ac10_revisions_reversions_removals_and_cutoffs_are_immutable(tmp_path):
    from market_data_pipeline.pipelines.finra_otc_transparency import publication

    p = PROFILES[0]
    first = run(tmp_path, p)
    original = publish(tmp_path, [p])
    files = artifact_bytes(tmp_path)
    run(tmp_path, p, payload=payload(p).replace(b"12345678901234567890", b"50"))
    corrected = publish(tmp_path, [p])
    run(tmp_path, p)
    reverted = publish(tmp_path, [p])
    assert reverted["gold"] != original["gold"]  # capture membership/clock still differs
    short = b"\n".join(payload(p).splitlines()[:-1]) + b"\n"
    run(tmp_path, p, payload=short, expected_rows=2)
    removed = publish(tmp_path, [p])
    assert removed["row_counts"]["participants"] == 2
    pointer = (tmp_path / "parquet/current.json").read_bytes()
    for value in [original, corrected, reverted]:
        assert read(tmp_path, generation_id=value["generation_id"])["gold"] == value["gold"]
    assert (tmp_path / "parquet/current.json").read_bytes() == pointer
    historical = publication.publish(
        tmp_path,
        partitions=[partition(p)],
        approved_use=USE,
        as_of=first["captured_at"],
        as_of_sequence=first["capture_sequence"],
    )
    assert historical["gold"] == original["gold"]
    assert all(
        (tmp_path / name).read_bytes() == body
        for name, body in files.items()
        if "/snapshots/" in name
    )


@pytest.mark.parametrize(
    "case", ["lock", "row_budget", "byte_budget", "legacy", "parent_symlink", "copied_root"]
)
def test_ac10_safety_boundaries_refuse_without_artifact_writes(tmp_path, case):
    import fcntl
    import shutil
    import sqlite3

    root = tmp_path / "source"
    run(root)
    publish(root, [PROFILES[0]])
    options = {}
    lock = None
    if case == "lock":
        lock = (root / ".writer.lock").open("rb")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    elif case == "row_budget":
        options["max_rows"] = 1
    elif case == "byte_budget":
        options["max_bytes"] = 1
    elif case == "legacy":
        with sqlite3.connect(root / "otc.sqlite3") as db:
            db.execute("PRAGMA user_version=1")
    elif case == "parent_symlink":
        target = root / "parquet/snapshots"
        target.rename(tmp_path / "external")
        target.symlink_to(tmp_path / "external", target_is_directory=True)
    else:
        shutil.copytree(root, tmp_path / "copied")
        root = tmp_path / "copied"
    before = artifact_bytes(root)
    try:
        with pytest.raises(ValueError):
            read(root, **options)
    finally:
        if lock:
            lock.close()
    assert artifact_bytes(root) == before


def test_ac10_partial_owned_stage_is_cleanup_only_and_foreign_stage_is_held(tmp_path, monkeypatch):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet

    run(tmp_path)
    old = publish(tmp_path, [PROFILES[0]])
    run(tmp_path, payload=payload(PROFILES[0]).replace(b"12345678901234567890", b"50"))

    def fail(directory, *args, **kw):
        (directory / "participants.parquet").write_bytes(b"partial")
        raise OSError("partial typed file")

    monkeypatch.setattr(parquet, "write", fail)
    with pytest.raises(OSError):
        publish(tmp_path, [PROFILES[0]])
    (stage,) = (tmp_path / "parquet/.staging").iterdir()
    (stage / "foreign").write_text("held")
    before = artifact_bytes(tmp_path)
    with pytest.raises(ValueError):
        recover(tmp_path)
    assert artifact_bytes(tmp_path) == before
    (stage / "foreign").unlink()
    assert recover(tmp_path) == old
    assert not list((tmp_path / "parquet/.staging").iterdir())


def test_ac10_pending_recovery_rejects_destination_symlink_before_any_move(tmp_path):
    root = tmp_path / "source"
    external = tmp_path / "external"
    external.mkdir()
    run(root)

    def fail(point):
        if point == "committed":
            raise OSError("invented")

    with pytest.raises(OSError):
        publish(root, [PROFILES[0]], _fault=fail)
    (stage,) = (root / "parquet/.staging").iterdir()
    destination = root / "parquet/snapshots"
    destination.rmdir()
    destination.symlink_to(external, target_is_directory=True)
    before, source = artifact_bytes(root), source_files(root)
    with pytest.raises((ValueError, OSError)):
        recover(root)
    assert stage.is_dir()
    assert not list(external.iterdir())
    assert artifact_bytes(root) == before and source_files(root) == source


def test_ac10_typed_buffer_budget_refuses_before_initial_ownership(tmp_path):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet
    from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import encoded

    for p in PROFILES:
        run(tmp_path, p)
    gold = expected(tmp_path, PROFILES)
    request = dict(
        partitions=[p["partition"] for p in gold["partitions"]], as_of=None, as_of_sequence=None
    )
    budget = len(encoded(dict(request=request, gold=gold)))
    assert sum(t.nbytes for t in parquet.tables(gold).values()) > budget
    before = source_files(tmp_path)
    with pytest.raises(ValueError, match="Arrow byte budget"):
        publish(tmp_path, max_bytes=budget)
    assert not (tmp_path / "parquet").exists()
    assert source_files(tmp_path) == before


def test_ac10_physical_budget_refuses_before_initial_ownership(tmp_path):
    import io

    import pyarrow.parquet as pq

    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet
    from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import encoded

    p = PROFILES[0]
    run(tmp_path, p, payload=payload(p).splitlines()[0] + b"\n", expected_rows=0)
    gold = expected(tmp_path, [p])
    request = dict(
        partitions=[d["partition"] for d in gold["partitions"]], as_of=None, as_of_sequence=None
    )
    tables = parquet.tables(gold)
    budget = max(
        len(encoded(dict(request=request, gold=gold))), sum(t.nbytes for t in tables.values())
    )
    physical = 0
    for table in tables.values():
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression="zstd")
        physical += len(buffer.getvalue())
    assert physical > budget
    before = source_files(tmp_path)
    with pytest.raises(ValueError, match="Parquet byte budget"):
        publish(tmp_path, [p], max_bytes=budget)
    assert not (tmp_path / "parquet").exists()
    assert source_files(tmp_path) == before
