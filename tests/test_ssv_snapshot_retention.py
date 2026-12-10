"""SSV-AC17: bounded active history, recoverable snapshot retirement and raw holds."""

import pytest
from test_postgres_primary import native_settings as native_settings
from test_ssv_gold_query import load as load
from test_ssv_parser import manifest as manifest
from test_ssv_publication import OPTIONS, publish, read

from market_data_pipeline.pipelines.finra_short_sale_volume import publication
from market_data_pipeline.pipelines.finra_short_sale_volume.io import operations_snapshot

__all__ = ["load", "manifest", "native_settings"]


def test_ac17_separate_history_allowance_keeps_per_generation_bounds(tmp_path, manifest, load):
    load()
    first = publish(tmp_path, manifest)
    load(values=[("SYN", "60", "0", "100")])
    second = publish(tmp_path, manifest)
    largest = max(sum(r["row_counts"].values()) for r in (first, second))
    total = sum(sum(r["row_counts"].values()) for r in (first, second))
    assert largest < total
    status, _, _ = operations_snapshot._publications(
        tmp_path, manifest, OPTIONS, largest, 128 * 1024**2, max_publication_rows=total
    )
    assert status["active_logical_rows"] == total
    assert status["max_publication_rows"] == total
    with pytest.raises(ValueError, match="budget"):
        operations_snapshot._publications(
            tmp_path,
            manifest,
            OPTIONS,
            largest - 1,
            128 * 1024**2,
            max_publication_rows=10_000_000,
        )


@pytest.mark.parametrize("value", [True, 0, 10_000_001, "10000000"])
def test_ac17_invalid_history_budget_refuses_before_store_read(tmp_path, manifest, value):
    with pytest.raises(ValueError, match="budget"):
        with operations_snapshot.read_snapshot(
            tmp_path / "absent", manifest, **OPTIONS, max_publication_rows=value
        ):
            pass
    assert not (tmp_path / "absent").exists()


def test_ac17_ten_million_history_allowance_on_empty_store(tmp_path, manifest):
    with operations_snapshot.read_snapshot(
        tmp_path / "absent", manifest, **OPTIONS, max_publication_rows=10_000_000
    ) as state:
        assert state["publication"]["status"] == "NOT_PUBLISHED"
    assert not (tmp_path / "absent").exists()


def history(root, manifest, load, count=3):
    generations = []
    for index in range(count):
        load(values=[("SYN", str(40 + index), "0", "100")])
        generations.append(publish(root, manifest))
    (root / ".acquire.lock").touch()
    return generations


def test_ac17_retire_oldest_preserves_current_raw_and_historical_read(tmp_path, manifest, load):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import catalog

    generations = history(tmp_path, manifest, load)
    oldest = generations[0]["generation_id"]
    before = publication.read(tmp_path, manifest, **OPTIONS, generation_id=oldest)
    current = read(tmp_path, manifest)
    raw = {
        str(p.relative_to(tmp_path)): p.read_bytes()
        for p in (tmp_path / "bronze").rglob("*")
        if p.is_file()
    }
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    assert [r["generation_id"] for r in planned["plan"]["candidates"]] == [oldest]
    assert planned["deletion_enabled"] is False
    assert (tmp_path / "parquet/snapshots" / oldest).is_dir()
    applied = retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert applied["retired_generations"] == [oldest]
    assert not (tmp_path / "parquet/snapshots" / oldest).exists()
    with catalog.connect(tmp_path, manifest, **OPTIONS) as db:
        assert db.execute("SELECT COUNT(*) FROM generations").fetchone()[0] == 3
        assert (
            db.execute(
                "SELECT COUNT(*) FROM snapshot_rows WHERE generation_id=?", (oldest,)
            ).fetchone()[0]
            == 0
        )
    assert read(tmp_path, manifest) == current
    assert publication.read(tmp_path, manifest, **OPTIONS, generation_id=oldest) == before
    assert all((tmp_path / p).read_bytes() == body for p, body in raw.items())
    assert retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)[
        "retired_generations"
    ] == [oldest]


@pytest.mark.parametrize("lock", [".acquire.lock", ".writer.lock", ".ingest.lock"])
def test_ac17_retention_busy_writer_refuses_without_mutation(tmp_path, manifest, load, lock):
    import fcntl

    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    history(tmp_path, manifest, load)
    before = {
        str(p.relative_to(tmp_path)): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
    }
    with (tmp_path / lock).open("rb") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ValueError, match="busy"):
            retention.plan(
                tmp_path,
                manifest,
                **OPTIONS,
                archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
            )
    assert {
        str(p.relative_to(tmp_path)): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
    } == before


def test_ac17_plan_holds_current_previous_and_explicit_pins(tmp_path, manifest, load):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    generations = history(tmp_path, manifest, load, count=4)
    before = {
        str(p.relative_to(tmp_path)): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
    }
    report = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
        pinned_generation_ids=[generations[0]["generation_id"]],
    )
    assert [r["generation_id"] for r in report["plan"]["candidates"]] == [
        generations[1]["generation_id"]
    ]
    assert {r["generation_id"] for r in report["held"]} == {
        r["generation_id"] for r in generations if r != generations[1]
    }
    assert {
        str(p.relative_to(tmp_path)): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
    } == before


@pytest.fixture(params=["sqlite", "postgres"])
def switch_backend(request, tmp_path, manifest):
    if request.param == "postgres":
        settings = request.getfixturevalue("native_settings")

        def migrate():
            from market_data_pipeline.pipelines.finra_short_sale_volume.io.postgres import migrate

            migrate(tmp_path, settings, manifest, **OPTIONS)

        return migrate
    return lambda: None


@pytest.mark.parametrize(
    "point",
    [
        "archive_fsynced",
        "archive_verified",
        "archive_installed",
        "retired_directory_synced",
        "receipt",
        "before_rows_commit",
        "rows_deleted",
        "file_deleted",
        "files_deleted",
    ],
)
def test_ac17_original_multi_candidate_plan_recovers_every_boundary(
    tmp_path, manifest, load, switch_backend, point
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    generations = history(tmp_path, manifest, load, count=4)
    switch_backend()
    current = read(tmp_path, manifest)
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )

    def fail(stage):
        if stage == point:
            raise OSError("invented retention interruption")

    with pytest.raises(OSError, match="invented"):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned, _fault=fail)
    assert read(tmp_path, manifest) == current
    if (tmp_path / "parquet/retired" / (generations[0]["generation_id"] + ".json")).exists():
        status, _, _ = operations_snapshot._publications(
            tmp_path, manifest, OPTIONS, 250000, 128 * 1024**2, max_publication_rows=10_000_000
        )
        assert status["archived_generations"] == 1
    result = retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert result["retired_generations"] == [r["generation_id"] for r in generations[:2]]
    assert read(tmp_path, manifest) == current
    for generation in generations:
        assert (
            publication.read(
                tmp_path, manifest, **OPTIONS, generation_id=generation["generation_id"]
            )["generation_id"]
            == generation["generation_id"]
        )
    status, _, _ = operations_snapshot._publications(
        tmp_path, manifest, OPTIONS, 250000, 128 * 1024**2, max_publication_rows=10_000_000
    )
    assert status["active_generations"] == status["archived_generations"] == 2
    assert status["retention_cleanup_pending"] == []


@pytest.mark.parametrize("damage", ["partial", "same_count"])
def test_ac17_archived_health_refuses_conflicting_residual_rows(
    tmp_path, manifest, load, switch_backend, damage
):
    import json

    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.data.capture import encoded
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import catalog

    generations = history(tmp_path, manifest, load)
    switch_backend()
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )

    def fail(stage):
        if stage == "receipt":
            raise OSError("invented interruption")

    with pytest.raises(OSError):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned, _fault=fail)
    with catalog.connect(tmp_path, manifest, **OPTIONS, writable=True) as db:
        row = db.execute(
            "SELECT table_name,row_number,body FROM snapshot_rows WHERE generation_id=? "
            "ORDER BY table_name,row_number LIMIT 1",
            (generations[0]["generation_id"],),
        ).fetchone()
        key = (generations[0]["generation_id"], row[0], row[1])
        if damage == "partial":
            db.execute(
                "DELETE FROM snapshot_rows WHERE generation_id=? AND table_name=? AND row_number=?",
                key,
            )
        else:
            body = json.loads(row[2])
            body["invented_damage"] = True
            db.execute(
                "UPDATE snapshot_rows SET body=? WHERE generation_id=? "
                "AND table_name=? AND row_number=?",
                (encoded(body).decode(), *key),
            )
    with pytest.raises(ValueError, match="residual"):
        operations_snapshot._publications(
            tmp_path, manifest, OPTIONS, 250000, 128 * 1024**2, max_publication_rows=10_000_000
        )
    with pytest.raises(ValueError, match="residual"):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)


@pytest.mark.parametrize("damage", ["archive_bytes", "archive_symlink", "unknown_receipt"])
def test_ac17_corrupt_or_unsafe_archives_refuse_without_repair(tmp_path, manifest, load, damage):
    import json

    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    generations = history(tmp_path, manifest, load)
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    receipt_path = tmp_path / "parquet/retired" / (generations[0]["generation_id"] + ".json")
    saved = json.loads(receipt_path.read_text())
    archive = next((tmp_path.parent / (tmp_path.name + "-archives")).rglob("*.zip"))
    if damage == "archive_bytes":
        with archive.open("ab") as stream:
            stream.write(b"invented corruption")
    elif damage == "archive_symlink":
        moved = archive.with_suffix(".moved")
        archive.rename(moved)
        archive.symlink_to(moved)
    else:
        (receipt_path.parent / "unknown.json").write_text("{}")
    with pytest.raises(ValueError):
        operations_snapshot._publications(
            tmp_path, manifest, OPTIONS, 250000, 128 * 1024**2, max_publication_rows=10_000_000
        )
    assert saved["generation_id"] == generations[0]["generation_id"]


def test_ac17_stale_plan_refuses_after_new_publication(tmp_path, manifest, load):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    history(tmp_path, manifest, load)
    archive = tmp_path.parent / (tmp_path.name + "-archives")
    planned = retention.plan(tmp_path, manifest, **OPTIONS, archive_directory=archive)
    load(values=[("SYN", "70", "0", "100")])
    publish(tmp_path, manifest)
    with pytest.raises(ValueError, match="stale"):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert not archive.exists()


@pytest.mark.parametrize("damage", ["identity_row", "catalog_marker"])
def test_ac17_native_missing_identity_is_not_repaired(
    tmp_path, manifest, load, native_settings, damage
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io.postgres import migrate
    from market_data_pipeline.shared.postgres import connect

    history(tmp_path, manifest, load)
    migrate(tmp_path, native_settings, manifest, **OPTIONS)
    archive = tmp_path.parent / (tmp_path.name + "-archives")
    planned = retention.plan(tmp_path, manifest, **OPTIONS, archive_directory=archive)
    if damage == "identity_row":
        with connect(native_settings) as db:
            db.execute("DELETE FROM publication_identity")
    else:
        (tmp_path / "parquet.json").unlink()
    with pytest.raises((ValueError, OSError)):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    with connect(native_settings, read_only=True) as db:
        assert db.execute("SELECT COUNT(*) FROM publication_identity").fetchone()[0] == (
            0 if damage == "identity_row" else 1
        )
    if damage == "catalog_marker":
        assert not (tmp_path / "parquet.json").exists()
    assert not archive.exists()


def test_ac17_actual_cli_plan_apply_and_archived_read(tmp_path):
    import json

    from test_ssv_cli import config_file, invoke
    from test_ssv_parser import FIXTURES

    cfg = config_file(tmp_path)
    generations = []
    for _ in range(3):
        result = invoke(
            cfg,
            "run",
            "--input",
            str(FIXTURES / "invented-valid.json"),
            "--receipt",
            str(FIXTURES / "invented-valid.receipt.json"),
        )
        assert result.returncode == 0, result.stderr
        result = invoke(cfg, "publish", "--trade-date", "2026-11-09", "--scope", "nyse_trf")
        assert result.returncode == 0, result.stderr
        generations.append(json.loads(result.stdout)["generation_id"])
    root = tmp_path / "local-store"
    (root / ".acquire.lock").touch()
    result = invoke(cfg, "snapshot-retention", "--archive-directory", str(tmp_path / "archives"))
    assert result.returncode == 0, result.stderr
    path = tmp_path / "retention-plan.json"
    path.write_text(result.stdout)
    assert json.loads(result.stdout)["deletion_enabled"] is False
    result = invoke(cfg, "snapshot-retention", "--apply", "--plan", str(path))
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["retired_generations"] == generations[:1]
    result = invoke(cfg, "published", "--generation-id", generations[0])
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["generation_id"] == generations[0]
    result = invoke(cfg, "snapshot-retention", "--apply")
    assert result.returncode == 2


def test_ac17_later_retention_sweep_preserves_prior_deletion_guard(
    tmp_path, manifest, load, monkeypatch
):
    from contextlib import contextmanager

    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import catalog

    original = history(tmp_path, manifest, load)
    archive = tmp_path.parent / (tmp_path.name + "-archives")
    first = retention.plan(tmp_path, manifest, **OPTIONS, archive_directory=archive)
    retention.apply(tmp_path, manifest, **OPTIONS, planned=first)
    load(values=[("SYN", "75", "0", "100")])
    publish(tmp_path, manifest)
    second = retention.plan(tmp_path, manifest, **OPTIONS, archive_directory=archive)
    statements = []
    connect = catalog.connect

    @contextmanager
    def traced(*args, **kwargs):
        with connect(*args, **kwargs) as db:
            db.set_trace_callback(statements.append)
            yield db

    monkeypatch.setattr(catalog, "connect", traced)
    retention.apply(tmp_path, manifest, **OPTIONS, planned=second)
    assert not any(q.startswith("DELETE") and original[0]["generation_id"] in q for q in statements)
    assert not (tmp_path / "parquet/snapshots" / original[1]["generation_id"]).exists()
    assert (
        publication.read(tmp_path, manifest, **OPTIONS, generation_id=original[0]["generation_id"])[
            "generation_id"
        ]
        == original[0]["generation_id"]
    )


def test_ac17_pending_cleanup_blocks_new_head_but_original_plan_recovers(tmp_path, manifest, load):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    history(tmp_path, manifest, load)
    current = read(tmp_path, manifest)
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )

    def fail(stage):
        if stage == "rows_deleted":
            raise OSError("invented cleanup interruption")

    with pytest.raises(OSError):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned, _fault=fail)
    load(values=[("SYN", "80", "0", "100")])
    with pytest.raises(ValueError, match="retention cleanup"):
        publish(tmp_path, manifest)
    assert read(tmp_path, manifest) == current
    retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert publish(tmp_path, manifest)["generation_id"] != current["generation_id"]


def test_ac17_first_retirement_fsyncs_directory_before_receipt_and_delete(
    tmp_path, manifest, load, monkeypatch
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import bronze

    history(tmp_path, manifest, load)
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    events = []
    sync = bronze._sync

    def tracked(path):
        events.append(("sync", str(path)))
        sync(path)

    monkeypatch.setattr(bronze, "_sync", tracked)
    retention.apply(
        tmp_path,
        manifest,
        **OPTIONS,
        planned=planned,
        _fault=lambda point: events.append(("phase", point)),
    )
    receipt = events.index(("phase", "receipt"))
    assert events.index(("sync", str(tmp_path / "parquet"))) < receipt
    assert events.index(("sync", str(tmp_path / "parquet/retired"))) < receipt
    assert (
        events.index(("phase", "archive_installed"))
        < receipt
        < events.index(("phase", "before_rows_commit"))
    )


@pytest.mark.parametrize("extra", [0, 1])
def test_ac17_ten_million_metadata_boundary_without_loading_excess_tables(
    tmp_path, monkeypatch, extra
):
    from contextlib import contextmanager
    from uuid import uuid4

    from market_data_pipeline.pipelines.finra_short_sale_volume.data.snapshot import FIELDS
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import catalog

    (tmp_path / "parquet").mkdir()
    records = {}
    previous = None
    for ordinal in range(1, 11):
        gid = str(uuid4())
        stats = {
            name: dict(
                rows=(1_000_000 + (extra if ordinal == 1 else 0)) if name == "silver" else 0,
                bytes=0,
                arrow_bytes=0,
            )
            for name in FIELDS
        }
        records[gid] = dict(
            generation_id=gid,
            ordinal=ordinal,
            previous_id=previous,
            state="PUBLISHED",
            published_at="2026-12-09T00:00:00Z",
            manifest={"files": stats},
        )
        previous = gid

    class Rows(list):
        def fetchone(self):
            return self[0] if self else None

        def fetchall(self):
            return list(self)

    class Database:
        def execute(self, query):
            if query == "BEGIN":
                return Rows()
            if "COUNT(*) FROM generations" in query:
                return Rows([(len(records),)])
            if "GROUP BY generation_id" in query:
                return Rows(
                    [(gid, r["manifest"]["files"]["silver"]["rows"]) for gid, r in records.items()]
                )
            return Rows([(gid,) for gid in records])

    @contextmanager
    def connected(*args, **kwargs):
        yield Database()

    calls = []

    def verify(*args):
        assert not extra, "over-budget generation tables were loaded"
        assert args[-2] == 2_000_000
        calls.append(args[2]["generation_id"])
        return {name: [] for name in FIELDS}

    monkeypatch.setattr(catalog, "connect", connected)
    monkeypatch.setattr(catalog, "get", lambda db, gid: records[gid])
    monkeypatch.setattr(publication, "_head", lambda *args: records[previous])
    monkeypatch.setattr(publication, "_verify", verify)
    if extra:
        with pytest.raises(ValueError, match="budget"):
            operations_snapshot._publications(
                tmp_path, None, {}, 2_000_000, 1024**3, max_publication_rows=10_000_000
            )
        assert calls == []
    else:
        status, _, _ = operations_snapshot._publications(
            tmp_path, None, {}, 2_000_000, 1024**3, max_publication_rows=10_000_000
        )
        assert status["active_logical_rows"] == 10_000_000 and len(calls) == 10


@pytest.mark.parametrize("value", [{}, {"schema_id": "invented"}])
def test_ac17_malformed_saved_plan_fails_without_mutation(tmp_path, manifest, load, value):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.data.capture import digest

    history(tmp_path, manifest, load)
    with pytest.raises(ValueError, match="plan"):
        retention.apply(
            tmp_path, manifest, **OPTIONS, planned={"plan": value, "plan_sha256": digest(value)}
        )
    assert not (tmp_path / "parquet/retired").exists()


@pytest.mark.parametrize("destination", ["child", "same", "ancestor"])
def test_ac17_relative_source_root_cannot_archive_within_its_tree(
    tmp_path, manifest, load, monkeypatch, destination
):
    from pathlib import Path

    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    history(tmp_path, manifest, load)
    monkeypatch.chdir(tmp_path.parent)
    root = Path(tmp_path.name)
    archive = {"child": root / "archives", "same": root, "ancestor": Path.cwd()}[destination]
    with pytest.raises(ValueError, match="outside"):
        retention.plan(root, manifest, **OPTIONS, archive_directory=archive)
    assert not (tmp_path / "archives").exists()


@pytest.mark.parametrize("point", ["receipt_linked", "receipt_committed"])
def test_ac17_retry_redurably_syncs_receipt_before_any_delete(
    tmp_path, manifest, load, switch_backend, monkeypatch, point
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import bronze

    history(tmp_path, manifest, load)
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    switch_backend()
    # Native migration binds new catalog metadata; create the matching plan after it.
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )

    def fail(stage):
        if stage == point:
            raise OSError("invented pre-sync interruption")

    with pytest.raises(OSError):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned, _fault=fail)
    events = []
    sync = bronze._sync

    def tracked(path):
        events.append(("sync", str(path)))
        sync(path)

    monkeypatch.setattr(bronze, "_sync", tracked)
    retention.apply(
        tmp_path,
        manifest,
        **OPTIONS,
        planned=planned,
        _fault=lambda stage: events.append(("phase", stage)),
    )
    boundary = events.index(("phase", "before_rows_commit"))
    assert events.index(("sync", str(tmp_path / "parquet"))) < boundary
    assert events.index(("sync", str(tmp_path / "parquet/retired"))) < boundary


@pytest.mark.parametrize("phase", ["receipt_linked", "receipt_committed"])
def test_ac17_hard_crash_receipt_stage_does_not_poison_inventory(tmp_path, manifest, load, phase):
    import json
    import os
    import subprocess
    import sys
    from pathlib import Path

    from market_data_pipeline.pipelines.finra_short_sale_volume import operations
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    history(tmp_path, manifest, load)
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    path = tmp_path.parent / (tmp_path.name + "-crash-plan.json")
    path.write_text(json.dumps(planned))
    repo = Path(__file__).resolve().parents[1]
    script = """import os,json,sys
from pathlib import Path
from market_data_pipeline.pipelines.finra_short_sale_volume import snapshot_retention
from market_data_pipeline.pipelines.finra_short_sale_volume.manifest import load_manifest
def fault(point):
    if point == sys.argv[3]: os._exit(73)
snapshot_retention.apply(Path(sys.argv[1]),load_manifest(Path(sys.argv[4])),approved_use=json.loads(sys.argv[5]),operation="fixture",planned=json.loads(Path(sys.argv[2]).read_text()),_fault=fault)
"""
    env = dict(os.environ, PYTHONPATH=str(repo / "src"))
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(tmp_path),
            str(path),
            phase,
            str(repo / "manifests/finra-short-sale-volume.yml"),
            json.dumps(OPTIONS["approved_use"]),
        ],
        env=env,
        cwd=repo,
        timeout=30,
        check=False,
    )
    assert result.returncode == 73
    stages = list((tmp_path / "parquet/.retirement-staging").iterdir())
    assert stages and all(p.suffix == ".tmp" for p in stages)
    assert all(p.suffix == ".json" for p in (tmp_path / "parquet/retired").iterdir())
    status, _, _ = operations_snapshot._publications(
        tmp_path, manifest, OPTIONS, 250000, 128 * 1024**2, max_publication_rows=10_000_000
    )
    assert status["retention_cleanup_pending"]
    retained = operations.retention_dry_run(tmp_path, manifest, **OPTIONS)
    assert any("PUBLICATION_RETIREMENT_STAGE_HOLD" in f["reasons"] for f in retained["files"])
    retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert read(tmp_path, manifest)["generation_id"] == planned["plan"]["head"]["generation_id"]


def test_ac17_failed_retired_parent_fsync_is_reestablished_on_retry(
    tmp_path, manifest, load, monkeypatch
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import bronze

    history(tmp_path, manifest, load)
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    sync = bronze._sync
    failed = False

    def fail_once(path):
        nonlocal failed
        if not failed and path == tmp_path / "parquet" and (path / "retired").exists():
            failed = True
            raise OSError("invented uncommitted directory edge")
        sync(path)

    monkeypatch.setattr(bronze, "_sync", fail_once)
    with pytest.raises(OSError):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert (tmp_path / "parquet/retired").is_dir()
    assert not list((tmp_path / "parquet/retired").iterdir())
    events = []

    def tracked(path):
        events.append(("sync", str(path)))
        sync(path)

    monkeypatch.setattr(bronze, "_sync", tracked)
    retention.apply(
        tmp_path,
        manifest,
        **OPTIONS,
        planned=planned,
        _fault=lambda point: events.append(("phase", point)),
    )
    installed = events.index(("phase", "archive_installed"))
    directory_synced = events.index(("phase", "retired_directory_synced"))
    assert ("sync", str(tmp_path / "parquet")) in events[installed:directory_synced]


def test_ac17_case_alias_cannot_hide_an_in_source_archive(tmp_path, manifest, load):
    import os

    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    history(tmp_path, manifest, load)
    alias = tmp_path.with_name(tmp_path.name.upper())
    if not alias.exists() or not os.path.samefile(alias, tmp_path):
        pytest.skip("filesystem is case-sensitive")
    with pytest.raises(ValueError, match="outside"):
        retention.plan(tmp_path, manifest, **OPTIONS, archive_directory=alias / "archives")


@pytest.mark.parametrize("budget", ["rows", "bytes"])
def test_ac17_archived_read_checks_caller_limits_before_extraction(
    tmp_path, manifest, load, monkeypatch, budget
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )

    generations = history(tmp_path, manifest, load)
    oldest = generations[0]
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert sum(oldest["row_counts"].values()) > 1

    def forbidden(*args, **kwargs):
        pytest.fail("over-budget archive extraction was attempted")

    monkeypatch.setattr(retention, "restored", forbidden)
    options = {"max_rows": 1} if budget == "rows" else {"max_rows": 2_000_000, "max_bytes": 1}
    with pytest.raises(ValueError, match="budget"):
        publication.read(
            tmp_path, manifest, **OPTIONS, generation_id=oldest["generation_id"], **options
        )


@pytest.mark.parametrize("mode", ["retry", "publication"])
def test_ac17_failed_snapshot_parent_fsync_is_reestablished(
    tmp_path, manifest, load, switch_backend, monkeypatch, mode
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import bronze, snapshot

    generations = history(tmp_path, manifest, load)
    switch_backend()
    planned = retention.plan(
        tmp_path,
        manifest,
        **OPTIONS,
        archive_directory=tmp_path.parent / (tmp_path.name + "-archives"),
    )
    parent = tmp_path / "parquet/snapshots"
    target = parent / generations[0]["generation_id"]
    sync = bronze._sync
    failed = False

    def fail_once(path):
        nonlocal failed
        if not failed and path == parent and not target.exists():
            failed = True
            raise OSError("invented failed rmdir durability")
        sync(path)

    monkeypatch.setattr(bronze, "_sync", fail_once)
    with pytest.raises(OSError):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert not target.exists()
    events = []

    def tracked(path):
        events.append(path)
        sync(path)

    monkeypatch.setattr(bronze, "_sync", tracked)
    if mode == "retry":
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
        assert parent in events
    else:
        load(values=[("SYN", "80", "0", "100")])
        collect = snapshot.collect

        def checked(*args, **kwargs):
            assert parent in events, "publication advanced before cleanup directory durability"
            return collect(*args, **kwargs)

        monkeypatch.setattr(snapshot, "collect", checked)
        publish(tmp_path, manifest)


def test_ac17_empty_retired_directory_remains_pending_until_original_retry(
    tmp_path, manifest, load, switch_backend, monkeypatch
):
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        snapshot_retention as retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import bronze

    generations = history(tmp_path, manifest, load, count=4)
    switch_backend()
    archive = tmp_path.parent / (tmp_path.name + "-archives")
    planned = retention.plan(tmp_path, manifest, **OPTIONS, archive_directory=archive)
    oldest = generations[0]["generation_id"]
    directory = tmp_path / "parquet/snapshots" / oldest
    deleted = 0

    def fail(point):
        nonlocal deleted
        if point == "file_deleted":
            deleted += 1
            if deleted == len(publication.FILES):
                raise OSError("invented interruption after final unlink")

    with pytest.raises(OSError):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=planned, _fault=fail)
    assert directory.is_dir() and not list(directory.iterdir())
    status, _, _ = operations_snapshot._publications(
        tmp_path, manifest, OPTIONS, 250000, 128 * 1024**2, max_publication_rows=10_000_000
    )
    assert status["retention_cleanup_pending"] == [oldest]
    with pytest.raises(ValueError, match="cleanup"):
        publish(tmp_path, manifest)
    later = retention.plan(tmp_path, manifest, **OPTIONS, archive_directory=archive, keep_last=3)
    with pytest.raises(ValueError, match="another plan"):
        retention.apply(tmp_path, manifest, **OPTIONS, planned=later)
    events = []
    sync = bronze._sync

    def tracked(path):
        events.append(path)
        sync(path)

    monkeypatch.setattr(bronze, "_sync", tracked)
    retention.apply(tmp_path, manifest, **OPTIONS, planned=planned)
    assert not directory.exists()
    assert directory.parent in events
    assert publish(tmp_path, manifest)["generation_id"] == generations[-1]["generation_id"]
