"""SSV-AC16 fixture conformance across source, isolated wheel and disposable PG.

No provider requests or operative config. The driver requires an empty work path;
worker subprocesses import the package selected by their own isolated interpreter.
"""

import argparse
import hashlib
import json
import socket
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
GRANT = dict(
    purpose="personal_noncommercial_internal_research",
    route="invented_fixture",
    authorization="pending",
    permission_reference=None,
    operations=["fixture"],
    credential_type=None,
)
OPTIONS = dict(approved_use=GRANT, operation="fixture")
SCOPES = ["nasdaq_carteret_trf", "nyse_trf"]
NOW = datetime(2026, 11, 13, 15, tzinfo=UTC)
VALUES = [
    ("0007.A", "12345678901234567890", "0", "12345678901234567891"),
    ("tSt/P-A", "40.125000", "0.000125", "100.500000"),
]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def files(root):
    return {
        str(p.relative_to(root)): [sha(p), p.stat().st_mtime_ns]
        for p in root.rglob("*")
        if p.is_file()
    }


def deny_network(*args, **kwargs):
    raise RuntimeError("provider network forbidden in SSV-T19 conformance")


def api():
    import market_data_pipeline
    from market_data_pipeline.pipelines.finra_short_sale_volume import (
        exports,
        operations,
        pipeline,
        publication,
        replay,
        research_export,
        snapshot_retention,
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.data.capture import digest
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import catalog, snapshot
    from market_data_pipeline.pipelines.finra_short_sale_volume.manifest import load_manifest

    socket.create_connection = deny_network
    return dict(
        market_data_pipeline=market_data_pipeline,
        exports=exports,
        operations=operations,
        pipeline=pipeline,
        publication=publication,
        replay=replay,
        research_export=research_export,
        snapshot_retention=snapshot_retention,
        digest=digest,
        catalog=catalog,
        snapshot=snapshot,
        load_manifest=load_manifest,
    )


def ingest(
    a, root, manifest, step, *, day="2026-11-09", facility="nyse_trf", values=VALUES, total=None
):
    selected = next(f for f in manifest.facilities if f.id == facility)
    rows = []
    for symbol, short, exempt, volume in values:
        body = json.dumps(
            dict(
                tradeReportDate=day,
                securitiesInformationProcessorSymbolIdentifier=symbol,
                shortParQuantity=short,
                shortExemptParQuantity=exempt,
                totalParQuantity=volume,
                marketCode=selected.market_code,
                reportingFacilityCode=selected.reporting_facility_code,
            )
        )
        for key, value in [
            ("shortParQuantity", short),
            ("shortExemptParQuantity", exempt),
            ("totalParQuantity", volume),
        ]:
            body = body.replace(
                json.dumps(key) + ": " + json.dumps(value), json.dumps(key) + ": " + value
            )
        rows.append(body)
    payload = ("[" + ",".join(rows) + "]").encode()
    limit = max(2, len(rows))
    receipt = dict(
        url="https://api.finra.org/data/group/otcMarket/name/regShoDaily",
        method="POST",
        request_data_version=1,
        request_payload={
            "limit": limit,
            "offset": 0,
            "compareFilters": [
                dict(compareType="EQUAL", fieldName="tradeReportDate", fieldValue=day),
                dict(compareType="EQUAL", fieldName="marketCode", fieldValue=selected.market_code),
            ],
        },
        http_status=200,
        headers={
            "Content-Type": "application/json",
            "Data-Version": "1",
            "Record-Total": str(len(rows) if total is None else total),
            "Record-Offset": "0",
            "Record-Limit": str(limit),
        },
        bytes=len(payload),
        sha256=hashlib.sha256(payload).hexdigest(),
    )
    return a["pipeline"].run(
        root, payload, manifest, receipt, **OPTIONS, clock=lambda: NOW + timedelta(seconds=step)
    )


def collect(a, root, manifest, day):
    return a["snapshot"].collect(root, manifest, **OPTIONS, trade_date=day, scopes=SCOPES)


def published(a, root, manifest, day, **options):
    return a["publication"].publish(
        root, manifest, **OPTIONS, trade_date=day, scopes=SCOPES, **options
    )


def selected(a, root, manifest, **options):
    return a["publication"].read(root, manifest, **OPTIONS, **options)


def frozen(a, root, manifest):
    with a["catalog"].connect(root, manifest, **OPTIONS) as db:
        return db.execute("SELECT COUNT(*) FROM snapshot_rows").fetchone()[0]


def objects(root, result):
    meta = json.loads(
        (root / "parquet/snapshots" / result["generation_id"] / "manifest.json").read_text()
    )
    found = {}
    for ref in meta["partitions"]:
        base = root / "parquet/partitions" / ref["trade_date"] / ref["facility_key"]
        bundle = base / "bundles" / (ref["bundle_id"] + ".json")
        assert bundle.stat().st_size <= 65536
        for name, item in json.loads(bundle.read_text())["files"].items():
            path = base / name / item["object_id"] / "data.parquet"
            found[(ref["trade_date"], ref["facility_key"], name)] = path
    return found


def build(a, root, manifest):
    steps, preserved = [], {}
    for step, (day, facility) in enumerate(
        [
            ("2026-11-06", "nyse_trf"),
            ("2026-11-09", "nasdaq_carteret_trf"),
            ("2026-11-06", "nasdaq_carteret_trf"),
            ("2026-11-09", "nyse_trf"),
        ]
    ):
        assert ingest(a, root, manifest, step, day=day, facility=facility)["status"] == "APPLIED"
    legacy = published(a, root, manifest, "2026-11-09", layout="legacy")
    baseline = frozen(a, root, manifest)

    def check(label, day, layout="daily_partitions"):
        expected = collect(a, root, manifest, day)["tables"]
        result = published(a, root, manifest, day, layout=layout)
        actual = selected(a, root, manifest)
        assert actual["tables"] == expected
        assert frozen(a, root, manifest) == baseline
        assert all(
            (root / path).is_file()
            and [sha(root / path), (root / path).stat().st_mtime_ns] == value
            for path, value in preserved.items()
        )
        steps.append(
            dict(
                label=label,
                generation_id=result["generation_id"],
                tables_sha256=a["digest"](actual["tables"]),
                row_counts=result["row_counts"],
            )
        )
        preserved.update(
            {
                str(p.relative_to(root)): [sha(p), p.stat().st_mtime_ns]
                for p in (root / "parquet/partitions").rglob("*")
                if p.is_file()
            }
        )
        return result

    old = selected(a, root, manifest)
    steps.append(
        dict(
            label="legacy",
            generation_id=legacy["generation_id"],
            tables_sha256=a["digest"](old["tables"]),
            row_counts=legacy["row_counts"],
        )
    )
    first = check("initial", "2026-11-09")
    assert selected(a, root, manifest)["tables"] == old["tables"]
    preserved.update(
        {
            str(p.relative_to(root)): [sha(p), p.stat().st_mtime_ns]
            for p in (root / "parquet/partitions").rglob("*")
            if p.is_file()
        }
    )
    before_objects = objects(root, first)
    ingest(a, root, manifest, 4)
    repeat = check("repeat", "2026-11-09")
    assert (
        objects(root, repeat)[("2026-11-09", "nyse_trf", "silver")]
        == before_objects[("2026-11-09", "nyse_trf", "silver")]
    )
    corrected = [VALUES[0], (VALUES[1][0], "50.125000", "0.000125", "100.500000")]
    ingest(a, root, manifest, 5, values=corrected)
    correction = check("correction", "2026-11-09")
    assert (
        objects(root, correction)[("2026-11-09", "nyse_trf", "silver")]
        != before_objects[("2026-11-09", "nyse_trf", "silver")]
    )
    for index, facility in enumerate(SCOPES, 6):
        ingest(a, root, manifest, index, day="2026-11-10", facility=facility)
    new = check("new_day", "2026-11-10")
    assert (
        objects(root, new)[("2026-11-09", "nyse_trf", "silver")]
        == objects(root, correction)[("2026-11-09", "nyse_trf", "silver")]
    )
    for index, (label, values, total) in enumerate(
        [
            ("correction_new_day", corrected, None),
            ("reversion", VALUES, None),
            ("removal", VALUES[:1], None),
            ("empty", [], None),
            ("partial", VALUES[:1], 2),
        ],
        8,
    ):
        outcome = ingest(a, root, manifest, index, day="2026-11-10", values=values, total=total)
        assert outcome["status"] == ("PARTIAL" if label == "partial" else "APPLIED")
        check(label, "2026-11-10")
    raw = files(root / "bronze")
    a["replay"].replay(
        root, root.parent / "replayed", manifest, **OPTIONS, clock=lambda: NOW + timedelta(hours=1)
    )
    assert (
        collect(a, root.parent / "replayed", manifest, "2026-11-10")["tables"]
        == collect(a, root, manifest, "2026-11-10")["tables"]
    )
    assert files(root / "bronze") == raw
    (root / ".acquire.lock").touch()
    plan = a["snapshot_retention"].plan(
        root, manifest, **OPTIONS, archive_directory=root.parent / "archives"
    )
    assert [v["generation_id"] for v in plan["plan"]["candidates"]] == [legacy["generation_id"]]
    a["snapshot_retention"].apply(root, manifest, **OPTIONS, planned=plan)
    assert frozen(a, root, manifest) == 0
    document = dict(
        steps=steps,
        raw=raw,
        immutable=preserved,
        frozen_rows_before_retirement=baseline,
        replay_tables_match=True,
    )
    (root.parent / "expected.json").write_text(json.dumps(document, indent=2) + "\n")
    return document


def read_all(a, root, manifest):
    expected = json.loads((root.parent / "expected.json").read_text())
    before = files(root)
    for step in expected["steps"]:
        result = selected(a, root, manifest, generation_id=step["generation_id"])
        assert a["digest"](result["tables"]) == step["tables_sha256"]
    assert files(root / "bronze") == expected["raw"]
    assert all(
        [sha(root / p), (root / p).stat().st_mtime_ns] == v
        for p, v in expected["immutable"].items()
    )
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import operations_snapshot

    status, _, _ = operations_snapshot._publications(
        root, manifest, OPTIONS, 250000, 128 * 1024**2, max_publication_rows=10000000
    )
    assert status["archived_generations"] == 1
    assert status["retention_cleanup_pending"] == []
    assert frozen(a, root, manifest) == 0
    assert files(root) == before
    return dict(
        generation_hashes={s["generation_id"]: s["tables_sha256"] for s in expected["steps"]},
        active_generations=status["active_generations"],
        archived_generations=1,
        raw_files=len(expected["raw"]),
        immutable_files=len(expected["immutable"]),
        read_only_files_unchanged=True,
    )


def export_all(a, root, manifest, destination):
    import csv

    import pyarrow.parquet as pq

    from market_data_pipeline.shared.exports import ExportSettings

    before = files(root)
    result = selected(a, root, manifest)
    tables, _ = a["exports"].tables(root, result, manifest, GRANT, "fixture")
    checks = {}
    for kind in ("parquet", "csv", "jsonl"):
        settings = ExportSettings(True, (destination / kind,), kind)
        delivered = a["exports"].after_run(
            result, settings, root=root, manifest=manifest, **OPTIONS
        )
        assert delivered["additional_exports"]["status"] == "SUCCESS"
        base = destination / kind / "finra-short-sale-volume"
        pointer = json.loads((base / "current.json").read_text())
        folder = base / pointer["generation"]
        # Read the manifest's own path list instead of assuming export filenames.
        meta = json.loads((folder / "manifest.json").read_text())
        for entry in meta["files"]:
            name = Path(entry["path"]).stem
            path = folder / entry["path"]
            if kind == "parquet":
                assert pq.read_table(path).equals(tables[name])
            else:
                expected = json.loads(
                    json.dumps(
                        tables[name].to_pylist(),
                        default=lambda v: v.isoformat() if hasattr(v, "isoformat") else str(v),
                    )
                )
                if kind == "jsonl":
                    actual = [json.loads(line) for line in path.read_text().splitlines()]
                else:
                    with path.open(newline="") as stream:
                        reader = csv.DictReader(stream)
                        assert reader.fieldnames == tables[name].column_names
                        rows = list(reader)
                    assert len(rows) == len(expected)
                    actual = []
                    for row, original in zip(rows, expected, strict=True):
                        decoded = {}
                        for field, value in row.items():
                            sample = original[field]
                            if value == "\\N":
                                decoded[field] = None
                            elif value.startswith("\\\\"):
                                decoded[field] = value[1:]
                            elif isinstance(sample, (dict, list, bool, int, float)):
                                decoded[field] = json.loads(value)
                            else:
                                decoded[field] = value
                        actual.append(decoded)
                assert actual == expected
        checks[kind] = {name: table.num_rows for name, table in tables.items()}
    output = destination / "research.json"
    a["research_export"].export(
        root, manifest, **OPTIONS, destination=output, output_use="invented_fixture", scopes=SCOPES
    )
    checks["research_sha256"] = sha(output)
    assert files(root) == before
    return checks


def native(a, root, manifest, config):
    from dataclasses import replace

    import psycopg
    import yaml
    from psycopg import sql

    from market_data_pipeline.pipelines.finra_short_sale_volume.io.postgres import migrate
    from market_data_pipeline.shared.postgres import Settings

    values = yaml.safe_load(config.read_text())["postgres"]
    assert values["host"] == "127.0.0.1" and values["database"] == "finra_t19_tests"
    assert values["schema"] == "t19_conformance_seed"
    settings = replace(
        Settings(**values),
        schema="t19_conformance_" + hashlib.sha256(str(root).encode()).hexdigest()[:12],
    )
    with psycopg.connect(settings.conninfo(), autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(settings.schema)))
    before = read_all(a, root, manifest)
    migrate(root, settings, manifest, **OPTIONS)
    assert read_all(a, root, manifest)["generation_hashes"] == before["generation_hashes"]
    changed = [VALUES[0], (VALUES[1][0], "50", "0", "100")]
    ingest(a, root, manifest, 20, day="2026-11-10", values=changed)

    def fault(point):
        if point == "committed":
            raise OSError("invented native commit-boundary interruption")

    try:
        published(a, root, manifest, "2026-11-10", _fault=fault)
    except OSError:
        pass
    else:
        raise AssertionError("native publication fault did not fire")
    ingest(
        a,
        root,
        manifest,
        21,
        day="2026-11-10",
        values=[VALUES[0], (VALUES[1][0], "70", "0", "100")],
    )
    a["publication"].recover(root, manifest, **OPTIONS)
    actual = selected(a, root, manifest)
    assert any(
        r["facility_id"] == "nyse_trf"
        and r["symbol_raw"] == VALUES[1][0]
        and r["short_volume"] == "50"
        for r in actual["tables"]["gold"]
    )
    assert frozen(a, root, manifest) == 0
    return dict(
        historical_generation_hashes=before["generation_hashes"],
        recovered_generation_id=actual["generation_id"],
        recovered_tables_sha256=a["digest"](actual["tables"]),
        snapshot_rows=0,
        frozen_recovery_ignored_newer_source=True,
    )


def worker(args):
    a = api()
    root = args.work / "source"
    manifest = a["load_manifest"](REPO / "manifests/finra-short-sale-volume.yml")
    if args.worker == "build":
        value = build(a, root, manifest)
        value = dict(
            generations=len(value["steps"]), replay_tables_match=value["replay_tables_match"]
        )
    elif args.worker == "read":
        value = read_all(a, root, manifest)
    elif args.worker == "export":
        value = export_all(a, root, manifest, args.work / args.label)
    elif args.worker == "native":
        value = native(a, root, manifest, args.postgres_config)
    elif args.worker == "native_publish":
        before = selected(a, root, manifest)
        expected = collect(a, root, manifest, "2026-11-10")["tables"]
        result = published(a, root, manifest, "2026-11-10")
        actual = selected(a, root, manifest)
        assert actual["tables"] == expected and result["publication_layout"] == "daily_partitions"
        assert frozen(a, root, manifest) == 0
        assert selected(a, root, manifest, generation_id=before["generation_id"]) == before
        value = dict(
            generation_id=result["generation_id"],
            tables_sha256=a["digest"](actual["tables"]),
            snapshot_rows=0,
        )
    else:
        value = a["digest"](selected(a, root, manifest)["tables"])
    print(
        json.dumps(
            dict(origin=str(Path(a["market_data_pipeline"].__file__).resolve()), result=value)
        )
    )


def main():
    if not __debug__:
        raise ValueError("conformance requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--wheel-python", type=Path)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--postgres-config", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--worker",
        choices=("build", "read", "export", "native", "native_read", "native_publish"),
        help=argparse.SUPPRESS,
    )
    parser.add_argument("--label", default="exports", help=argparse.SUPPRESS)
    args = parser.parse_args()
    args.work = args.work.resolve()
    if args.worker:
        worker(args)
        return
    if args.work.exists() and any(args.work.iterdir()):
        raise ValueError("conformance requires an empty work directory")
    if args.wheel_python is None:
        raise ValueError("--wheel-python is required for acceptance")
    args.work.mkdir(parents=True, exist_ok=True)

    def run(python, mode, label="exports"):
        command = [
            str(python.absolute()),
            "-I",
            str(Path(__file__).resolve()),
            "--worker",
            mode,
            "--work",
            str(args.work),
            "--label",
            label,
        ]
        if args.postgres_config:
            command += ["--postgres-config", str(args.postgres_config.resolve())]
        completed = subprocess.run(
            command, cwd=args.work, capture_output=True, text=True, check=False, timeout=120
        )
        if completed.returncode:
            raise RuntimeError(f"{mode} worker failed: {completed.stderr}")
        return json.loads(completed.stdout)

    results = dict(
        build=run(args.python, "build"),
        source=run(args.python, "read"),
        wheel=run(args.wheel_python, "read"),
    )
    assert results["source"]["result"] == results["wheel"]["result"]
    assert Path(results["source"]["origin"]).is_relative_to(REPO / "src")
    assert not Path(results["wheel"]["origin"]).is_relative_to(REPO)
    results["source_exports"] = run(args.python, "export", "source_exports")
    results["wheel_exports"] = run(args.wheel_python, "export", "wheel_exports")
    assert results["source_exports"]["result"] == results["wheel_exports"]["result"]
    if args.postgres_config:
        results["native"] = run(args.python, "native")
        recovered = run(args.wheel_python, "native_read")
        assert recovered["result"] == results["native"]["result"]["recovered_tables_sha256"]
        results["native_wheel"] = recovered
        results["wheel_native_publish"] = run(args.wheel_python, "native_publish")
        results["source_native_read"] = run(args.python, "native_read")
        assert (
            results["source_native_read"]["result"]
            == results["wheel_native_publish"]["result"]["tables_sha256"]
        )
    results["status"] = "PASS"
    text = json.dumps(results, indent=2) + "\n"
    if args.output:
        args.output.write_text(text)
    print(text, end="")


if __name__ == "__main__":
    main()
