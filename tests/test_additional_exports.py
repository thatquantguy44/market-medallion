"""EXP-AC01/02/03: opt-in configuration, exact interchange and atomic fan-out."""

import base64
import csv
import hashlib
import json
from datetime import UTC, date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from market_data_pipeline.shared.exports import deliver, load_exports, parse_exports


def settings(tmp_path, **kw):
    return parse_exports(
        {"enabled": True, "directories": ["first", "second"], **kw}, base_dir=tmp_path
    )


def sample():
    return pa.Table.from_pylist(
        [
            {
                "symbol": "Café",
                "quantity": Decimal("12345678901234567890123456789012345678"),
                "ratio": '{"numerator":"1","denominator":"3"}',
                "blank": "",
                "nullable": None,
                "literal": "\\N",
                "date": date(2026, 12, 2),
                "clock": datetime(2026, 12, 2, tzinfo=UTC),
            },
        ],
        schema=pa.schema(
            [
                ("symbol", pa.string()),
                ("quantity", pa.decimal128(38, 0)),
                ("ratio", pa.string()),
                ("blank", pa.string()),
                ("nullable", pa.string()),
                ("literal", pa.string()),
                ("date", pa.date32()),
                ("clock", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )


def selected(directory, pipeline="demo"):
    folder = directory / pipeline
    pointer = json.loads((folder / "current.json").read_text())
    generation = folder / pointer["generation"]
    manifest = json.loads((generation / "manifest.json").read_text())
    assert (
        hashlib.sha256((generation / "manifest.json").read_bytes()).hexdigest()
        == pointer["manifest_sha256"]
    )
    return generation, manifest


def test_missing_exports_are_disabled_and_do_not_load_or_create(tmp_path):
    original = {"status": "SUCCEEDED", "run_id": "unchanged"}

    def forbidden():
        raise AssertionError("disabled export read source")

    value = deliver(
        original,
        parse_exports({}, base_dir=tmp_path),
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=forbidden,
    )
    assert value is original and list(tmp_path.iterdir()) == []


def test_paths_defaults_and_pipeline_identity_are_independent(tmp_path):
    config = tmp_path / "one.yml"
    config.write_text("pipeline: aaii\nexports:\n  enabled: true\n  directories: [first, second]\n")
    value = load_exports(config, pipeline="aaii")
    assert value.file_type == "parquet" and value.directories == (
        tmp_path / "first",
        tmp_path / "second",
    )
    with pytest.raises(ValueError):
        load_exports(config, pipeline="fomc-meeting-minutes")
    assert parse_exports({}, base_dir=tmp_path).enabled is False
    assert not (tmp_path / "first").exists()


@pytest.mark.parametrize(
    "patch",
    [
        {"enabled": "true"},
        {"enabled": True, "directories": []},
        {"directories": "first"},
        {"directories": [""]},
        {"directories": ["https://example.test/export"]},
        {"directories": ["first", "./first"]},
        {"directories": ["first", "first/nested"]},
        {"directories": [str(i) for i in range(17)]},
        {"file_type": "xlsx"},
        {"file_type": None},
        {"unknown": True},
        {"max_rows": True},
        {"max_rows": 0},
        {"max_bytes": 536870913},
        {"research_use_reference": ""},
    ],
)
def test_invalid_export_settings_fail_before_writes(tmp_path, patch):
    with pytest.raises(ValueError):
        settings(tmp_path, **patch)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("file_type", ["parquet", "csv", "jsonl"])
def test_all_formats_keep_exact_values_and_identical_multiple_copies(tmp_path, file_type):
    calls = []
    table = sample()

    def source():
        calls.append(1)
        return {"observations": table}, {
            "origin": "INVENTED_FIXTURE",
            "coverage": {"status": "COMPLETE_FIXTURE"},
        }

    result = deliver(
        {"status": "SUCCEEDED"},
        settings(tmp_path, file_type=file_type),
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=source,
    )
    report = result["additional_exports"]
    assert result["status"] == "SUCCEEDED" and report["status"] == "SUCCESS"
    assert calls == [1] and len(report["destinations"]) == 2
    copies = []
    for directory in (tmp_path / "first", tmp_path / "second"):
        generation, manifest = selected(directory)
        info = manifest["files"][0]
        content = (generation / info["path"]).read_bytes()
        assert info["sha256"] == hashlib.sha256(content).hexdigest()
        assert info["rows"] == 1 and info["bytes"] == len(content)
        schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(info["arrow_schema"])))
        assert schema == table.schema
        assert manifest["source"]["coverage"]["status"] == "COMPLETE_FIXTURE"
        if file_type == "parquet":
            assert pq.read_table(generation / info["path"]) == table
        elif file_type == "jsonl":
            value = json.loads(content)
            assert value["quantity"] == "12345678901234567890123456789012345678"
            assert value["nullable"] is None and value["blank"] == "" and value["literal"] == "\\N"
        else:
            with (generation / info["path"]).open(newline="") as stream:
                value = next(csv.DictReader(stream))
            assert value["quantity"] == "12345678901234567890123456789012345678"
            assert (
                value["nullable"] == "\\N" and value["blank"] == "" and value["literal"] == "\\\\N"
            )
        copies.append(content)
    assert copies[0] == copies[1]


def test_one_destination_failure_is_reported_and_previous_pointer_survives(tmp_path):
    config = settings(tmp_path)

    def source():
        return {"observations": sample()}, {"source_capture_id": "original"}

    old = deliver(
        {"status": "SUCCEEDED"},
        config,
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=source,
    )
    assert old["additional_exports"]["status"] == "SUCCESS"
    pointer = tmp_path / "second/demo/current.json"
    original = pointer.read_bytes()
    (tmp_path / "second/demo/generations").rename(tmp_path / "second/demo/saved-generations")
    (tmp_path / "second/demo/generations").write_text("blocked")
    result = deliver(
        {"status": "SUCCEEDED"},
        config,
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=source,
    )
    assert result["status"] == "SUCCEEDED"
    assert result["additional_exports"]["status"] == "PARTIAL"
    assert [v["status"] for v in result["additional_exports"]["destinations"]] == [
        "SUCCESS",
        "FAILED",
    ]
    assert pointer.read_bytes() == original
    assert "DESTINATION_WRITE_FAILED" in json.dumps(result)
    assert not list((tmp_path / "second/demo").glob(".staging-*"))


@pytest.mark.parametrize("failure", ["source", "rows", "bytes", "name"])
def test_preparation_failure_has_no_output_or_private_error(tmp_path, failure):
    def source():
        if failure == "source":
            raise RuntimeError("SECRET-password-private-root")
        return {"../escape" if failure == "name" else "rows": sample()}, {"capture_id": "fixture"}

    options = (
        {"max_rows": 1} if failure == "rows" else {"max_bytes": 1} if failure == "bytes" else {}
    )
    if failure == "rows":
        table = pa.concat_tables([sample(), sample()])

        def source():
            return {"rows": table}, {}

    value = deliver(
        {"status": "SUCCEEDED"},
        settings(tmp_path, **options),
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=source,
    )
    assert value["additional_exports"]["status"] == "FAILED"
    assert all(
        d["error_code"] == "SOURCE_READ_FAILED" for d in value["additional_exports"]["destinations"]
    )
    assert "SECRET" not in json.dumps(value) and list(tmp_path.iterdir()) == []


def test_symlink_and_source_overlap_cannot_write_into_pipeline(tmp_path):
    root = tmp_path / "source"
    root.mkdir()
    link = tmp_path / "link"
    link.symlink_to(root, target_is_directory=True)
    for directory in (link, root / "nested"):
        config = settings(tmp_path, directories=[str(directory)])
        value = deliver(
            {"status": "SUCCEEDED"},
            config,
            pipeline="demo",
            root=root,
            load_tables=lambda: ({"rows": sample()}, {}),
        )
        assert value["additional_exports"]["status"] == "FAILED"
        assert list(root.iterdir()) == []


def test_metadata_is_part_of_the_prepublication_byte_budget(tmp_path):
    result = deliver(
        {"status": "SUCCEEDED"},
        settings(tmp_path, max_bytes=16384),
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=lambda: ({"rows": sample()}, {"too_large": "x" * 20000}),
    )
    assert result["additional_exports"]["status"] == "FAILED"
    assert list(tmp_path.iterdir()) == []


def test_pointer_failure_keeps_prior_selected_generation(tmp_path, monkeypatch):
    from market_data_pipeline.shared import exports

    config = settings(tmp_path)

    def source():
        return {"rows": sample()}, {}

    original = deliver({}, config, pipeline="demo", root=tmp_path / "source", load_tables=source)
    assert original["additional_exports"]["status"] == "SUCCESS"
    pointer = tmp_path / "first/demo/current.json"
    old = pointer.read_bytes()
    replace = exports.os.replace

    def fail(source, destination):
        if destination == pointer:
            raise OSError("private pointer failure")
        return replace(source, destination)

    monkeypatch.setattr(exports.os, "replace", fail)
    current = deliver({}, config, pipeline="demo", root=tmp_path / "source", load_tables=source)
    assert current["additional_exports"]["status"] == "PARTIAL"
    assert pointer.read_bytes() == old


def test_selected_complete_copy_is_not_misreported_after_final_sync_error(tmp_path, monkeypatch):
    from market_data_pipeline.shared import exports

    sync = exports._sync

    def unavailable(path):
        if path.name == "demo":
            raise OSError("directory sync unavailable after pointer commit")
        sync(path)

    monkeypatch.setattr(exports, "_sync", unavailable)
    value = deliver(
        {},
        settings(tmp_path),
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=lambda: ({"rows": sample()}, {}),
    )
    assert value["additional_exports"]["status"] == "SUCCESS"
    selected(tmp_path / "first")
    selected(tmp_path / "second")


@pytest.mark.parametrize("kind", ["csv", "jsonl"])
def test_text_files_reconstruct_typed_values_using_only_manifest(tmp_path, kind):
    table = sample().append_column("blob", pa.array([b"\x00\xff"], type=pa.binary()))
    value = deliver(
        {},
        settings(tmp_path, file_type=kind),
        pipeline="demo",
        root=tmp_path / "source",
        load_tables=lambda: ({"rows": table}, {}),
    )
    assert value["additional_exports"]["status"] == "SUCCESS"
    directory, meta = selected(tmp_path / "first")
    info = meta["files"][0]
    schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(info["arrow_schema"])))
    path = directory / info["path"]
    if kind == "jsonl":
        rows = [json.loads(line) for line in path.read_text().splitlines()]
    else:
        with path.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        for row in rows:
            for key, cell in row.items():
                row[key] = (
                    None
                    if cell == meta["encoding"]["csv_null"]
                    else cell[1:]
                    if cell.startswith("\\\\")
                    else cell
                )
    for row in rows:
        for field in schema:
            cell = row[field.name]
            if cell is None:
                continue
            if pa.types.is_decimal(field.type):
                row[field.name] = Decimal(cell)
            elif pa.types.is_date(field.type):
                row[field.name] = date.fromisoformat(cell)
            elif pa.types.is_timestamp(field.type):
                row[field.name] = datetime.fromisoformat(cell)
            elif pa.types.is_binary(field.type):
                row[field.name] = base64.b64decode(cell)
    assert pa.Table.from_pylist(rows, schema=schema) == table
