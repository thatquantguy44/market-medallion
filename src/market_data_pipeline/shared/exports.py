"""Opt-in additional file delivery. Producers own selection, schemas and admission."""

import base64
import csv
import hashlib
import io
import json
import math
import os
import re
import shutil
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import yaml

from market_data_pipeline.shared.files import writer_lock
from market_data_pipeline.shared.yaml import UniqueLoader

FORMATS = ("parquet", "csv", "jsonl")
ENCODING = dict(
    text_encoding="UTF-8",
    csv_null="\\N",
    csv_escape="backslash-prefix",
    csv_nested="canonical-json",
    csv_header=True,
    csv_delimiter="comma",
    csv_quoting="minimal-doublequote",
    newline="LF",
    jsonl_decimals="strings",
    jsonl_dates="ISO-8601",
    jsonl_binary="base64",
    jsonl_nonfinite="reject",
)


@dataclass(frozen=True)
class ExportSettings:
    enabled: bool = False
    directories: tuple[Path, ...] = ()
    file_type: str = "parquet"
    research_use_reference: str | None = None
    max_rows: int = 1_000_000
    max_bytes: int = 256 * 1024 * 1024

    def __post_init__(self):
        if (
            type(self.enabled) is not bool
            or self.file_type not in FORMATS
            or not isinstance(self.directories, tuple)
            or len(self.directories) > 16
            or (self.enabled and not self.directories)
            or any(not isinstance(p, Path) or not p.is_absolute() for p in self.directories)
            or len(set(self.directories)) != len(self.directories)
            or any(
                a != b and a.is_relative_to(b) for a in self.directories for b in self.directories
            )
            or type(self.max_rows) is not int
            or not 1 <= self.max_rows <= 10_000_000
            or type(self.max_bytes) is not int
            or not 1 <= self.max_bytes <= 512 * 1024 * 1024
            or (
                self.research_use_reference is not None
                and (
                    not isinstance(self.research_use_reference, str)
                    or not self.research_use_reference.strip()
                    or len(self.research_use_reference) > 1024
                    or any(ord(c) < 32 for c in self.research_use_reference)
                )
            )
        ):
            raise ValueError("invalid additional export settings")


def parse_exports(value, *, base_dir):
    if not isinstance(value, dict) or set(value) - set(ExportSettings.__dataclass_fields__):
        raise ValueError("unknown or invalid additional export settings")
    directories = value.get("directories", [])
    if not isinstance(directories, list) or any(
        not isinstance(p, str) or not p.strip() or "://" in p or any(ord(c) < 32 for c in p)
        for p in directories
    ):
        raise ValueError("exports.directories requires a list of local paths")
    try:
        paths = tuple(
            Path(os.path.abspath(Path(base_dir) / Path(p).expanduser())) for p in directories
        )
    except (ValueError, RuntimeError, OSError):
        raise ValueError("invalid additional export path") from None
    return ExportSettings(**{**value, "directories": paths})


def load_exports(path, *, pipeline):
    path = Path(path)
    try:
        with path.open("rb") as stream:
            body = stream.read(65537)
        if len(body) > 65536:
            raise ValueError
        value = yaml.load(body, Loader=UniqueLoader)
        if (
            not isinstance(value, dict)
            or set(value) != {"pipeline", "exports"}
            or value["pipeline"] != pipeline
        ):
            raise ValueError
        return parse_exports(value["exports"], base_dir=path.absolute().parent)
    except (OSError, ValueError, TypeError, UnicodeError, yaml.YAMLError):
        raise ValueError("invalid pipeline additional export configuration") from None


def _json_value(value):
    if isinstance(value, dict):
        return {k: _json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(v) for v in value]
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("nonfinite export decimal")
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("nonfinite export number")
    return value


def _json(value):
    return json.dumps(
        _json_value(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def json_records(rows):
    """Explicit lossless projection for rich native JSON records, including empty."""
    import pyarrow as pa

    return pa.Table.from_pylist(
        [{"row_index": i, "record_json": _json(row)} for i, row in enumerate(rows)],
        schema=pa.schema(
            [pa.field("row_index", pa.int64(), False), pa.field("record_json", pa.string(), False)]
        ),
    )


class _LimitedWriter(io.BufferedWriter):
    def __init__(self, path, limit):
        super().__init__(open(path, "xb", buffering=0))
        self.limit = limit

    def write(self, data):
        if self.tell() + len(data) > self.limit:
            raise ValueError("additional export byte budget exceeded")
        return super().write(data)


def _csv_value(value):
    if value is None:
        return "\\N"
    if isinstance(value, str):
        return "\\" + value if value.startswith("\\") else value
    if isinstance(value, (dict, list, tuple)):
        return _json(value)
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(_json_value(value))


def _write_table(table, path, kind, limit):
    with _LimitedWriter(path, limit) as stream:
        if kind == "parquet":
            import pyarrow.parquet as pq

            pq.write_table(table, stream, compression="zstd")
        else:
            with io.TextIOWrapper(stream, encoding="utf-8", newline="", write_through=True) as text:
                writer = csv.writer(text, lineterminator="\n") if kind == "csv" else None
                if writer:
                    writer.writerow(table.column_names)
                for batch in table.to_batches(max_chunksize=2048):
                    for row in batch.to_pylist():
                        if writer:
                            writer.writerow([_csv_value(row[k]) for k in table.column_names])
                        else:
                            text.write(_json(row) + "\n")


def _digest(path):
    result = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            result.update(block)
    return result.hexdigest()


def _write_json(path, value, limit):
    encoder = json.JSONEncoder(
        ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    with _LimitedWriter(path, limit) as stream:
        for chunk in encoder.iterencode(_json_value(value)):
            stream.write(chunk.encode("utf-8"))


def _prepare(folder, tables, metadata, settings, pipeline, identity):
    import pyarrow as pa

    if (
        not isinstance(tables, dict)
        or not 1 <= len(tables) <= 32
        or not isinstance(metadata, dict)
        or any(
            not isinstance(k, str)
            or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", k)
            or not isinstance(t, pa.Table)
            for k, t in tables.items()
        )
        or sum(t.num_rows for t in tables.values()) > settings.max_rows
        or sum(t.nbytes for t in tables.values()) > settings.max_bytes
    ):
        raise ValueError("invalid or oversized additional export tables")
    files, remaining = [], settings.max_bytes
    for name, table in sorted(tables.items()):
        path = folder / f"{name}.{settings.file_type}"
        _write_table(table, path, settings.file_type, remaining)
        remaining -= path.stat().st_size
        files.append(
            dict(
                path=path.name,
                rows=table.num_rows,
                bytes=path.stat().st_size,
                sha256=_digest(path),
                arrow_schema=base64.b64encode(table.schema.serialize().to_pybytes()).decode(
                    "ascii"
                ),
            )
        )
    manifest = dict(
        schema_version="additional-export/1",
        pipeline=pipeline,
        export_id=identity,
        file_type=settings.file_type,
        source=metadata,
        encoding=ENCODING,
        files=files,
    )
    _write_json(folder / "manifest.json", manifest, remaining)
    remaining -= (folder / "manifest.json").stat().st_size
    pointer = dict(
        schema_version="additional-export-pointer/1",
        pipeline=pipeline,
        export_id=identity,
        generation=f"generations/{identity}",
        manifest_sha256=_digest(folder / "manifest.json"),
    )
    _write_json(folder / "current.json", pointer, remaining)


def _safe(path):
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError("symlink additional export destination")


def _sync(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _copy(source, target):
    with source.open("rb") as src, target.open("xb") as dst:
        shutil.copyfileobj(src, dst, 1024 * 1024)
        dst.flush()
        os.fsync(dst.fileno())


def _publish(prepared, directory, pipeline, identity, root):
    _safe(directory)
    resolved = directory.resolve()
    source = Path(root).resolve()
    if resolved.is_relative_to(source) or source.is_relative_to(resolved):
        raise ValueError("additional export destination overlaps source storage")
    namespace = directory / pipeline
    for path in (
        namespace,
        namespace / ".writer.lock",
        namespace / "generations",
        namespace / "current.json",
    ):
        _safe(path)
    namespace.mkdir(parents=True, exist_ok=True)
    with writer_lock(namespace):
        for path in (namespace, namespace / "generations", namespace / "current.json"):
            _safe(path)
        generations = namespace / "generations"
        generations.mkdir(exist_ok=True)
        stage = namespace / (".staging-" + identity)
        final = generations / identity
        pointer_stage = namespace / (".pointer-" + identity)
        stage.mkdir()
        try:
            for path in sorted(prepared.iterdir()):
                if path.name != "current.json":
                    _copy(path, stage / path.name)
            _sync(stage)
            os.rename(stage, final)
            _sync(generations)
            _copy(prepared / "current.json", pointer_stage)
            os.replace(pointer_stage, namespace / "current.json")
            # The complete generation is selected at the atomic rename. A later
            # durability-sync error must not misreport an already selected copy.
            try:
                _sync(namespace)
            except OSError:
                pass
        finally:
            if stage.exists():
                shutil.rmtree(stage)
            pointer_stage.unlink(missing_ok=True)
    return f"generations/{identity}"


def deliver(result, settings, *, pipeline, root, load_tables):
    """One prepared source, independent atomic destinations, no primary status rewrite."""
    if settings is None or not settings.enabled:
        return result
    identity = uuid4().hex
    outcomes = [
        dict(directory=str(p), status="FAILED", generation=None, error_code="SOURCE_READ_FAILED")
        for p in settings.directories
    ]
    try:
        if not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", pipeline):
            raise ValueError("invalid additional export namespace")
        with TemporaryDirectory(prefix="market-export-") as work:
            prepared = Path(work)
            tables, metadata = load_tables()
            _prepare(prepared, tables, metadata, settings, pipeline, identity)
            for directory, outcome in zip(settings.directories, outcomes, strict=True):
                try:
                    outcome["generation"] = _publish(prepared, directory, pipeline, identity, root)
                    outcome.update(status="SUCCESS", error_code=None)
                except Exception:
                    outcome["error_code"] = "DESTINATION_WRITE_FAILED"
    except Exception:
        pass
    succeeded = sum(v["status"] == "SUCCESS" for v in outcomes)
    return {
        **result,
        "additional_exports": dict(
            status="SUCCESS"
            if succeeded == len(outcomes)
            else "PARTIAL"
            if succeeded
            else "FAILED",
            export_id=identity,
            file_type=settings.file_type,
            destinations=outcomes,
        ),
    }


def failed_exports(result):
    return (
        isinstance(result, dict)
        and result.get("additional_exports", {}).get("status", "SUCCESS") != "SUCCESS"
    )
