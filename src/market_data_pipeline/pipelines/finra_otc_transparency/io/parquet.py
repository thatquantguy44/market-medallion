"""OTC-AC10 typed Parquet contract; every physical column matches frozen facts."""

import hashlib
import io
import os
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from market_data_pipeline.pipelines.finra_otc_transparency.data import snapshot as model
from market_data_pipeline.pipelines.finra_otc_transparency.data.gold import PRODUCTS
from market_data_pipeline.pipelines.finra_otc_transparency.data.panel import BASES
from market_data_pipeline.pipelines.finra_otc_transparency.io.bronze import _read
from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import digest, encoded


def field(name, type, nullable=False):
    return pa.field(name, type, nullable=nullable)


S, D, T, INT = pa.string(), pa.date32(), pa.timestamp("us", "UTC"), pa.int64()
Q, W = pa.decimal128(38, 0), pa.decimal256(76, 0)
R = pa.struct([field("numerator", W), field("denominator", W)])


def structure(names, type=S):
    return pa.struct([field(n, type) for n in names.split()])


def listing(type):
    return pa.list_(field("element", type))


ATTR = pa.struct(
    [
        field("identity_basis", S),
        field("row_count", INT),
        field("weekly_shares", W),
        field("weekly_trades", W),
        field("share_fraction", R, True),
        field("trade_fraction", R, True),
        field("share_fraction_status", S),
        field("trade_fraction_status", S),
    ]
)
COVER = pa.struct(
    [
        field("product", S),
        field("status", S),
        field("source_coverage_status", S, True),
        field("publication_capture_id", S, True),
        field("publication_sequence", INT, True),
        field("membership_captured_at", T, True),
        field("latest_attempt_status", S, True),
        field("symbol_row_count", INT, True),
    ]
)


def strings(names):
    return [field(n, S) for n in names.split()]


FIELDS = {
    "participants": [
        field("reporting_week_start", D),
        *strings(
            "product tier scope_id schema_profile origin symbol_raw issue_name_raw "
            "tier_raw participant_key participant_name_raw"
        ),
        field("mpid", S, True),
        field("firm_crd", S, True),
        field("identity_basis", S),
        field("identifier_kind", S, True),
        field("weekly_shares", Q),
        field("weekly_trades", Q),
        *strings("weekly_shares_text weekly_trades_text"),
        field("provider_update_date", D, True),
        field("provider_initial_publication_date", D, True),
        field("provider_published_at", T, True),
        *strings("capture_id run_id"),
        field("capture_sequence", INT),
        field("captured_at", T),
        *strings("receipt_sha256 manifest_sha256 schema_sha256"),
        field("first_seen_at", T),
        *strings("version_id content_sha256 membership_capture_id"),
        field("membership_sequence", INT),
        field("membership_captured_at", T),
        field("membership_receipt_sha256", S),
        field("average_trade_size", R, True),
        field("share_fraction", R, True),
        field("trade_fraction", R, True),
        field("ratio_status", structure("average_trade_size share_fraction trade_fraction")),
        field("record_json", S),
    ],
    "populations": [
        field("reporting_week_start", D),
        *strings("product tier symbol_raw scope_id schema_profile"),
        field("weekly_shares", W),
        field("weekly_trades", W),
        field("average_trade_size", R, True),
        *strings("average_trade_size_status coverage_status"),
        field("row_count", INT),
        field("publication_capture_id", S),
        field("publication_sequence", INT),
        field("attribution", listing(ATTR)),
        field("record_json", S),
    ],
    "combined": [
        field("reporting_week_start", D),
        *strings("tier symbol_raw definition status"),
        field("weekly_shares", W, True),
        field("weekly_trades", W, True),
        field("ats_share_fraction", R, True),
        field("ats_trade_fraction", R, True),
        field("average_trade_size", R, True),
        field(
            "ratio_status", structure("ats_share_fraction ats_trade_fraction average_trade_size")
        ),
        field("coverage", listing(COVER)),
        field("record_json", S),
    ],
    "coverage": [
        field("reporting_week_start", D),
        *strings("product tier origin schema_profile capture_id run_id"),
        field("capture_sequence", INT),
        field("captured_at", T),
        *strings("receipt_sha256 transform_version"),
        field("row_count", INT),
        field("coverage_status", S),
        field("expected_delay_weeks", INT),
        field("attribution_rows", structure(" ".join(BASES), INT)),
        field("expected_parts", listing(S)),
        field("received_parts", listing(S)),
        *strings("fixture_assertion_sha256 bronze_membership publication_members_sha256"),
        field("publication_previous_capture_id", S, True),
        field("publication_versions_created", INT),
        field("publication_removed_rows", INT),
        field("latest_capture_id", S),
        field("latest_capture_sequence", INT),
        field("latest_captured_at", T),
        field("latest_status", S),
        field("latest_reason", S, True),
        field("record_json", S),
    ],
}


def schema(name):
    return pa.schema(
        FIELDS[name],
        metadata={
            k.encode(): v.encode()
            for k, v in dict(
                contract=model.CONTRACT,
                table=name,
                origin="INVENTED_FIXTURE",
                source_conformance="NOT_CHECKED",
                knowledge_basis="OBSERVED_CAPTURE",
                quantity_unit="reported_shares_and_trades",
                ratio_encoding="exact_unreduced_integer_fraction/1",
            ).items()
        },
    )


def fingerprint(name):
    return hashlib.sha256(schema(name).serialize().to_pybytes()).hexdigest()


def _convert(value, spec):
    if value is None:
        if not spec.nullable:
            raise ValueError("OTC non-nullable typed field is missing")
        return None
    type = spec.type
    if pa.types.is_struct(type):
        return {f.name: _convert(value[f.name], f) for f in type}
    if pa.types.is_list(type):
        return [_convert(v, type.value_field) for v in value]
    if pa.types.is_decimal(type):
        return Decimal(value)
    if pa.types.is_date32(type):
        return date.fromisoformat(value)
    if pa.types.is_timestamp(type):
        result = datetime.fromisoformat(value)
        if result.tzinfo is None or result.utcoffset() is None:
            raise ValueError("OTC typed clock must be aware")
        return result.astimezone(UTC)
    if pa.types.is_integer(type):
        if value.__class__ is not int:
            raise ValueError("OTC typed counter must be an integer")
    if pa.types.is_string(type) and not isinstance(value, str):
        raise ValueError("OTC typed identifier must remain text")
    return value


def _project(name, row):
    value = dict(row)
    if name == "populations":
        c = row["coverage"]
        value.update(row["partition"])
        value.update(
            average_trade_size_status=row["ratio_status"]["average_trade_size"],
            coverage_status=c["status"],
            row_count=c["row_count"],
            publication_capture_id=c["publication_capture_id"],
            publication_sequence=c["publication_sequence"],
            attribution=[
                dict(
                    identity_basis=b,
                    **{
                        k: c["attribution"][b][k]
                        for k in (
                            "row_count",
                            "weekly_shares",
                            "weekly_trades",
                            "share_fraction",
                            "trade_fraction",
                        )
                    },
                    **{
                        k + "_status": c["attribution"][b]["ratio_status"][k]
                        for k in ("share_fraction", "trade_fraction")
                    },
                )
                for b in BASES
            ],
        )
    elif name == "combined":
        value["coverage"] = [dict(product=p, **row["coverage"][p]) for p in PRODUCTS]
    elif name == "coverage":
        pub, latest = row["publication"], row["latest_attempt"]
        c = pub["coverage"]
        value = {**row["partition"], **pub, **c, "coverage_status": c["status"]}
        value.update(
            {
                "publication_" + k: pub[k]
                for k in (
                    "members_sha256",
                    "previous_capture_id",
                    "versions_created",
                    "removed_rows",
                )
            }
        )
        value.update(
            {
                "latest_" + k: latest[k]
                for k in ("capture_id", "capture_sequence", "captured_at", "status", "reason")
            }
        )
    value["record_json"] = encoded(row).decode()
    return {f.name: _convert(value[f.name], f) for f in FIELDS[name]}


def _prepare(gold, max_rows, max_bytes):
    views = model.views(gold, max_rows=max_rows, max_bytes=max_bytes)
    try:
        typed = {
            n: pa.Table.from_pylist([_project(n, r) for r in rows], schema=schema(n))
            for n, rows in views.items()
        }
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("OTC typed projection differs from its contract") from None
    if sum(t.nbytes for t in typed.values()) > max_bytes:
        raise ValueError("OTC typed Arrow byte budget exceeded")
    return typed, views


def tables(gold, *, max_rows=model.MAX_ROWS, max_bytes=model.MAX_BYTES):
    return _prepare(gold, max_rows, max_bytes)[0]


class _Buffer(io.BytesIO):
    """Bound the complete encoded file before any filesystem ownership/write."""

    def __init__(self, limit):
        super().__init__()
        self.limit = limit

    def write(self, body):
        if self.tell() + len(body) > self.limit:
            raise ValueError("OTC Parquet byte budget exceeded")
        return super().write(body)


def _render(gold, max_rows, max_bytes):
    typed, views = _prepare(gold, max_rows, max_bytes)
    bodies, receipts = {}, {}
    total = 0
    for name, table in typed.items():
        with _Buffer(max_bytes - total) as stream:
            pq.write_table(table, stream, compression="zstd")
            body = stream.getvalue()
        total += len(body)
        bodies[name] = body
        receipts[name] = dict(
            rows=table.num_rows,
            bytes=len(body),
            arrow_bytes=table.nbytes,
            file_sha256=hashlib.sha256(body).hexdigest(),
            schema_sha256=fingerprint(name),
            logical_sha256=digest(views[name]),
        )
    return bodies, receipts


def preflight(gold, *, max_rows=model.MAX_ROWS, max_bytes=model.MAX_BYTES):
    """Validate canonical, Arrow and actual encoded budgets without filesystem I/O."""
    _render(gold, max_rows, max_bytes)


def write(directory, gold, *, max_rows=model.MAX_ROWS, max_bytes=model.MAX_BYTES):
    bodies, receipts = _render(gold, max_rows, max_bytes)
    directory = Path(directory)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("OTC typed destination must be an existing owned directory")
    for name, body in bodies.items():
        path = directory / (name + ".parquet")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
    verify(directory, gold, receipts, max_rows=max_rows, max_bytes=max_bytes)
    return receipts


def verify(directory, gold, receipts, *, max_rows=model.MAX_ROWS, max_bytes=model.MAX_BYTES):
    expected, views = _prepare(gold, max_rows, max_bytes)
    if set(receipts) != set(model.TABLES):
        raise ValueError("OTC typed file set differs")
    for n, r in receipts.items():
        if set(r) != {
            "rows",
            "bytes",
            "arrow_bytes",
            "file_sha256",
            "schema_sha256",
            "logical_sha256",
        } or any(type(r[k]) is not int or r[k] < 0 for k in ("rows", "bytes", "arrow_bytes")):
            raise ValueError("OTC typed receipt is malformed")
        if (
            r["rows"] != expected[n].num_rows
            or r["arrow_bytes"] != expected[n].nbytes
            or r["schema_sha256"] != fingerprint(n)
            or r["logical_sha256"] != digest(views[n])
        ):
            raise ValueError("OTC typed counters/identity differ")
    if any(sum(r[k] for r in receipts.values()) > max_bytes for k in ("bytes", "arrow_bytes")):
        raise ValueError("OTC typed byte budget exceeded")
    for name, receipt in receipts.items():
        body = _read(Path(directory) / (name + ".parquet"), max_bytes)
        if (
            len(body) != receipt["bytes"]
            or hashlib.sha256(body).hexdigest() != receipt["file_sha256"]
        ):
            raise ValueError("OTC typed file checksum differs")
        file = pq.ParquetFile(
            io.BytesIO(body),
            thrift_string_size_limit=model.METADATA_BYTES,
            thrift_container_size_limit=100000,
        )
        if (
            not file.schema_arrow.equals(schema(name), check_metadata=True)
            or file.metadata.num_rows != receipt["rows"]
        ):
            raise ValueError("OTC typed schema/row count differs")
        expanded = sum(
            file.metadata.row_group(i).column(j).total_uncompressed_size
            for i in range(file.metadata.num_row_groups)
            for j in range(file.metadata.num_columns)
        )
        if expanded > 4 * max_bytes:
            raise ValueError("OTC Parquet expansion budget exceeded")
        offset = 0
        for batch in file.iter_batches(batch_size=1, use_threads=False):
            actual = pa.Table.from_batches([batch], schema=file.schema_arrow)
            if actual.nbytes > max_bytes or not actual.equals(
                expected[name].slice(offset, len(batch)), check_metadata=True
            ):
                raise ValueError("OTC typed columns differ from frozen facts")
            offset += len(batch)
        if offset != expected[name].num_rows:
            raise ValueError("OTC typed row count differs")
