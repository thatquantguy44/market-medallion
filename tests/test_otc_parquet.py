"""OTC-AC10 exact four-table schemas; JSON never substitutes for typed checks."""

import hashlib
import json
from decimal import Decimal, localcontext

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_otc_bronze import USE
from test_otc_pipeline import PROFILES, partition, payload, run

from market_data_pipeline.pipelines.finra_otc_transparency import pipeline


def gold(root, profiles):
    return pipeline.gold_panel(root, partitions=[partition(p) for p in profiles], approved_use=USE)


@pytest.mark.parametrize("profile", PROFILES)
def test_ac10_exact_typed_roundtrip_all_fixture_profiles(tmp_path, profile):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet

    run(tmp_path, profile)
    value = gold(tmp_path, [profile])
    folder = tmp_path / "typed"
    folder.mkdir()
    with localcontext() as context:
        context.prec = 2
        receipts = parquet.write(folder, value)
        parquet.verify(folder, value, receipts)
    tables = {name: pq.read_table(folder / (name + ".parquet")) for name in receipts}
    assert set(tables) == {"participants", "populations", "combined", "coverage"}
    participants = tables["participants"]
    assert participants.schema.field("weekly_shares").type == pa.decimal128(38, 0)
    assert tables["populations"].schema.field("weekly_shares").type == pa.decimal256(76, 0)
    assert participants.schema.field("captured_at").type == pa.timestamp("us", "UTC")
    assert participants.schema.field("reporting_week_start").type == pa.date32()
    assert any(
        r["weekly_shares"] == Decimal("12345678901234567890") for r in participants.to_pylist()
    )
    expected = [r for p in value["populations"] for r in p["participants"]]
    assert [json.loads(r["record_json"]) for r in participants.to_pylist()] == expected
    assert [r["mpid"] for r in participants.to_pylist()] == [r["mpid"] for r in expected]
    assert tables["coverage"].num_rows == 1
    for name, table in tables.items():
        assert table.schema.metadata[b"contract"] == b"finra-otc-parquet/1"
        assert table.schema.metadata[b"table"] == name.encode()
        assert receipts[name]["rows"] == table.num_rows
        assert receipts[name]["arrow_bytes"] == table.nbytes


def test_ac10_38_digit_source_and_larger_exact_aggregate(tmp_path):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet

    p = PROFILES[0]
    raw = payload(p).replace(b"12345678901234567890", b"9" * 38)
    run(tmp_path, p, payload=raw)
    tables = parquet.tables(gold(tmp_path, [p]))
    assert max(int(r["weekly_shares"]) for r in tables["participants"].to_pylist()) == 10**38 - 1
    assert any(int(r["weekly_shares"]) >= 10**38 for r in tables["populations"].to_pylist())


def test_ac10_complete_empty_retains_schema_and_coverage(tmp_path):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet

    p = PROFILES[0]
    run(tmp_path, p, payload=payload(p).splitlines()[0] + b"\n", expected_rows=0)
    tables = parquet.tables(gold(tmp_path, [p]), max_rows=1)
    assert all(tables[n].num_rows == 0 for n in ("participants", "populations", "combined"))
    assert tables["participants"].schema.field("weekly_shares").type == pa.decimal128(38, 0)
    row = tables["coverage"].to_pylist()[0]
    assert row["row_count"] == 0 and row["coverage_status"] == "COMPLETE_EMPTY_FIXTURE"


def test_ac10_typed_column_corruption_cannot_hide_behind_valid_json(tmp_path):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet

    p = PROFILES[0]
    run(tmp_path, p)
    value = gold(tmp_path, [p])
    folder = tmp_path / "typed"
    folder.mkdir()
    receipts = parquet.write(folder, value)
    path = folder / "participants.parquet"
    table = pq.read_table(path)
    i = table.schema.get_field_index("weekly_shares")
    values = table.column(i).to_pylist()
    values[0] += Decimal(1)
    table = table.set_column(i, table.schema.field(i), pa.array(values, type=pa.decimal128(38, 0)))
    pq.write_table(table, path, compression="zstd")
    receipts["participants"].update(
        bytes=path.stat().st_size, file_sha256=hashlib.sha256(path.read_bytes()).hexdigest()
    )
    with pytest.raises(ValueError):
        parquet.verify(folder, value, receipts)


@pytest.mark.parametrize(
    "options", [{"max_rows": True}, {"max_rows": 0}, {"max_bytes": 0}, {"max_bytes": 67108865}]
)
def test_ac10_bad_budget_refuses_before_file_creation(tmp_path, options):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet

    p = PROFILES[0]
    run(tmp_path, p)
    folder = tmp_path / "absent"
    with pytest.raises(ValueError, match="budget"):
        parquet.write(folder, gold(tmp_path, [p]), **options)
    assert not folder.exists()


def test_ac10_missing_partition_refuses_typed_publication(tmp_path):
    from market_data_pipeline.pipelines.finra_otc_transparency.io import parquet

    run(tmp_path, PROFILES[0])
    with pytest.raises(ValueError, match="complete"):
        parquet.tables(gold(tmp_path, PROFILES))
