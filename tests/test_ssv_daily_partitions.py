"""SSV-AC16a/b/e: immutable date/facility objects and self-contained orphan receipts."""

import json

import pytest
from test_ssv_gold_query import NY
from test_ssv_gold_query import load as load
from test_ssv_parser import manifest as manifest
from test_ssv_publication import OPTIONS

from market_data_pipeline.pipelines.finra_short_sale_volume.io import catalog, snapshot

__all__ = ["manifest", "load"]


def projection(root, manifest):
    with catalog.connect(root, manifest, **OPTIONS, create=True):
        pass
    return snapshot.collect(root, manifest, **OPTIONS, trade_date="2026-11-09", scopes=[NY])


def test_ac16_object_roundtrip_reuses_every_existing_byte_and_receipt(tmp_path, manifest, load):
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import daily_partitions as daily

    load()
    projected = projection(tmp_path, manifest)
    first = daily.write(tmp_path, projected, max_rows=250000, max_bytes=128 * 1024**2)
    files = {
        p: (p.read_bytes(), p.stat().st_mtime_ns)
        for p in (tmp_path / "parquet/partitions").rglob("*")
        if p.is_file()
    }
    assert any(p.name == "receipt.json" for p in files)
    assert (
        daily.read(
            tmp_path,
            {**first, "request": projected["request"]},
            max_rows=250000,
            max_bytes=128 * 1024**2,
        )
        == projected["tables"]
    )
    assert daily.write(tmp_path, projected, max_rows=250000, max_bytes=128 * 1024**2) == first
    assert files == {
        p: (p.read_bytes(), p.stat().st_mtime_ns)
        for p in (tmp_path / "parquet/partitions").rglob("*")
        if p.is_file()
    }


@pytest.mark.parametrize("corrupt", [False, True])
def test_ac16_installed_object_before_bundle_is_verifiable_on_retry(
    tmp_path, manifest, load, monkeypatch, corrupt
):
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import daily_partitions as daily

    load()
    projected = projection(tmp_path, manifest)
    put = daily._put

    def interrupted(path, body):
        if path.parent.name == "bundles":
            raise OSError("invented bundle interruption")
        return put(path, body)

    with monkeypatch.context() as patch:
        patch.setattr(daily, "_put", interrupted)
        with pytest.raises(OSError):
            daily.write(tmp_path, projected, max_rows=250000, max_bytes=128 * 1024**2)
    receipts = list((tmp_path / "parquet/partitions").rglob("receipt.json"))
    assert receipts
    orphan = receipts[0].parent / "data.parquet"
    assert set(p.name for p in orphan.parent.iterdir()) == {
        "data.parquet",
        "owner.json",
        "receipt.json",
    }
    original = (orphan.read_bytes(), orphan.stat().st_mtime_ns)
    if corrupt:
        orphan.write_bytes(b"corrupt retained orphan")
        with pytest.raises(ValueError):
            daily.write(tmp_path, projected, max_rows=250000, max_bytes=128 * 1024**2)
        assert orphan.read_bytes() == b"corrupt retained orphan"
    else:
        written = daily.write(tmp_path, projected, max_rows=250000, max_bytes=128 * 1024**2)
        assert (orphan.read_bytes(), orphan.stat().st_mtime_ns) == original
        assert (
            daily.read(
                tmp_path,
                {**written, "request": projected["request"]},
                max_rows=250000,
                max_bytes=128 * 1024**2,
            )
            == projected["tables"]
        )


@pytest.mark.parametrize(
    "damage",
    [
        "object",
        "owner",
        "receipt",
        "bundle",
        "data_symlink",
        "partition_symlink",
        "traversal",
        "duplicate",
    ],
)
def test_ac16_corrupt_or_unsafe_references_refuse(tmp_path, manifest, load, damage):
    from market_data_pipeline.pipelines.finra_short_sale_volume.io import daily_partitions as daily

    load()
    projected = projection(tmp_path, manifest)
    result = daily.write(tmp_path, projected, max_rows=250000, max_bytes=128 * 1024**2)
    record = {**result, "request": projected["request"]}
    ref = result["partitions"][0]
    base = tmp_path / "parquet/partitions" / ref["trade_date"] / ref["facility_key"]
    path = base / "bundles" / (ref["bundle_id"] + ".json")
    body = json.loads(path.read_text())
    name = next(iter(body["files"]))
    obj = base / name / body["files"][name]["object_id"]
    if damage == "object":
        (obj / "data.parquet").write_bytes(b"bad")
    elif damage in {"owner", "receipt"}:
        (obj / (damage + ".json")).write_text("{}")
    elif damage == "bundle":
        path.write_text("{}")
    elif damage == "data_symlink":
        (obj / "data.parquet").rename(obj / "saved.parquet")
        (obj / "data.parquet").symlink_to(obj / "saved.parquet")
    elif damage == "partition_symlink":
        base.rename(base.with_name(base.name + "_saved"))
        base.symlink_to(base.with_name(base.name + "_saved"), target_is_directory=True)
    elif damage == "traversal":
        record["partitions"][0] = dict(ref, facility_key="../../escape")
    else:
        record["partitions"].append(dict(ref))
    with pytest.raises(ValueError):
        daily.read(tmp_path, record, max_rows=250000, max_bytes=128 * 1024**2)
