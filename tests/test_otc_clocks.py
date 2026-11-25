"""OTC-T08: reporting, provider evidence and capture knowledge remain separate."""

from datetime import UTC, datetime, timedelta

import pytest
from test_otc_bronze import USE
from test_otc_pipeline import PROFILES, partition, payload
from test_otc_versions import archived, sample

from market_data_pipeline.pipelines.finra_otc_transparency import pipeline
from market_data_pipeline.pipelines.finra_otc_transparency.data.versions import (
    content,
    make_version,
    verify_version,
)


@pytest.mark.parametrize("profile", PROFILES, ids=lambda p: p.product + "-" + p.tier)
def test_holiday_backfill_preserves_unknown_release_and_actual_first_seen(tmp_path, profile):
    root = tmp_path / "panel"
    # Synthetic holiday capture: an expected tier delay is not a release date.
    captured = datetime(2026, 11, 26, 15, tzinfo=UTC)
    receipt = archived(root, profile, payload(profile), captured)
    pipeline.publish_capture(root, receipt["capture_id"], approved_use=USE)

    before = pipeline.inspect_panel(
        root,
        partitions=[partition(profile)],
        approved_use=USE,
        as_of=captured - timedelta(microseconds=1),
    )
    assert before["rows"] == []

    observed = pipeline.inspect_panel(
        root, partitions=[partition(profile)], approved_use=USE, as_of=captured
    )
    assert observed["partitions"][0]["publication"]["coverage"]["expected_delay_weeks"] == (
        2 if profile.tier == "T1" else 4
    )
    assert len(observed["rows"]) == 3
    for row in observed["rows"]:
        assert row["reporting_week_start"] == "2026-10-19"
        assert row["provider_update_date"] == "2026-11-09"
        assert row["provider_initial_publication_date"] is None
        assert row["provider_published_at"] is None
        assert row["captured_at"] == row["first_seen_at"] == receipt["captured_at"]


def test_date_only_revision_keeps_each_vintage_at_its_capture_cutoff(tmp_path):
    root = tmp_path / "panel"
    profile = PROFILES[0]
    first_clock = datetime(2026, 11, 26, 15, tzinfo=UTC)
    second_clock = first_clock + timedelta(days=1)
    first = archived(root, profile, payload(profile), first_clock)
    changed = payload(profile).replace(b"2026-11-09", b"2026-11-10")
    second = archived(root, profile, changed, second_clock)
    pipeline.publish_capture(root, first["capture_id"], approved_use=USE)
    pipeline.publish_capture(root, second["capture_id"], approved_use=USE)

    old = pipeline.inspect_panel(
        root, partitions=[partition(profile)], approved_use=USE, as_of=first_clock
    )
    new = pipeline.inspect_panel(
        root, partitions=[partition(profile)], approved_use=USE, as_of=second_clock
    )
    assert {r["provider_update_date"] for r in old["rows"]} == {"2026-11-09"}
    assert {r["provider_update_date"] for r in new["rows"]} == {"2026-11-10"}
    assert {r["first_seen_at"] for r in old["rows"]} == {first["captured_at"]}
    assert {r["first_seen_at"] for r in new["rows"]} == {second["captured_at"]}
    assert all(r["provider_published_at"] is None for r in old["rows"] + new["rows"])


@pytest.mark.parametrize(
    "field,value",
    [
        ("reporting_week_start", "2026-10-20"),
        ("provider_update_date", "2026-11-09T00:00:00Z"),
        ("provider_initial_publication_date", "2026-11-09T00:00:00Z"),
        ("provider_published_at", "2026-11-09"),
    ],
)
def test_normalized_and_sealed_versions_reject_clock_precision_changes(
    tmp_path, field, value
):
    row, receipt = sample(tmp_path)
    changed = {**row, field: value}
    with pytest.raises(ValueError):
        content(changed)
    key = (row["symbol_raw"], row["participant_key"])
    sealed = make_version(receipt, key, {**content(row), field: value}, None)
    with pytest.raises(ValueError):
        verify_version(sealed)
