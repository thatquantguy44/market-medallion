"""OTC-AC09 / Checkpoint C: exact scoped features over invented memberships only."""

import hashlib
import json
from copy import deepcopy
from datetime import UTC, date, datetime
from decimal import localcontext
from fractions import Fraction

import pytest
from test_otc_bronze import USE
from test_otc_pipeline import MANIFEST, PROFILES, partition, payload, run

from market_data_pipeline.pipelines.finra_otc_transparency import pipeline
from market_data_pipeline.pipelines.finra_otc_transparency.catalog import Partition
from market_data_pipeline.pipelines.finra_otc_transparency.data.gold import (
    derive_features,
    exact_ratio,
)
from market_data_pipeline.pipelines.finra_otc_transparency.data.weekly import (
    ATS_HEADER,
    NON_ATS_HEADER,
)


def ratio(n, d):
    return {"numerator": str(n), "denominator": str(d)} if d else None


def profile(product="ATS_WEEKLY_DETAIL", tier="T1"):
    return next(p for p in PROFILES if (p.product, p.tier) == (product, tier))


def raw_rows(p, values):
    header = ATS_HEADER if p.product == "ATS_WEEKLY_DETAIL" else NON_ATS_HEADER
    lines = ["|".join(header)]
    for i, (symbol, shares, trades, basis) in enumerate(values):
        cells = [
            p.tier,
            symbol,
            "Invented Issue",
            f"Invented {basis} {i}",
            f"00{i}" if basis == "PROVIDER_ID" else "",
            str(shares),
            "2026-11-09",
            str(trades),
        ]
        if p.product == "NON_ATS_WEEKLY_DETAIL":
            cells += ["", "AGGREGATED" if basis == "AGGREGATED" else "REPORTED"]
        lines.append("|".join(cells))
    return ("\n".join(lines) + "\n").encode()


def publish(root, p, values, **kwargs):
    return run(root, p, payload=raw_rows(p, values), expected_rows=len(values), **kwargs)


def gold(root, profiles=PROFILES, **kwargs):
    return pipeline.gold_panel(
        root, partitions=[partition(p) for p in profiles], approved_use=USE, **kwargs
    )


def population(result, product, symbol="XYZ", tier="T1"):
    return next(
        p
        for p in result["populations"]
        if (p["partition"]["product"], p["partition"]["tier"], p["symbol_raw"])
        == (product, tier, symbol)
    )


def fingerprint(root):
    return {
        p.relative_to(root).as_posix(): (
            hashlib.sha256(p.read_bytes()).hexdigest(),
            p.stat().st_mtime_ns,
        )
        for p in root.rglob("*")
        if p.is_file()
    }


@pytest.mark.parametrize("n,d", [(0, 5), (1, 3), (10**38 - 1, 7), (10**42, 10**40), (4, 0), (0, 0)])
def test_exact_ratios_have_no_float_or_decimal_context_dependency(n, d):
    with localcontext() as context:
        context.prec = 2
        value = exact_ratio(n, d)
    assert value == ratio(n, d)
    if value:
        assert Fraction(int(value["numerator"]), int(value["denominator"])) == Fraction(n, d)


@pytest.mark.parametrize("n,d", [(True, 1), (1, False), (-1, 3), (1, -2), (1.0, 3), ("1", 3)])
def test_ratio_rejects_non_counts(n, d):
    with pytest.raises(ValueError):
        exact_ratio(n, d)


@pytest.mark.parametrize("p", PROFILES, ids=lambda p: p.product + "-" + p.tier)
def test_six_profiles_use_security_population_and_preserve_all_row_lineage(tmp_path, p):
    root = tmp_path / "fixture"
    publish(
        root,
        p,
        [
            ("XYZ", 1, 3, "PROVIDER_ID"),
            ("XYZ", 2, 0, "PROVIDER_ID"),
            ("XYZ.B", 10**38 - 1, 7, "PROVIDER_ID"),
        ],
    )
    before = pipeline.inspect_panel(root, partitions=[partition(p)], approved_use=USE)
    files = fingerprint(root)
    result = gold(root, [p])
    pop = population(result, p.product, tier=p.tier)
    assert pop["weekly_shares"] == "3" and pop["weekly_trades"] == "3"
    assert pop["average_trade_size"] == ratio(3, 3)
    assert pop["coverage"]["row_count"] == 2
    assert {r["weekly_shares"]: r["share_fraction"] for r in pop["participants"]} == {
        "1": ratio(1, 3),
        "2": ratio(2, 3),
    }
    second = next(r for r in pop["participants"] if r["weekly_trades"] == "0")
    assert second["average_trade_size"] is None and second["trade_fraction"] == ratio(0, 3)
    original = {(r["symbol_raw"], r["participant_key"]): r for r in before["rows"]}
    for group in result["populations"]:
        for row in group["participants"]:
            assert all(
                row[k] == v
                for k, v in original[(row["symbol_raw"], row["participant_key"])].items()
            )
    assert result["source_conformance"] == "NOT_CHECKED"
    assert result["knowledge_basis"] == "OBSERVED_CAPTURE"
    assert fingerprint(root) == files
    assert pipeline.inspect_panel(root, partitions=[partition(p)], approved_use=USE) == before


def test_grouped_and_name_only_attribution_stay_visible_with_weighted_coverage(tmp_path):
    p = profile("NON_ATS_WEEKLY_DETAIL")
    publish(
        tmp_path,
        p,
        [
            ("XYZ", 5, 2, "PROVIDER_ID"),
            ("XYZ", 3, 1, "SOURCE_ROW_LABEL"),
            ("XYZ", 2, 0, "AGGREGATED"),
        ],
    )
    pop = population(gold(tmp_path, [p]), p.product)
    coverage = pop["coverage"]["attribution"]
    for basis, shares, trades in [
        ("PROVIDER_ID", 5, 2),
        ("SOURCE_ROW_LABEL", 3, 1),
        ("AGGREGATED", 2, 0),
        ("UNKNOWN", 0, 0),
    ]:
        assert coverage[basis]["weekly_shares"] == str(shares)
        assert coverage[basis]["share_fraction"] == ratio(shares, 10)
        assert coverage[basis]["trade_fraction"] == ratio(trades, 3)
    assert coverage["AGGREGATED"]["row_count"] == 1
    assert coverage["UNKNOWN"]["row_count"] == 0


def test_combined_fraction_requires_matching_explicit_complete_products(tmp_path):
    a, b = profile(), profile("NON_ATS_WEEKLY_DETAIL")
    publish(tmp_path, a, [("XYZ", 1, 3, "PROVIDER_ID")])
    publish(tmp_path, b, [("XYZ", 2, 4, "AGGREGATED")])
    result = gold(tmp_path, [a, b])
    (combined,) = result["combined"]
    assert combined["status"] == "AVAILABLE_FIXTURE"
    assert combined["weekly_shares"] == "3" and combined["weekly_trades"] == "7"
    assert combined["ats_share_fraction"] == ratio(1, 3)
    assert combined["ats_trade_fraction"] == ratio(3, 7)
    assert combined["average_trade_size"] == ratio(3, 7)


@pytest.mark.parametrize(
    "case", ["not_requested", "missing", "empty", "absent_symbol", "unverified"]
)
def test_incomplete_counterparts_are_not_zero_or_smaller_denominators(tmp_path, case):
    a, b = profile(), profile("NON_ATS_WEEKLY_DETAIL")
    publish(tmp_path, a, [("XYZ", 7, 1, "PROVIDER_ID")])
    if case == "empty":
        publish(tmp_path, b, [])
    elif case == "absent_symbol":
        publish(tmp_path, b, [("OTHER", 11, 2, "PROVIDER_ID")])
    elif case == "unverified":
        run(tmp_path, b, expected_rows=None)
    result = gold(tmp_path, [a] if case == "not_requested" else [a, b])
    for combined in result["combined"]:
        assert combined["status"] == "WITHHELD_COVERAGE"
        assert all(
            combined[k] is None
            for k in (
                "weekly_shares",
                "weekly_trades",
                "ats_share_fraction",
                "ats_trade_fraction",
                "average_trade_size",
            )
        )
        assert len(combined["coverage"]) == 2
    assert population(result, a.product)["weekly_shares"] == "7"


def test_explicit_zero_populations_are_complete_but_ratios_null(tmp_path):
    a, b = profile(), profile("NON_ATS_WEEKLY_DETAIL")
    for p in (a, b):
        publish(tmp_path, p, [("XYZ", 0, 0, "PROVIDER_ID")])
    value = gold(tmp_path, [a, b])
    assert value["status"] == "COMPLETE_FIXTURE"
    assert value["combined"][0]["status"] == "AVAILABLE_FIXTURE"
    assert value["combined"][0]["weekly_shares"] == "0"
    assert value["combined"][0]["ats_share_fraction"] is None
    assert all(p["average_trade_size"] is None for p in value["populations"])


@pytest.mark.parametrize(
    "change", ["scope", "duplicate", "count", "coverage", "identity", "legacy"]
)
def test_pure_transform_rejects_mixed_or_inconsistent_evidence(tmp_path, change):
    p = profile()
    run(tmp_path, p)
    panel = pipeline.inspect_panel(tmp_path, partitions=[partition(p)], approved_use=USE)
    value = deepcopy(panel)
    if change == "scope":
        value["rows"][0]["tier"] = "T2"
    elif change == "duplicate":
        value["rows"].append(value["rows"][0])
    elif change == "count":
        value["rows"][0]["weekly_shares"] = True
    elif change == "coverage":
        value["partitions"][0]["publication"]["coverage"]["row_count"] += 1
    elif change == "identity":
        value["rows"][0]["identity_basis"] = "UNKNOWN"
    else:
        value["format"] = "finra-otc-local-panel/1"
    with pytest.raises(ValueError):
        derive_features(value)
    assert panel == pipeline.inspect_panel(tmp_path, partitions=[partition(p)], approved_use=USE)


@pytest.mark.parametrize("p", PROFILES, ids=lambda p: p.product + "-" + p.tier)
def test_revisions_removals_empty_and_revival_use_selected_membership(tmp_path, p):
    first = publish(tmp_path, p, [("XYZ", 9, 3, "PROVIDER_ID"), ("XYZ", 3, 0, "PROVIDER_ID")])
    original = gold(tmp_path, [p])
    repeated = publish(
        tmp_path, p, [("XYZ", "0009", "003", "PROVIDER_ID"), ("XYZ", 3, 0, "PROVIDER_ID")]
    )
    repeat_rows = population(gold(tmp_path, [p]), p.product, tier=p.tier)["participants"]
    assert all(r["capture_id"] == first["capture_id"] for r in repeat_rows)
    assert all(r["membership_capture_id"] == repeated["capture_id"] for r in repeat_rows)
    assert any(r["weekly_shares_text"] == "0009" for r in repeat_rows)
    corrected = publish(tmp_path, p, [("XYZ", 6, 2, "PROVIDER_ID"), ("XYZ", 3, 0, "PROVIDER_ID")])
    assert population(gold(tmp_path, [p]), p.product, tier=p.tier)["average_trade_size"] == ratio(
        9, 2
    )
    publish(tmp_path, p, [("XYZ", 9, 3, "PROVIDER_ID"), ("XYZ", 3, 0, "PROVIDER_ID")])
    publish(tmp_path, p, [("XYZ", 9, 3, "PROVIDER_ID")])
    assert population(gold(tmp_path, [p]), p.product, tier=p.tier)["weekly_shares"] == "9"
    publish(tmp_path, p, [])
    assert gold(tmp_path, [p])["populations"] == gold(tmp_path, [p])["combined"] == []
    publish(tmp_path, p, [("XYZ", 9, 3, "PROVIDER_ID"), ("XYZ", 3, 0, "PROVIDER_ID")])
    assert population(gold(tmp_path, [p]), p.product, tier=p.tier)["weekly_shares"] == "12"
    assert (
        gold(tmp_path, [p], as_of=first["captured_at"], as_of_sequence=first["capture_sequence"])
        == original
    )
    historical = gold(
        tmp_path, [p], as_of=corrected["captured_at"], as_of_sequence=corrected["capture_sequence"]
    )
    assert population(historical, p.product, tier=p.tier)["average_trade_size"] == ratio(9, 2)
    before = gold(tmp_path, [p], as_of="2000-01-01T00:00:00Z")
    assert before["status"] == "UNAVAILABLE_FIXTURE" and before["populations"] == []


@pytest.mark.parametrize("p", PROFILES, ids=lambda p: p.product + "-" + p.tier)
def test_equal_clock_sequence_cutoffs_match_inspect(tmp_path, p):
    from test_otc_versions import archived

    stamp = datetime(2026, 11, 16, 15, tzinfo=UTC)
    a = archived(tmp_path, p, payload(p), stamp)
    pipeline.publish_capture(tmp_path, a["capture_id"], approved_use=USE)
    b = archived(tmp_path, p, payload(p).replace(b"12345678901234567890", b"7"), stamp)
    pipeline.publish_capture(tmp_path, b["capture_id"], approved_use=USE)
    other = 9007199254740993 if p.product == "ATS_WEEKLY_DETAIL" else 7
    for capture, expected in [(a, 12345678901234567890 + other), (b, 7 + other)]:
        cutoff = {"as_of": stamp, "as_of_sequence": capture["capture_sequence"]}
        value = gold(tmp_path, [p], **cutoff)
        assert value == derive_features(
            pipeline.inspect_panel(tmp_path, partitions=[partition(p)], approved_use=USE, **cutoff)
        )
        assert value["populations"][0]["weekly_shares"] == str(expected)


@pytest.mark.parametrize("failure", ["partial", "unverified", "rejected"])
def test_failed_refresh_retains_features_and_exposes_attempt_status(tmp_path, failure):
    a, b = profile(), profile("NON_ATS_WEEKLY_DETAIL")
    for p in (a, b):
        publish(tmp_path, p, [("XYZ", 7, 1, "PROVIDER_ID")])
    original = gold(tmp_path, [a, b])
    if failure == "partial":
        publish(tmp_path, a, [("XYZ", 99, 2, "PROVIDER_ID")], body_complete=False)
    elif failure == "unverified":
        run(tmp_path, a, expected_rows=None)
    else:
        run(tmp_path, a, expected_rows=99)
    value = gold(tmp_path, [a, b])
    assert value["status"] == "DEGRADED_FIXTURE"
    assert value["populations"] == original["populations"]
    assert value["combined"][0]["ats_share_fraction"] == ratio(7, 14)
    assert value["combined"][0]["coverage"][a.product]["latest_attempt_status"] == failure.upper()


def test_week_tier_and_symbol_variants_never_supply_counterparts(tmp_path):
    a, b = profile(), profile("NON_ATS_WEEKLY_DETAIL", "T2")
    publish(tmp_path, a, [("XYZ", 2, 1, "PROVIDER_ID"), ("xyz", 3, 1, "PROVIDER_ID")])
    publish(tmp_path, b, [("XYZ", 100, 2, "PROVIDER_ID")])
    other_week = Partition(date(2026, 10, 26), "NON_ATS_WEEKLY_DETAIL", "T1")
    pipeline.run_fixture(
        tmp_path,
        payload=raw_rows(profile("NON_ATS_WEEKLY_DETAIL"), [("XYZ", 1000, 3, "PROVIDER_ID")]),
        partition=other_week,
        manifest=MANIFEST,
        approved_use=USE,
        expected_rows=1,
    )
    selected = [partition(a), partition(b), other_week]
    value = pipeline.gold_panel(tmp_path, partitions=selected, approved_use=USE)
    assert [p["weekly_shares"] for p in value["populations"]] == ["2", "3", "100", "1000"]
    assert all(p["status"] == "WITHHELD_COVERAGE" for p in value["combined"])
    reverse = pipeline.gold_panel(tmp_path, partitions=list(reversed(selected)), approved_use=USE)
    assert (
        reverse["populations"] == value["populations"] and reverse["combined"] == value["combined"]
    )
    assert reverse["partitions"] == list(reversed(value["partitions"]))


def test_sums_can_exceed_source_token_precision_and_zero_numerator_is_defined(tmp_path):
    p = profile()
    publish(
        tmp_path, p, [("XYZ", 10**38 - 1, 3, "PROVIDER_ID"), ("XYZ", 10**38 - 1, 0, "PROVIDER_ID")]
    )
    value = population(gold(tmp_path, [p]), p.product)
    assert value["weekly_shares"] == str(2 * (10**38 - 1))
    assert value["average_trade_size"] == ratio(2 * (10**38 - 1), 3)
    publish(tmp_path, p, [("XYZ", 0, 2, "PROVIDER_ID")])
    value = population(gold(tmp_path, [p]), p.product)
    assert value["average_trade_size"] == ratio(0, 2)
    assert value["ratio_status"] == {"average_trade_size": "DEFINED"}
    assert value["participants"][0]["ratio_status"]["share_fraction"] == "ZERO_DENOMINATOR"


def test_admission_precedes_read_and_sqlite_gold_opens_no_sockets(tmp_path, monkeypatch):
    import socket

    from market_data_pipeline.pipelines.finra_otc_transparency.io import warehouse

    def forbidden(*a, **kw):
        raise AssertionError("unexpected I/O")

    with monkeypatch.context() as m:
        m.setattr(warehouse, "_root", forbidden)
        with pytest.raises(ValueError):
            pipeline.gold_panel(tmp_path, partitions=[partition(profile())], approved_use={})
    run(tmp_path)
    monkeypatch.setattr(socket, "socket", forbidden)
    files = fingerprint(tmp_path)
    assert gold(tmp_path, [profile()])["populations"]
    assert fingerprint(tmp_path) == files


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_rows": 0},
        {"max_rows": True},
        {"max_rows": 10001},
        {"max_rows": 2},
        {"as_of_sequence": 1},
        {"as_of": "2026-01-01"},
        {"as_of": "2026-01-01T00:00:00Z", "as_of_sequence": -1},
    ],
)
def test_reader_limits_and_cutoffs_fail_closed(tmp_path, kwargs):
    run(tmp_path)
    files = fingerprint(tmp_path)
    with pytest.raises(ValueError):
        gold(tmp_path, [profile()], **kwargs)
    assert fingerprint(tmp_path) == files


def test_gold_rejects_legacy_without_mutating_or_changing_inspect(tmp_path):
    from test_otc_migration import restore_legacy

    root = tmp_path / "legacy"
    restore_legacy(root)
    before = pipeline.inspect_panel(root, partitions=[partition(profile())], approved_use=USE)
    files = fingerprint(root)
    with pytest.raises(ValueError, match="migrat"):
        gold(root, [profile()])
    assert (
        pipeline.inspect_panel(root, partitions=[partition(profile())], approved_use=USE) == before
    )
    assert fingerprint(root) == files
    pipeline.migrate_warehouse(root, approved_use=USE)
    assert gold(root, [profile()])["populations"]


def test_cli_gold_roundtrip_acknowledgment_cutoff_and_sanitized_errors(tmp_path):
    from test_otc_cli import invoke

    first = run(tmp_path)
    args = ["gold", "--root", tmp_path, "--partition", "2026-10-19:ATS_WEEKLY_DETAIL:T1"]
    assert invoke(*args).returncode == 2  # required fixture acknowledgment
    result = invoke(
        *args,
        "--invented-fixture",
        "--as-of",
        first["captured_at"],
        "--as-of-sequence",
        first["capture_sequence"],
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == gold(tmp_path, [profile()])
    result = invoke(*args, "--invented-fixture", "--max-rows", 2)
    assert result.returncode == 1 and json.loads(result.stderr) == {
        "status": "ERROR",
        "error": "OTC_LOCAL_OPERATION_FAILED",
    }
    run(tmp_path, expected_rows=None)
    result = invoke(*args, "--invented-fixture")
    assert result.returncode == 2 and json.loads(result.stdout)["status"] == "DEGRADED_FIXTURE"


def test_gold_output_budget_is_checked_without_storage_changes(tmp_path, monkeypatch):
    from market_data_pipeline.pipelines.finra_otc_transparency.data import gold as transform

    run(tmp_path)
    panel = pipeline.inspect_panel(tmp_path, partitions=[partition(profile())], approved_use=USE)
    files = fingerprint(tmp_path)
    monkeypatch.setattr(transform, "MAX_BYTES", len(transform.encoded(panel)))
    with pytest.raises(ValueError, match="output exceeds"):
        derive_features(panel)
    assert fingerprint(tmp_path) == files


def test_pure_limits_and_duplicate_selection(tmp_path):
    run(tmp_path)
    panel = pipeline.inspect_panel(tmp_path, partitions=[partition(profile())], approved_use=USE)
    for field, replacement in [
        ("rows", panel["rows"] * 3334),
        ("partitions", panel["partitions"] * 313),
        ("partitions", panel["partitions"] * 2),
    ]:
        copy = {**panel, field: replacement}
        with pytest.raises(ValueError):
            derive_features(copy)


@pytest.mark.parametrize(
    "field,value",
    [
        ("weekly_shares", "01"),
        ("weekly_shares_text", "-1"),
        ("weekly_trades_text", "1.0"),
        ("membership_capture_id", "other"),
        ("membership_sequence", True),
        ("membership_receipt_sha256", "other"),
        ("membership_captured_at", "2000-01-01T00:00:00.000000Z"),
        ("first_seen_at", "2000-01-01T00:00:00.000000Z"),
        ("capture_sequence", 99999),
        ("scope_id", "wrong"),
        ("schema_profile", "wrong"),
        ("origin", "LIVE"),
        ("identifier_kind", "CRD"),
        ("provider_update_date", "2026-11-09T00:00:00Z"),
    ],
)
def test_pure_transform_rejects_inconsistent_tokens_clocks_identity_and_membership(
    tmp_path, field, value
):
    run(tmp_path)
    panel = pipeline.inspect_panel(tmp_path, partitions=[partition(profile())], approved_use=USE)
    panel["rows"][0][field] = value
    with pytest.raises(ValueError):
        derive_features(panel)


def test_pure_transform_reconciles_attribution_and_source_status(tmp_path):
    run(tmp_path)
    panel = pipeline.inspect_panel(tmp_path, partitions=[partition(profile())], approved_use=USE)
    bad = deepcopy(panel)
    bad["partitions"][0]["publication"]["coverage"]["attribution_rows"]["UNKNOWN"] = 1
    with pytest.raises(ValueError):
        derive_features(bad)
    bad = {**panel, "status": "UNAVAILABLE_FIXTURE"}
    with pytest.raises(ValueError):
        derive_features(bad)


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "FAILED"),
        ("tier", "T2"),
        ("captured_at", "9999-12-31T23:59:59Z"),
        ("capture_sequence", True),
        ("capture_sequence", 1.0),
        ("capture_sequence", 0),
        ("capture_sequence", 100001),
        ("capture_id", "other"),
        ("receipt_sha256", "other"),
        ("origin", "LIVE"),
    ],
)
def test_latest_attempt_cannot_contradict_selected_publication(tmp_path, field, value):
    run(tmp_path)
    panel = pipeline.inspect_panel(tmp_path, partitions=[partition(profile())], approved_use=USE)
    panel["partitions"][0]["latest_attempt"][field] = value
    with pytest.raises(ValueError):
        derive_features(panel)


def test_unpublished_attempt_still_requires_scope_canonical_clock_and_no_false_success(tmp_path):
    run(tmp_path, expected_rows=None)
    panel = pipeline.inspect_panel(tmp_path, partitions=[partition(profile())], approved_use=USE)
    for field, value in [
        ("status", "PUBLISHED"),
        ("status", "FAKE"),
        ("tier", "T2"),
        ("captured_at", "not-a-clock"),
        ("capture_sequence", True),
    ]:
        bad = deepcopy(panel)
        bad["partitions"][0]["latest_attempt"][field] = value
        with pytest.raises(ValueError):
            derive_features(bad)


def test_migrated_deferred_attempt_preserves_prior_complete_gold_at_cutoff(tmp_path):
    from test_otc_migration import restore_legacy

    root = tmp_path / "legacy"
    fixture = restore_legacy(root)
    pipeline.migrate_warehouse(root, approved_use=USE)
    deferred = fixture["attempts"][1]
    bound = {"as_of": deferred["captured_at"], "as_of_sequence": deferred["capture_sequence"]}
    inspected = pipeline.inspect_panel(
        root, partitions=[partition(profile())], approved_use=USE, **bound
    )
    assert inspected["partitions"][0]["latest_attempt"]["status"] == "REPLACEMENT_DEFERRED"
    value = gold(root, [profile()], **bound)
    assert value == derive_features(inspected)
    assert value["status"] == "DEGRADED_FIXTURE" and value["populations"]


@pytest.mark.parametrize("prior_publication", [False, True])
def test_out_of_order_attempt_cutoff_uses_only_committed_membership(tmp_path, prior_publication):
    from test_otc_versions import archived

    p = profile()
    stamp = datetime(2026, 11, 16, 15, tzinfo=UTC)
    if prior_publication:
        first = archived(tmp_path, p, payload(p), stamp)
        pipeline.publish_capture(tmp_path, first["capture_id"], approved_use=USE)
    older = archived(tmp_path, p, payload(p), stamp)
    newer = archived(tmp_path, p, payload(p).replace(b"12345678901234567890", b"7"), stamp)
    pipeline.publish_capture(tmp_path, newer["capture_id"], approved_use=USE)
    assert (
        pipeline.publish_capture(tmp_path, older["capture_id"], approved_use=USE)["status"]
        == "OUT_OF_ORDER"
    )
    bound = {"as_of": stamp, "as_of_sequence": older["capture_sequence"]}
    inspected = pipeline.inspect_panel(
        tmp_path, partitions=[partition(p)], approved_use=USE, **bound
    )
    value = gold(tmp_path, [p], **bound)
    assert value == derive_features(inspected)
    assert value["partitions"][0]["latest_attempt"]["status"] == "OUT_OF_ORDER"
    assert value["status"] == ("DEGRADED_FIXTURE" if prior_publication else "UNAVAILABLE_FIXTURE")
    assert bool(value["populations"]) is prior_publication
