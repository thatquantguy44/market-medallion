"""OTC-AC09 exact, coverage-scoped features over a selected v2 fixture panel.

No storage or source access. The warehouse reader verifies selected snapshot and
referenced version seals; this transform validates their feature composition.
"""

from collections import Counter, defaultdict
from copy import deepcopy

from market_data_pipeline.pipelines.finra_otc_transparency.catalog import (
    profile_for,
    select_partitions,
)
from market_data_pipeline.pipelines.finra_otc_transparency.data.identity import (
    participant_identity,
    require_unique_participants,
)
from market_data_pipeline.pipelines.finra_otc_transparency.data.panel import BASES
from market_data_pipeline.pipelines.finra_otc_transparency.data.versions import (
    CONTENT_FIELDS,
    LINEAGE_FIELDS,
    TOKEN_FIELDS,
    source_clocks,
    tokens,
)
from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import (
    MAX_SEQUENCES,
    clock_text,
    encoded,
)

PRODUCTS = ("ATS_WEEKLY_DETAIL", "NON_ATS_WEEKLY_DETAIL")
MAX_BYTES = 64 * 1024 * 1024
_SCOPE = ("reporting_week_start", "product", "tier")
_ROW_FIELDS = (
    CONTENT_FIELDS
    | set(LINEAGE_FIELDS)
    | set(TOKEN_FIELDS)
    | {
        "first_seen_at",
        "version_id",
        "content_sha256",
        "membership_capture_id",
        "membership_sequence",
        "membership_captured_at",
        "membership_receipt_sha256",
    }
)


def exact_ratio(numerator: int, denominator: int) -> dict | None:
    """Retain actual integer quantities, unreduced; an undefined ratio is null."""
    if any(type(v) is not int or v < 0 for v in (numerator, denominator)):
        raise ValueError("OTC ratios require nonnegative integer counts")
    return {"numerator": str(numerator), "denominator": str(denominator)} if denominator else None


def _ratios(**values):
    result = {name: exact_ratio(n, d) for name, (n, d) in values.items()}
    return {
        **result,
        "ratio_status": {
            name: "DEFINED" if value is not None else "ZERO_DENOMINATOR"
            for name, value in result.items()
        },
    }


def _key(value):
    return tuple(value[k] for k in _SCOPE)


def _count(value):
    if type(value) is not int or value < 0:
        raise ValueError("OTC coverage requires nonnegative integer counts")
    return value


def _sequence(value):
    if not 1 <= _count(value) <= MAX_SEQUENCES:
        raise ValueError("OTC capture sequence is outside 1..100000")
    return value


def _attempt(item):
    latest, pub = item["latest_attempt"], item["publication"]
    if latest is None:
        if pub is not None:
            raise ValueError("OTC selected publication has no latest attempt")
        return
    if (
        not isinstance(latest, dict)
        or _key(latest) != _key(item["partition"])
        or latest["origin"] != "INVENTED_FIXTURE"
        or latest["status"]
        not in (
            "PUBLISHED",
            "PENDING",
            "FAILED",
            "UNVERIFIED",
            "REJECTED",
            "PARTIAL",
            "MISSING",
            "OUT_OF_ORDER",
            "REPLACEMENT_DEFERRED",
        )
    ):
        raise ValueError("OTC latest attempt has incompatible scope or status")
    clock_text(latest["captured_at"])
    _sequence(latest["capture_sequence"])
    if pub is None:
        if latest["status"] == "PUBLISHED":
            raise ValueError("OTC published attempt has no selected membership")
        return
    if latest["capture_id"] == pub["capture_id"]:
        if latest["status"] != "PUBLISHED" or any(
            pub.get(k) != v for k, v in latest.items() if k not in ("status", "reason")
        ):
            raise ValueError("OTC latest success contradicts selected publication")
    elif (
        latest["status"] == "PUBLISHED"
        or latest["capture_sequence"] <= pub["capture_sequence"]
        or latest["captured_at"] < pub["captured_at"]
    ):
        raise ValueError("OTC latest attempt contradicts selected publication order")


def _validate(panel):
    if (
        not isinstance(panel, dict)
        or set(panel)
        != {
            "format",
            "origin",
            "source_conformance",
            "knowledge_basis",
            "status",
            "partitions",
            "rows",
        }
        or panel["format"] != "finra-otc-local-panel/2"
        or panel["origin"] != "INVENTED_FIXTURE"
        or panel["source_conformance"] != "NOT_CHECKED"
        or panel["knowledge_basis"] != "OBSERVED_CAPTURE"
        or not isinstance(panel["partitions"], list)
        or not isinstance(panel["rows"], list)
        or len(panel["rows"]) > 10000
    ):
        raise ValueError(
            "OTC Gold requires a bounded v2 invented-fixture panel; "
            "migrate legacy storage explicitly"
        )
    if len(encoded(panel)) > MAX_BYTES:
        raise ValueError("OTC Gold input exceeds 64 MiB")
    items = panel["partitions"]
    selected = select_partitions([item["partition"] for item in items])
    publications = {}
    grouped = defaultdict(list)
    for item, p in zip(items, selected, strict=True):
        if set(item) != {"partition", "publication", "latest_attempt"}:
            raise ValueError("OTC partition descriptor differs from the panel contract")
        _attempt(item)
        pub = item["publication"]
        if pub is not None:
            coverage = pub["coverage"]
            if (
                _key(pub) != _key(item["partition"])
                or pub["schema_profile"] != profile_for(p.product, p.tier).schema_profile
                or pub["origin"] != "INVENTED_FIXTURE"
                or pub["status"] != "PUBLISHED"
                or coverage["status"] not in ("COMPLETE_FIXTURE", "COMPLETE_EMPTY_FIXTURE")
                or coverage["origin"] != "INVENTED_FIXTURE"
                or coverage["source_conformance"] != "NOT_CHECKED"
            ):
                raise ValueError("OTC publication lacks consistent complete fixture coverage")
            clock_text(pub["captured_at"])
            _sequence(pub["capture_sequence"])
        publications[_key(item["partition"])] = (item, p)
    identities = defaultdict(list)
    for row in panel["rows"]:
        if not isinstance(row, dict) or set(row) != _ROW_FIELDS:
            raise ValueError("OTC Gold row differs from the canonical membership contract")
        key = _key(row)
        if key not in publications or publications[key][0]["publication"] is None:
            raise ValueError("OTC row is outside selected published partitions")
        item, p = publications[key]
        pub = item["publication"]
        if (
            row["scope_id"] != p.scope_id
            or row["schema_profile"] != profile_for(p.product, p.tier).schema_profile
            or row["origin"] != "INVENTED_FIXTURE"
            or row["tier_raw"] != p.tier
            or row["membership_capture_id"] != pub["capture_id"]
            or _sequence(row["membership_sequence"]) != pub["capture_sequence"]
            or row["membership_captured_at"] != pub["captured_at"]
            or row["membership_receipt_sha256"] != pub["receipt_sha256"]
            or row["first_seen_at"] != row["captured_at"]
            or _sequence(row["capture_sequence"]) > pub["capture_sequence"]
            or row["captured_at"] > pub["captured_at"]
        ):
            raise ValueError("OTC row scope or selected membership lineage is inconsistent")
        clock_text(row["captured_at"])
        source_clocks(row)
        tokens(row)
        identity = participant_identity(
            partition=p,
            schema_profile=row["schema_profile"],
            route="invented_fixture",
            participant_name_raw=row["participant_name_raw"],
            mpid=row["mpid"],
            firm_crd=row["firm_crd"],
            attribution="AGGREGATED" if row["identity_basis"] == "AGGREGATED" else "REPORTED",
        )
        if (identity.require_key(), identity.identity_basis, identity.identifier_kind) != (
            row["participant_key"],
            row["identity_basis"],
            row["identifier_kind"],
        ):
            raise ValueError("OTC participant identity differs from its captured evidence")
        identities[key].append((row["symbol_raw"], identity))
        grouped[key].append(row)
    for key, (item, _) in publications.items():
        rows = grouped[key]
        require_unique_participants(identities[key])
        pub = item["publication"]
        if pub is None:
            continue
        coverage = pub["coverage"]
        bases = Counter(r["identity_basis"] for r in rows)
        if (
            _count(pub["row_count"]) != len(rows)
            or _count(coverage["row_count"]) != len(rows)
            or coverage["status"] != ("COMPLETE_FIXTURE" if rows else "COMPLETE_EMPTY_FIXTURE")
            or set(coverage["attribution_rows"]) != set(BASES)
            or any(_count(coverage["attribution_rows"][basis]) != bases[basis] for basis in BASES)
        ):
            raise ValueError("OTC population coverage differs from selected membership")
    published = sum(item["publication"] is not None for item in items)
    expected = (
        "UNAVAILABLE_FIXTURE"
        if not published
        else "PARTIAL_FIXTURE"
        if published < len(items)
        else "DEGRADED_FIXTURE"
        if any(i["latest_attempt"]["capture_id"] != i["publication"]["capture_id"] for i in items)
        else "COMPLETE_FIXTURE"
    )
    if panel["status"] != expected:
        raise ValueError("OTC panel status contradicts selected coverage")
    return publications, grouped


def _totals(rows):
    return sum(int(r["weekly_shares"]) for r in rows), sum(int(r["weekly_trades"]) for r in rows)


def _population(scope, symbol, pub, rows):
    shares, trades = _totals(rows)
    attribution = {}
    for basis in BASES:
        members = [r for r in rows if r["identity_basis"] == basis]
        s, t = _totals(members)
        attribution[basis] = {
            "row_count": len(members),
            "weekly_shares": str(s),
            "weekly_trades": str(t),
            **_ratios(share_fraction=(s, shares), trade_fraction=(t, trades)),
        }
    return {
        "partition": dict(zip(_SCOPE, scope, strict=True)),
        "symbol_raw": symbol,
        "scope_id": rows[0]["scope_id"],
        "schema_profile": rows[0]["schema_profile"],
        "weekly_shares": str(shares),
        "weekly_trades": str(trades),
        **_ratios(average_trade_size=(shares, trades)),
        "coverage": {
            "status": pub["coverage"]["status"],
            "row_count": len(rows),
            "publication_capture_id": pub["capture_id"],
            "publication_sequence": pub["capture_sequence"],
            "attribution": attribution,
        },
        "participants": [
            {
                **row,
                **_ratios(
                    average_trade_size=(int(row["weekly_shares"]), int(row["weekly_trades"])),
                    share_fraction=(int(row["weekly_shares"]), shares),
                    trade_fraction=(int(row["weekly_trades"]), trades),
                ),
            }
            for row in sorted(rows, key=lambda r: r["participant_key"])
        ],
    }


def _combined(week, tier, symbol, publications, populations):
    coverage = {}
    selected = []
    for product in PRODUCTS:
        entry = publications.get((week, product, tier))
        item = entry[0] if entry else None
        pub = item["publication"] if item else None
        population = populations.get((week, product, tier, symbol))
        coverage[product] = {
            "status": (
                "NOT_REQUESTED"
                if item is None
                else "UNAVAILABLE_FIXTURE"
                if pub is None
                else "SYMBOL_NOT_REPORTED"
                if population is None
                else "COMPLETE_FIXTURE"
            ),
            "source_coverage_status": pub["coverage"]["status"] if pub else None,
            "publication_capture_id": pub["capture_id"] if pub else None,
            "publication_sequence": pub["capture_sequence"] if pub else None,
            "membership_captured_at": pub["captured_at"] if pub else None,
            "latest_attempt_status": item["latest_attempt"]["status"]
            if item and item["latest_attempt"]
            else None,
            "symbol_row_count": len(population["participants"])
            if population
            else 0
            if pub
            else None,
        }
        selected.append(population)
    metrics = {k: None for k in ("ats_share_fraction", "ats_trade_fraction", "average_trade_size")}
    shares = trades = None
    available = all(p is not None for p in selected)
    if available:
        a, b = selected
        shares = int(a["weekly_shares"]) + int(b["weekly_shares"])
        trades = int(a["weekly_trades"]) + int(b["weekly_trades"])
        metrics = _ratios(
            ats_share_fraction=(int(a["weekly_shares"]), shares),
            ats_trade_fraction=(int(a["weekly_trades"]), trades),
            average_trade_size=(shares, trades),
        )
    else:
        metrics["ratio_status"] = dict.fromkeys(metrics, "WITHHELD_COVERAGE")
    return {
        "reporting_week_start": week,
        "tier": tier,
        "symbol_raw": symbol,
        "definition": "ATS_PLUS_NON_ATS_REPORTED_FIXTURE_DETAIL",
        "status": "AVAILABLE_FIXTURE" if available else "WITHHELD_COVERAGE",
        "coverage": coverage,
        "weekly_shares": str(shares) if available else None,
        "weekly_trades": str(trades) if available else None,
        **metrics,
    }


def derive_features(panel: dict) -> dict:
    """Derive deterministic features; selected snapshot coverage never implies freshness."""
    try:
        publications, rows_by_scope = _validate(panel)
        populations = {}
        for scope, rows in rows_by_scope.items():
            by_symbol = defaultdict(list)
            for row in rows:
                by_symbol[row["symbol_raw"]].append(row)
            for symbol, members in by_symbol.items():
                populations[(*scope, symbol)] = _population(
                    scope, symbol, publications[scope][0]["publication"], members
                )
        combined_keys = sorted({(week, tier, symbol) for week, _, tier, symbol in populations})
        result = {
            "format": "finra-otc-gold/1",
            "feature_version": "finra-otc-exact-features/1",
            **{k: panel[k] for k in ("origin", "source_conformance", "knowledge_basis", "status")},
            "partitions": deepcopy(panel["partitions"]),
            "populations": [populations[k] for k in sorted(populations)],
            "combined": [_combined(*key, publications, populations) for key in combined_keys],
        }
        if len(encoded(result)) > MAX_BYTES:
            raise ValueError("OTC Gold output exceeds 64 MiB")
        return result
    except (KeyError, TypeError, AttributeError, UnicodeError):
        raise ValueError("OTC Gold panel composition is malformed") from None
