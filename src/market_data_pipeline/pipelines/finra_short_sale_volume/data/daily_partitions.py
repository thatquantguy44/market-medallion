"""SSV-AC16 pure daily grain, immutable identities and legacy logical ordering."""

from heapq import merge

from market_data_pipeline.pipelines.finra_short_sale_volume.data.api import _day
from market_data_pipeline.pipelines.finra_short_sale_volume.data.capture import digest
from market_data_pipeline.pipelines.finra_short_sale_volume.data.snapshot import FIELDS, fingerprint
from market_data_pipeline.pipelines.finra_short_sale_volume.registry import FACILITIES

LAYOUT = "finra-ssv-daily-partitions/1"
OBJECT = "finra-ssv-partition-object/1"
BUNDLE = "finra-ssv-partition-bundle/1"
CHOICES = ("auto", "legacy", "daily_partitions")
MAX_PARTITIONS = 4096


def validate_layout(value):
    if type(value) is not str or value not in CHOICES:
        raise ValueError("unsupported FINRA publication layout")
    return value


def request_scope(request):
    facilities = request["facility_ids"]
    if (
        not isinstance(facilities, list)
        or not facilities
        or any(type(f) is not str for f in facilities)
        or facilities != sorted(set(facilities))
        or not set(facilities) <= {f.id for f in FACILITIES}
    ):
        raise ValueError("invalid FINRA daily facility scope")
    return "scope_" + digest(facilities)


def grain(day, facility, request):
    scope = request_scope(request)
    if (
        type(day) is not str
        or _day(day).isoformat() != day
        or not request["earliest_trade_date"] <= day <= request["trade_date"]
        or facility not in [*request["facility_ids"], scope]
    ):
        raise ValueError("invalid FINRA daily partition grain")
    return day, facility


def capture_index(rows):
    result, sequences = {}, set()
    for row in rows:
        capture_id, sequence = row["capture_id"], row["capture_sequence"]
        if (
            type(capture_id) is not str
            or capture_id in result
            or type(sequence) is not int
            or sequence < 1
            or sequence in sequences
            or type(row["archived_at"]) is not str
        ):
            raise ValueError("invalid FINRA daily capture identity")
        result[capture_id] = row
        sequences.add(sequence)
    return result


def row_grain(name, row, captures, request):
    if name == "membership":
        if row["capture_id"] not in captures:
            raise ValueError("FINRA daily membership has no capture")
        source = captures[row["capture_id"]]
    else:
        source = row
    if name == "research":
        if row["facility_ids"] != request["facility_ids"]:
            raise ValueError("FINRA daily research scope differs")
        facility = request_scope(request)
    else:
        facility = source["facility_id"]
        if facility not in request["facility_ids"]:
            raise ValueError("FINRA daily row facility differs")
    return grain(source["trade_date"], facility, request)


def group_tables(projected):
    try:
        tables, request = projected["tables"], projected["request"]
        if set(tables) != set(FIELDS) or any(not isinstance(v, list) for v in tables.values()):
            raise ValueError("FINRA daily layout requires seven tables")
        captures = capture_index(tables["captures"])
        result = {}
        for name, rows in tables.items():
            for row in rows:
                key = row_grain(name, row, captures, request)
                result.setdefault(key, {}).setdefault(name, []).append(row)
                if len(result) > MAX_PARTITIONS:
                    raise ValueError("FINRA daily partition budget exceeded")
        return result
    except (KeyError, TypeError):
        raise ValueError("invalid FINRA daily projection") from None


def object_id(name, key, rows):
    return digest(dict(schema=fingerprint(name), trade_date=key[0], facility_key=key[1], rows=rows))


def assemble(groups, request):
    """Stable merging keeps capture/attempt order, including equal-clock ties."""
    try:
        keys = sorted(groups)
        if len(keys) > MAX_PARTITIONS:
            raise ValueError("FINRA daily partition budget exceeded")
        for key in keys:
            grain(*key, request)
            if not groups[key] or not set(groups[key]) <= set(FIELDS):
                raise ValueError("invalid FINRA daily table selection")

        def chunks(name):
            return [groups[key][name] for key in keys if name in groups[key]]

        def observed(row):
            return row["archived_at"], row["capture_sequence"]

        captured = list(merge(*chunks("captures"), key=observed))
        captures = capture_index(captured)
        for key in keys:
            for name, rows in groups[key].items():
                if not rows or any(row_grain(name, r, captures, request) != key for r in rows):
                    raise ValueError("FINRA daily object contains another partition")
        ordered = sorted(
            keys,
            key=lambda k: (
                k[0],
                request["facility_ids"].index(k[1])
                if k[1] in request["facility_ids"]
                else len(request["facility_ids"]),
            ),
        )
        tables = {
            "silver": list(
                merge(*chunks("silver"), key=lambda r: (r["first_seen_at"], r["capture_sequence"]))
            ),
            "gold": [r for key in ordered for r in groups[key].get("gold", [])],
            "research": [r for key in ordered for r in groups[key].get("research", [])],
            "coverage": [r for key in ordered for r in groups[key].get("coverage", [])],
            "captures": captured,
            "audit": list(merge(*chunks("audit"), key=observed)),
            "membership": list(
                merge(*chunks("membership"), key=lambda r: observed(captures[r["capture_id"]]))
            ),
        }
        return tables
    except (KeyError, TypeError):
        raise ValueError("invalid FINRA daily partition records") from None
