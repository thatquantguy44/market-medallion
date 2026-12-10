"""OTC-AC10 pure frozen Gold validation and four-table logical views."""

from market_data_pipeline.pipelines.finra_otc_transparency.data.gold import derive_features
from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import encoded

CONTRACT = "finra-otc-parquet/1"
TABLES = ("participants", "populations", "combined", "coverage")
MAX_ROWS = 10000
MAX_BYTES = 64 * 1024**2
METADATA_BYTES = 1024**2
FEATURES = {"average_trade_size", "share_fraction", "trade_fraction", "ratio_status"}


def limits(max_rows, max_bytes):
    if (
        type(max_rows) is not int
        or not 1 <= max_rows <= MAX_ROWS
        or type(max_bytes) is not int
        or not 1 <= max_bytes <= MAX_BYTES
    ):
        raise ValueError("OTC snapshot budget is outside its finite bounds")


def validate(gold, *, max_rows=MAX_ROWS, max_bytes=MAX_BYTES):
    limits(max_rows, max_bytes)
    try:
        if not isinstance(gold, dict) or gold.get("status") != "COMPLETE_FIXTURE":
            raise ValueError("OTC snapshot requires complete fixture partitions")
        populations, combined, partitions = (
            gold[k] for k in ("populations", "combined", "partitions")
        )
        if any(not isinstance(v, list) for v in (populations, combined, partitions)):
            raise ValueError("OTC snapshot Gold shape is invalid")
        if (
            len(populations) > max_rows
            or len(combined) > max_rows
            or len(partitions) > 312
            or sum(len(p["participants"]) for p in populations) > max_rows
            or len(encoded(gold)) > max_bytes
        ):
            raise ValueError("OTC snapshot row/byte budget exceeded")
        panel = dict(
            format="finra-otc-local-panel/2",
            **{
                k: gold[k]
                for k in ("origin", "source_conformance", "knowledge_basis", "status", "partitions")
            },
            rows=[
                {k: v for k, v in row.items() if k not in FEATURES}
                for p in populations
                for row in p["participants"]
            ],
        )
        if derive_features(panel) != gold:
            raise ValueError("OTC frozen Gold differs from exact source features")
    except (KeyError, TypeError, AttributeError, RecursionError):
        raise ValueError("OTC snapshot Gold is malformed") from None
    return gold


def views(gold, *, max_rows=MAX_ROWS, max_bytes=MAX_BYTES):
    validate(gold, max_rows=max_rows, max_bytes=max_bytes)
    return dict(
        participants=[r for p in gold["populations"] for r in p["participants"]],
        populations=[
            {k: v for k, v in p.items() if k != "participants"} for p in gold["populations"]
        ],
        combined=gold["combined"],
        coverage=gold["partitions"],
    )
