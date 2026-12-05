"""Exact T09 research records at the successful triggering capture cutoff only."""

from market_data_pipeline.pipelines.finra_otc_transparency.catalog import select_partitions
from market_data_pipeline.pipelines.finra_otc_transparency.pipeline import gold_panel
from market_data_pipeline.shared.exports import deliver, json_records


def tables(root, result, approved_use):
    selection = [{k: result[k] for k in ("reporting_week_start", "product", "tier")}]
    value = gold_panel(
        root,
        partitions=select_partitions(selection),
        approved_use=approved_use,
        as_of=result["captured_at"],
        as_of_sequence=result["capture_sequence"],
    )
    if value["partitions"][0]["publication"]["capture_id"] != result["capture_id"]:
        raise ValueError("OTC additional export selected another publication")
    participants = [r for p in value["populations"] for r in p["participants"]]
    populations = [
        {k: v for k, v in p.items() if k != "participants"} for p in value["populations"]
    ]
    return dict(
        participants=json_records(participants),
        populations=json_records(populations),
        combined=json_records(value["combined"]),
    ), dict(
        **{k: v for k, v in value.items() if k not in ("populations", "combined")},
        triggering_capture_id=result["capture_id"],
    )


def after_run(result, settings, *, root, approved_use):
    if result["status"] != "PUBLISHED":
        return result
    return deliver(
        result,
        settings,
        pipeline="finra-otc-transparency",
        root=root,
        load_tables=lambda: tables(root, result, approved_use),
    )
