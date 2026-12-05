"""Additional FINRA copies retain the native internal-export admission boundary."""

from market_data_pipeline.pipelines.finra_short_sale_volume import publication, research_export
from market_data_pipeline.pipelines.finra_short_sale_volume.data.snapshot import (
    DEFAULT_BYTES,
    DEFAULT_ROWS,
)
from market_data_pipeline.pipelines.finra_short_sale_volume.io.parquet import table
from market_data_pipeline.shared.exports import deliver


def validate(settings, manifest, approved_use, operation):
    if settings is not None and settings.enabled:
        research_export._gate(
            manifest,
            approved_use,
            operation,
            "invented_fixture" if operation == "fixture" else research_export.PURPOSE,
        )


def tables(
    root,
    result,
    manifest,
    approved_use,
    operation,
    *,
    max_rows=DEFAULT_ROWS,
    max_bytes=DEFAULT_BYTES,
):
    rights = research_export._gate(
        manifest,
        approved_use,
        operation,
        "invented_fixture" if operation == "fixture" else research_export.PURPOSE,
    )
    selected = publication.read(
        root,
        manifest,
        approved_use=approved_use,
        operation=operation,
        max_rows=max_rows,
        max_bytes=max_bytes,
    )
    if (
        selected["generation_id"] != result["generation_id"]
        or selected["state"] != "PUBLISHED"
        or selected["recovery_required"]
    ):
        raise ValueError("FINRA additional export selected another generation")
    value = research_export._project(selected, rights)
    return {
        "research": table("research", value["rows"], max_rows=max_rows, max_bytes=max_bytes),
        "silver": table("silver", value["versions"], max_rows=max_rows, max_bytes=max_bytes),
    }, {k: v for k, v in value.items() if k not in ("rows", "versions")}


def after_run(
    result,
    settings,
    *,
    root,
    manifest,
    approved_use,
    operation,
    max_rows=DEFAULT_ROWS,
    max_bytes=DEFAULT_BYTES,
):
    if result.get("state") != "PUBLISHED" or result["recovery_required"]:
        return result
    return deliver(
        result,
        settings,
        pipeline="finra-short-sale-volume",
        root=root,
        load_tables=lambda: tables(
            root,
            result,
            manifest,
            approved_use,
            operation,
            max_rows=max_rows,
            max_bytes=max_bytes,
        ),
    )
