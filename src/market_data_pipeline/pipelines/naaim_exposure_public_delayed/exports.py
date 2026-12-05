"""Additional delayed NAAIM research copies; caller holds the source writer lock."""

import pyarrow as pa

from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import (
    ATTRIBUTION,
    DELAY_METADATA,
)
from market_data_pipeline.pipelines.naaim_exposure_public_delayed.research_export import (
    _current_versions,
    _verify_gold,
)
from market_data_pipeline.shared.exports import deliver


def validate(settings):
    if settings is not None and settings.enabled and not settings.research_use_reference:
        raise ValueError("NAAIM additional exports require research_use_reference")


def tables(root, result, settings):
    validate(settings)
    observations = _current_versions(root)
    _verify_gold(root, observations)
    table = pa.Table.from_pylist(
        observations,
        schema=pa.schema(
            [(name, pa.string()) for name in ("as_of_date", "capture_id", "first_seen_at", "value")]
        ),
    )
    return {"observations": table}, dict(
        dataset="naaim-exposure-index-public-delayed",
        attribution=ATTRIBUTION,
        knowledge_basis="CURRENT_VINTAGE",
        authorized_research_use_reference=settings.research_use_reference,
        run_id=result["run_id"],
        capture_id=result["capture_id"],
        **DELAY_METADATA,
    )


def after_run(result, settings, *, root):
    return deliver(
        result,
        settings,
        pipeline="naaim-exposure-index-public-delayed",
        root=root,
        load_tables=lambda: tables(root, result, settings),
    )
