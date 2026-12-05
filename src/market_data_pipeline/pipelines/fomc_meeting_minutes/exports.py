"""Pinned catalog delivery after the primary FOMC audit handler has completed."""

from market_data_pipeline.shared.exports import deliver, json_records


def tables(result, batch, manifest):
    pointers = result["pointers_after"]
    root = batch.cfg.root
    if not pointers["text"] or not pointers["chunk"]:
        raise ValueError("FOMC operation has no selected research catalogs")
    text = batch.text_catalog.read(manifest, root=root, catalog_id=pointers["text"])
    chunk = batch.chunk_catalog.read(manifest, root=root, catalog_id=pointers["chunk"])
    if (
        text["catalog_id"] != pointers["text"]
        or chunk["catalog_id"] != pointers["chunk"]
        or chunk["text_catalog_id"] != text["catalog_id"]
    ):
        raise ValueError("FOMC export catalog binding mismatch")
    chunks = []
    for selection in chunk["selections"]:
        selected = batch.chunks.read_set(selection["set_id"], root=root)
        chunks.extend(selected["chunks"])
    return dict(
        representations=json_records(text["representations"]),
        gaps=json_records(text["gaps"]),
        selections=json_records(chunk["selections"]),
        chunks=json_records(chunks),
    ), dict(
        text_catalog={k: v for k, v in text.items() if k not in ("representations", "gaps")},
        chunk_catalog={k: v for k, v in chunk.items() if k != "selections"},
        operation={k: result[k] for k in ("run_id", "status", "pointers_after")},
    )


def after_run(result, settings, *, batch, manifest):
    if result["status"] != "completed":
        return result
    return deliver(
        result,
        settings,
        pipeline="fomc-meeting-minutes",
        root=batch.cfg.root,
        load_tables=lambda: tables(result, batch, manifest),
    )
