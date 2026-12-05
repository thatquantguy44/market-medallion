"""Delivery of a specific reviewed immutable presidential research generation."""

from market_data_pipeline.pipelines.presidential_research.publication import _read_generation
from market_data_pipeline.shared.exports import deliver, json_records


def tables(root, result):
    selected = _read_generation(root, result["snapshotId"], result["catalogSha256"])
    output, datasets, bindings = {}, {}, {}
    for entry, view in zip(selected["catalog"]["datasets"], selected["datasets"], strict=True):
        key = entry["selectionKey"]
        name = key.replace("-", "_")
        if name in output:
            raise ValueError("duplicate presidential export table")
        output[name] = json_records(view["dataset"]["windows"])
        bindings[key] = name
        datasets[name] = dict(
            native_manifest=view["manifest"],
            **{k: v for k, v in view["dataset"].items() if k != "windows"},
        )
    output["artifacts"] = json_records(selected["catalog"]["artifacts"])
    return output, dict(catalog=selected["catalog"], datasets=datasets, table_bindings=bindings)


def after_run(result, settings, *, root):
    return deliver(
        result,
        settings,
        pipeline="presidential-research",
        root=root,
        load_tables=lambda: tables(root, result),
    )
