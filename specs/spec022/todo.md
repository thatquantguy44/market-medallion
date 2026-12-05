# Tasks — Per-pipeline additional exports

## EXP-T01 — Validate independent settings and atomically deliver tables

- [x] Define disabled-by-default per-pipeline settings, directories and file type.
- [x] Implement Parquet/CSV/JSONL serialization, sidecars and atomic destination generations.
- [x] Test exact values, bounds, path rejection, partial destination failures and old pointers.

## EXP-T02 — Connect automatic pipeline exports

- [x] Integrate all eight source-owned successful run/publication boundaries.
- [x] Wire per-pipeline config, CLI and applicable Dagster settings without activation.
- [x] Preserve native use gates, status, lineage and disabled behavior.

## EXP-T03 — Verify and reconcile delivery

- [x] Test all producers offline and full regression/source-wheel behavior.
- [x] Complete fresh final EGM review; preserve actual returns and finding resolutions.
- [x] Update pipeline/spec/config guides, Dagster master and fresh staged handoff.
