# Additional per-pipeline exports

Every implemented pipeline can make additional local copies automatically after
its native successful ingest/publication. Configure each pipeline separately.
Nothing is exported unless `enabled: true` is set for that pipeline.

```yaml
exports:
  enabled: true
  directories:
    - ../../exports/research
    - /absolute/path/to/another/directory
  file_type: parquet
```

Parquet is the default when file_type is omitted. Choose `csv` or `jsonl` when
needed. Relative directories are relative to the configuration file; `~` expands
to the user's home. One to sixteen distinct directories are supported. Use paths
outside the pipeline's native storage root. Duplicate/nested destinations, URLs,
unsafe names and symlink paths are rejected. Defaults bound one export to one
million aggregate rows and 256 MiB including data, manifest/schema/provenance
and pointer. Optional max_rows/max_bytes have ceilings ten million/512 MiB.

| Pipeline | Where to configure |
| --- | --- |
| AAII | exports in its existing --config YAML; [example](../../config/postgres.example.yml) |
| SEC fails to deliver | exports in its existing runtime [YAML](../../config/sec_fails_to_deliver/pipeline.example.yml) |
| Reg SHO thresholds | exports in its existing runtime [YAML](../../config/reg_sho_thresholds/pipeline.example.yml) |
| FINRA short-sale volume | exports in local/publication or acquisition [YAML](../../config/finra_short_sale_volume/README.md); copies follow successful publication, including the Dagster job |
| FOMC | exports in its existing runtime [YAML](../../config/fomc_meeting_minutes/pipeline.example.yml) |
| NAAIM delayed | --exports-config [YAML](../../config/naaim_exposure_public_delayed/exports.example.yml); existing research_use_reference required before enabling; remains paused |
| OTC transparency | --exports-config [YAML](../../config/finra_otc_transparency/exports.example.yml) on run/ingest-capture; invented fixtures only |
| Presidential research | --exports-config [YAML](../../config/presidential_research/exports.example.yml) on publish/publish-baseline |

Exports-only documents have exactly pipeline (the exact dataset ID from the
example) and exports. Runtime YAMLs retain their existing settings alongside the
optional exports block. No pipeline reads another pipeline's settings. Copies
for different pipelines can share a parent directory: each owns its dataset-ID
subdirectory. See [DAGSTER.md](../../DAGSTER.md) for the same configuration in jobs;
NAAIM/Presidential use exports_config_path there. Do not enable automation to use
this option; existing explicit live/use and pause controls remain in force.

Read `<directory>/<pipeline_id>/current.json`, then its generation/manifest. Each
generation has one file per table named `<table_name>.<file_type>`. The manifest
contains checksums, exact row counts, source coverage/rights/provenance and Arrow
schemas (base64 IPC). It is the schema sidecar for every format. Native typed
research tables retain their schemas. Rich JSON-native records use explicit
row_index and canonical record_json columns so complete nested ratios, source
versions, quality and coverage can be recovered without numeric inference.
Presidential selection keys map hyphens to underscores, retaining original
bindings in metadata. Raw provider payloads and runtime credentials/configs are
not copied.

CSV uses UTF-8, a header and LF newlines. Null is `\N`; strings beginning with a
backslash receive one extra leading backslash, preserving empty/literal-null
strings. Nested typed cells use canonical JSON. JSONL uses JSON null, exact
Decimal text, ISO dates/timestamps and base64 binary; its Arrow schema determines
typed reconstruction. Parquet preserves the native Arrow values. There is no
float conversion of exact quantities or rounding of OTC rational pairs.

All destinations receive bytes prepared from one coherent source selection.
Source/serialization failure writes no destination. Each directory publishes
atomically at pointer replacement (the final directory durability sync is best
effort; no power-loss durability guarantee is added); multiple directories are independent. If one fails, successful copies
remain, the failed destination's previous pointer stays selected, and the result
reports PARTIAL. CLI exits nonzero and Dagster identifies additional_exports,
without changing primary warehouse success or source first-seen clocks. Inspect
the per-directory report before retrying. No provider fetch occurs in delivery.
No export retention/deletion is introduced; generations remain available.

The complete contract and acceptance evidence live in [Spec022](../../specs/spec022/README.md).
