# Spec 022 — Per-pipeline additional exports

Status: local implementation; user-authorized on 2026-12-02 on
`feat/otc-complete-population-features`, base main
`29ee77f579b5beef5d67559e5ea4389c46ef7220`. Existing OTC-T09 work remains staged. Final verification and operating limits
are recorded in acceptance.md.
The user selected automatic exports after successful runs when enabled in that
pipeline's configuration. ICI stays permission-gated and NAAIM stays paused.

## Requirements and scope

EXP-REQ01: Each of the eight implemented pipelines independently configures an
optional `exports` block. Missing settings mean disabled; loading settings writes
nothing and opens no service. Pipeline config is never inherited from a sibling.

```yaml
exports:
  enabled: true
  directories:
    - ../../exports/research
    - /absolute/path/to/another/directory
  file_type: parquet
```

`file_type` defaults to parquet when omitted; supported types are parquet, csv
and jsonl. One to sixteen distinct directories are required when enabled. Paths
expand `~` and resolve relative to the containing configuration file, not cwd.
Optional `research_use_reference` carries NAAIM’s existing nonsecret export
reference; it grants no new permission. Finite defaults are max_rows=1000000 and
max_bytes=268435456, with ceilings 10000000 and 536870912 respectively. Reject
unknown export fields, nonbooleans, unknown types, empty/duplicate paths,
URLs and overlapping destinations. Disabled settings never cause output reads,
source calls, directory creation or exports. Checked-in examples remain disabled
and contain no real machine paths or permission grants.

EXP-REQ02: Invoke exports automatically only after a successful native ingestion
or publication boundary. Preserve source-owned native publication, warehouse,
receipts, status and clocks. Failed/partial/unverified operations never export
stale output as that run's success. Existing manual research exports remain
available. Exporting does not fetch data, activate a schedule, grant provider
rights, change source retention, or implement OTC-T10's authoritative snapshots.

EXP-REQ03: Each producer owns the selection of research tables and provenance.
Shared code owns config validation, serialization and filesystem delivery only.
Preserve exact integers/decimals/tokens, nulls, identities, dates, coverage,
rights/delay/interpretation labels and capture/version lineage. Never copy secrets,
runtime configs, raw provider payloads or operational database files.

EXP-REQ04: Produce all configured copies from one captured set of tables and
metadata. Materialize/validate the source exactly once; a source-read failure
writes no destination. Parquet uses the tables' native Arrow schema. CSV and
JSONL are lossless documented interchange projections with schema sidecars (the schema-bearing manifest);
complex objects/arrays use canonical JSON text columns when producers build
record tables, without flattening or omitting coverage. Decimal values use exact
text; dates/timestamps use ISO text; bytes use base64. JSONL uses JSON null. CSV
uses `\N` for null and escapes source strings beginning with `\` with an extra
leading backslash, distinguishing null from empty/literal-null strings. No
floating conversion of exact numeric values is permitted.

EXP-REQ05: Each destination has its own `<pipeline>/generations/<export_id>/`
containing data files and `manifest.json`. The manifest retains pipeline,
export/generation identity, source metadata, row counts, file checksums, Arrow
schemas and text encoding rules. Only atomic replacement of `<pipeline>/current.json`
selects a fully written generation. Use temporary staging and clean abandoned
staging on failure; retain previously selected generations. Reject symlink
paths, unsafe table names and destinations overlapping the pipeline storage
root. Separate pipeline namespaces prevent collisions in shared parent folders.
No distributed transaction across directories is claimed. Attempt every
independent destination and report individual success/failure; report aggregate
SUCCESS, PARTIAL or FAILED accurately. Keep successful copies if another fails.

EXP-REQ06: The native successful run remains committed even when additional
exports fail. Add an `additional_exports` result only when enabled, retaining
native status. Export failures are sanitized; CLI exits nonzero and Dagster
fails with the export phase identified, without rewriting primary run evidence
or retrying provider calls. Native disabled behavior/output remains unchanged.

## Shared API and wire contract

`parse_exports(value, *, base_dir)` returns immutable `ExportSettings` containing
enabled, directories, file_type, research_use_reference, max_rows and max_bytes.
`load_exports(path, *, pipeline)` accepts an exports-only document with exactly
pipeline and exports; pipeline must match its caller. Existing runtime loaders
parse their optional exports block with the same parser. Config validation raises
ValueError before the run starts. No environment-based enablement is provided.

`deliver(result, settings, *, pipeline, root, load_tables)` returns the original
result unchanged when disabled or when the source-owned caller does not reach its
success boundary. When enabled it calls `load_tables()` exactly once, receiving
`(tables: dict[str, pyarrow.Table], metadata: dict)`. Up to 32 tables use names
matching `[a-z][a-z0-9_]{0,63}`; row and encoded byte budgets apply to their aggregate.
Source adapters must validate rights and select a coherent generation before
returning. They must supply public provenance/coverage metadata, never configs or
connection objects. Generic code cannot authorize an export.

Enabled output adds `additional_exports` with exactly status, export_id,
file_type and destinations. Status is SUCCESS iff every configured directory
succeeds, PARTIAL iff some succeed, FAILED iff none succeed. Destination entries
contain directory, status (SUCCESS/FAILED), generation (relative path or null),
and error_code (null, SOURCE_READ_FAILED or DESTINATION_WRITE_FAILED). Exceptions
and credentials never appear in these fields. Source preparation/serialization
failure yields FAILED with no destination writes. Serialize once for all copies;
finite checks complete before destination publication. Export IDs are random
UUID hex identities; do not invent a new source capture/publication clock.

Destination `manifest.json` has exactly schema_version (`additional-export/1`),
pipeline, export_id, file_type, source (adapter metadata), encoding and files.
There is exactly one data file per table, generation-relative
`<table_name>.<file_type>` with extensions parquet, csv or jsonl. The filename stem
is the table identity; descriptors are a list sorted by table_name. Each file
descriptor has exactly path, rows, bytes, sha256 and arrow_schema (base64 IPC
schema). No other data-file naming or multiplicity is permitted. `current.json` has exactly schema_version (`additional-export-pointer/1`),
pipeline, export_id, generation and manifest_sha256. Generation paths are
`generations/<export_id>` beneath the pipeline namespace. There is no partial
manifest/pointer success. Pointer replacement is the commit point: a complete
selected generation remains successful if its final directory fsync is unavailable;
that postcommit durability sync is best effort, with no power-loss durability claim. Exports append immutable generations; no retention is
introduced. Repeated runs can publish new export generations without altering
native idempotence or source clocks.

## Producer integration

Every pipeline keeps its adapter inside its own package (`exports.py` or its
existing publication module). Default output is the successfully selected native
research generation, with its scope and completeness labels:

| Pipeline | Automatic boundary and records |
| --- | --- |
| AAII | Successful native snapshot: Silver, Gold and audit tables, snapshot metadata. |
| NAAIM delayed | Successful capture: existing validated current research observations and mandatory delay/attribution metadata; enabled export requires the existing nonsecret research-use reference. No resume/activation. |
| SEC fails to deliver | Successful committed publication: existing Gold/coverage tables and native source/semantics metadata. |
| Reg SHO thresholds | SUCCEEDED promotion: membership/coverage from one cutoff-bound repeatable read, then derived episodes and native metadata. |
| FINRA short-sale volume | Successful verified research publication: existing admitted research rows/versions/coverage, preserving `internal_export` versus fixture admission and expected generation. Ingest-only commands do not invent a publication. |
| FINRA OTC | Successful fixture publication: exact T09 participant/population/combined feature tables and original selected partition descriptors, using the completed partition or explicit export selection. Fixture admission remains required; no real profile. |
| Presidential research | Successful reviewed baseline/full-bundle publication: all validated selected dataset tables plus catalog/source/limitations metadata. |
| FOMC minutes | Successful coherent operation: validated selected text/chunk catalog records and operation/source/quality metadata; no raw PDFs or credentials. |

Runtime configs with existing loaders accept optional `exports`. Where the
existing config is a frozen source catalog or no runtime YAML exists, expose an
optional `--exports-config` for a pipeline-owned YAML with `pipeline` and
`exports`; its pipeline ID must match the caller. Dagster receives the same
optional path for these producers. No global environment switch or process-wide
configuration is installed. Core APIs also accept explicit validated settings,
so behavior is tested independently of command-line parsing. Existing sources,
schedules/defaults and public commands keep their behavior when disabled.

## Verification and review

EXP-AC01: Defaults, strict parsing, relative paths and independent pipeline
configuration have offline tests. EXP-AC02: All three formats round-trip exact
large counts, decimals, Unicode, dates, nested metadata and distinct null/empty
values. EXP-AC03: Two-directory fan-out has byte/hash/readback evidence; a failed
second directory cannot replace its old pointer or hide the first success.
EXP-AC04: Each of the eight pipelines has an offline success/disabled/failure
integration test. Admission failures precede destination writes; ICI stays denied.
EXP-AC05: Existing CLI/native APIs remain equivalent when disabled; enabled
export failure is nonzero in CLI/Dagster with primary success preserved.
EXP-AC06: No network/storage operation occurs while merely loading settings;
export source evidence stays unchanged. EXP-AC07: Focused/full pytest, Ruff,
package build, source/wheel checks and staged handoff checks pass.

Read-only fresh EGM codebase_details and implementation_readiness personas review
this contract before implementation, with native JSON returns and resolutions
under evidence/. Final changed inputs receive fresh review. This is bounded
persona review, not upstream full-loop convergence. QuantSmith's normal verifier
reports checkout drift; use independently verified pinned guidance objects only.

## Resolved producer contracts and file actions

Create `shared/exports.py` (settings, serialization, fan-out, failure predicate,
and `json_records`). It imports no pipeline. Create `exports.py` in each of the
eight implemented pipeline packages, with `after_run(result, settings, **context)`
and a source-owned `tables(...) -> (dict[str, pa.Table], metadata)` preparation.
Adapters return without reads for disabled settings or unsuccessful native status.
Shared `json_records(rows)` uses an explicit Arrow schema of row_index:int64
(nonnullable, zero-based in native order) and record_json:string (nonnullable,
canonical JSON of the entire native row). Empty tables retain that schema.
This is the deliberate stable projection for rich JSON-native records; the
original record, including nested nulls/ratios/coverage, is recoverable without
schema inference. Native typed tables retain their existing Arrow schemas.

| Producer | Export table names, exact projection and provenance |
| --- | --- |
| AAII | silver/gold/audit: read the three native Parquet tables from result.snapshot; source metadata is that snapshot's manifest and triggering run_id. |
| NAAIM | observations: as_of_date/capture_id/first_seen_at/value all Arrow string, using existing _current_versions/_verify_gold; source metadata includes existing attribution/delay labels, research reference, run_id and capture_id. |
| SEC | gold/coverage: native Parquet from result.snapshot, verifying its manifest hashes/ID; source metadata retains source/semantics labels from existing exporter plus run_id/snapshot_id. |
| Thresholds | membership/coverage: storage_schemas().arrow_table; episodes: existing _episode_table(derive_episodes(...)). Metadata retains existing exporter source/semantics and triggering run/capture cutoff. |
| SSV | research/silver: existing io.parquet.table applied to the whitelisted rows/versions from research_export._project after _gate and expected generation check. Source metadata retains contract/source/rights/publication/request/coverage from that artifact. |
| OTC | participants: json_records of all canonical participant rows with derived fields; populations: json_records of population objects with participants removed; combined: json_records of complete combined objects. Metadata retains all top-level Gold fields except populations/combined, including requested partition descriptors and triggering capture. |
| Presidential | One json_records table per dataset selectionKey after replacing hyphens with underscores; preserve the original selectionKey-to-table_name binding in metadata. Native validated keys stay unique and below 64 characters. Rows contain every dataset.windows item in original order; artifacts: json_records of catalog.artifacts inventory (checksums/bindings, not raw artifacts). Metadata retains catalog and per-dataset non-windows fields plus validated native manifest; retain inputKind, sources, limitations, quality. |
| FOMC | representations/gaps: json_records of pinned text catalog arrays; selections: json_records of pinned chunk catalog selections; chunks: json_records of chunks from each selected validated set in selection order. Metadata retains text/chunk catalogs with those arrays removed and completed native operation identifiers/quality flags. |

Modify existing config.py loaders/dataclasses for AAII, SEC, thresholds and FOMC,
and both SSV config.py/acquisition_config.py: optional exports parsed by the shared
parser, default disabled. Their CLIs continue using the same runtime config path.
NAAIM/OTC and presidential receive their own exports-only YAML through optional
--exports-config; this keeps frozen source catalogs/receipts separate from delivery
settings. Add the corresponding optional exports_config_path Dagster field only
for NAAIM/presidential (OTC has no job). Add disabled exports.example.yml in each
pipeline config folder and a common setup guide. Do not edit ignored real configs.

Modify the following native execution boundaries and propagate settings through
source.py/backfill.py or run_live where needed; replay/health/recovery do not
implicitly export:

- AAII pipeline.promote_capture: after successful native snapshot and only when
  not quarantined, read that immutable snapshot path, never current.json.
- SEC pipeline.run: after publish_new and SUCCEEDED, use the returned immutable
  snapshot path/ID, never reselect current.json. Existing acquire_and_run reaches it.
- Threshold pipeline.run: after promote_partition returns SUCCEEDED, materialize
  membership and coverage in one SQLite transaction or PostgreSQL repeatable-read
  transaction at the triggering captured_at/capture_sequence, then derive episodes.
  Existing acquire_and_run reaches it. Include source cutoffs in metadata.
- NAAIM pipeline.ingest: materialize validated observations/Gold while the existing
  source writer lock is still held, after native success. Require nonempty existing
  research-use reference when enabled. run_live forwards explicit settings.
- OTC pipeline.publish_capture: after PUBLISHED, inspect/derive at the result's
  captured_at/capture_sequence for that receipt's partition, then require the
  selected publication capture ID to equal this result before export. run_fixture
  forwards settings. Nonpublished/OUT_OF_ORDER outcomes never export.
- SSV publication.publish: execute the original native publisher and release its
  ingestion lock before additional preparation. Read the verified publication
  and reject any different generation_id; preserve existing _gate and fixture/
  internal_export distinction. CLI publish and Dagster publication pass settings;
  acquisition/ingest-only commands remain ingestion-only.
- Presidential publication common _publish: after success, read _read_generation
  by returned snapshotId and catalogSha256 (immutable reference, no current reselection).
  Baseline/full public functions forward explicit settings; CLI/Dagster pass them.
- FOMC operations.run_operation: retain the committed completed result and
  pointers_after, leave its inner native try/except, and only then prepare/export
  via the pinned catalog IDs. Its outer finally still releases the operation lock.
  No export enforcement/exception can reach the native failed/partial audit append.
  CLI/Dagster enforce the additional_exports failure result after run_operation.

All applicable CLI and dagster_defs.py entrypoints enforce export failure outside
native commit/error handlers; default output and activation gates stay unchanged.
Update DAGSTER.md in the same change. New tests: test_additional_exports.py and
producer-focused export integration tests; retain existing native tests and pins.

## Text sidecar and budget details

There is one schema sidecar: manifest.json, for every format. Each files entry
contains its exact Arrow IPC schema; no undocumented per-table schema file is
required. encoding has exactly text_encoding (UTF-8), csv_null (\N),
csv_escape (backslash-prefix), csv_nested (canonical-json), csv_header (true),
csv_delimiter (comma), csv_quoting (minimal-doublequote), newline (LF),
jsonl_decimals (strings), jsonl_dates (ISO-8601), jsonl_binary (base64), and
jsonl_nonfinite (reject). CSV uses standard csv.writer dialect excel with LF.
JSONL writes one canonical JSON object per line, retaining native ints/bools and
nulls; finite native floats retain their existing values, exact decimals remain
text and are never converted to float. Struct/list/map cells use canonical JSON
for CSV. Complex typed values are decoded using the manifest's Arrow schema.

max_rows counts the aggregate rows in all exported tables. max_bytes bounds the
aggregate encoded data files plus manifest (including source metadata, encoding
and all schema sidecars) plus current pointer bytes, before any destination
write. It also bounds the in-memory source table byte count. Serialize in a
private temporary directory with bounded writes before fan-out; do not allocate
an unbounded combined byte string. Read batches for text output. Stage identical
prepared bytes for each destination. A metadata/schema-only oversize also fails
preparation without creating destination directories. No cross-directory atomicity
is claimed; each current pointer remains its own atomic commit point.
