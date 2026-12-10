# FINRA short-sale-volume local configuration

The [example](pipeline.example.yml) runs invented fixtures only. Copy it to
ignored `pipeline.local.yml` in this folder, then choose a new `root`. Paths
resolve against the YAML's directory. The strict loader rejects unknown/duplicate
keys, invalid bounds, unreviewed manifests and missing operation grants. Loading
or validating configuration performs no network request or store creation.

```bash
cp config/finra_short_sale_volume/pipeline.example.yml config/finra_short_sale_volume/pipeline.local.yml
./scripts/run_finra_short_sale_volume.sh validate-config --config config/finra_short_sale_volume/pipeline.local.yml
```

Fields: `schema_id: finra-ssv-local-config/1`, explicit `root`, source `manifest`,
`operation`, `approved_use` and `limits.max_bytes`/`max_rows`. The only local modes
are `fixture` and `local_import`. The fixture profile is for invented input;
provider data requires its applicable approved-use profile with both local-import
and transform grants. The selected Query API route uses the existing accepted
terms/Public credential metadata; an approved local-file route has its separate
permission evidence. Credentials do not belong in this YAML, request receipts,
SQLite or logs. The separate acquisition adapter consumes credentials only after its access/live gates.

Defaults are 20 MiB and 5,000 rows per input. Only complete validated single-page
date/facility responses publish; a partial page remains audit/Bronze evidence.
The fixture receipt accompanies `tests/fixtures/finra_short_sale_volume/invented-valid.json`.
All values there are invented, not provider history. See the
[local runbook](../../docs/deployment/ssv_local_runbook.md) for actual commands,
root identity, retry and missing/pending states. T12 acquisition uses separate settings; T14 exchange and T15 stopped jobs/optional alerts are implemented. No network probe, service
startup, `.env` loading or schedule activation occurs through these commands.

T09's `research-gold` command uses the same local config. Supply one or more
explicit `--scope` values; the existing manifest bounds the permitted population.
Optional `--as-of`/`--as-of-sequence`, `--lookback-days` and `--max-symbols` bound
research reads. No new YAML fields or warehouse migration is required. See the
[research contract](../../specs/spec012/research_gold_contract.md) for matched
coverage, prior-date and calendar-gap semantics.

T10 uses this same YAML for explicit `publish`, `published` and
`recover-publication`. No additional YAML keys are needed. `publish` accepts the
same date/scope/cutoff/lookback options as `research-gold`, plus an optional
canonical UUID `--generation-id`. Ingestion via `run` does not automatically
publish files. Only publication advances `parquet/current.json`.

All three publication commands accept separate operating budgets `--max-rows`
(default250000; range1–2000000) and `--max-bytes` (default134217728; range1–1073741824).
These bound total projection rows and logical/Arrow/file bytes, independently of
YAML input-page limits. `published --table gold` filters returned tables after
verifying the whole generation. Recovery may require the larger original budgets
when a generation was published with explicit overrides. Local publication history
is capped at10000 generations; there is no automatic deletion/retention in T10.
See [publication/recovery](../../docs/deployment/ssv_local_runbook.md#t10-typed-publication-and-recovery).

T11 adds `replay --source-root <original-root> --config <destination-yaml>`.
The config's `root` selects a separate absent/empty destination, while its
manifest/grants and input limits must admit the original input kind and parser
profiles. Start from another copy of the example and choose a new root; existing
store roots are refused. No new YAML keys or credentials are required.

Replay-specific flags: `--max-captures` defaults to 1000 (range1–10000),
`--max-state-rows` to 250000 (range1–1000000), and `--max-total-bytes` to 134217728
(range1–1073741824). The total byte limit covers the logical state plus archived
payload/receipt/outcome/sequence files. YAML `limits` bound each input and original
parser profile. At most 16 original profiles per capture and 100000 original
sequence reservations are accepted. Replay never probes the network. It requires
Bronze plus the verified terminal source warehouse, not a database-free backup.
See [replay operations](../../docs/deployment/ssv_local_runbook.md#t11-offline-replay).

T12 uses separate [acquisition settings](acquisition.example.yml); local YAML
and commands stay compatible. Copy to ignored `acquisition.local.yml`, record
your applicable accepted API terms/reference and Public credential type, and
provide explicit acquire/transform grants. The example is pending and `live:false`;
it deliberately refuses provider execution until configured. Credentials are
**environment-variable references**, defaulting to `FINRA_API_KEY` and
`FINRA_PASSWORD_SECRET`. Export values privately; the library/script never loads
`.env` automatically and never stores token bodies or cookie headers.

```bash
./scripts/run_finra_short_sale_volume.sh acquisition-plan --config config/finra_short_sale_volume/acquisition.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope nasdaq_chicago_trf --overlap-days 0
./scripts/run_finra_short_sale_volume.sh acquire --config config/finra_short_sale_volume/acquisition.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope nasdaq_chicago_trf --overlap-days 0 --live
```

Planning validates admission/bounds but creates no store, reads no credentials
and makes no probe. Execution requires both config `live:true` and CLI `--live`.
Dates must be within the current New York rolling twelve-month window. Default
backward overlap is 2 calendar days, included in limits; it re-fetches already
complete dates. `--overlap-days 0` disables expansion explicitly. No calendar or
release inference is made. `network` uses the repository's shared settings,
including direct/proxy preference, fallback, NO_PROXY, timeouts and verified CA.
No route change occurs after startup; redirects remain disabled.

Acquisition limits (defaults; finite ranges):

| Setting | Default | Range |
| --- | --- | --- |
| `max_days` | 7 expanded calendar days | 1–31 |
| `max_partitions` | 21 date/facility pairs | 1–93 |
| `max_requests` | 500 charged units | 1–1000 |
| `max_response_bytes` | 3000000 | 1–3000000 |
| `max_total_bytes` | 20971520 | 1–1073741824 |
| `page_rows` | 5000 | 1–5000 |
| `max_pages` | 3 per pass | 1–20 |
| `max_attempts` | 3 per request | 1–5 |
| `max_wait_seconds` | 60 cumulative | 0–300 |
| `max_duration_seconds` | 300 | 1–3600 |

Request preflight reserves two possible startup probes and every page/retry in
both passes plus auth/metadata. Charged request units are an upper bound, not an
assertion that both routes were probed. Bytes include auth/metadata/error bodies;
actual reading reserves a bounded overflow sentinel. A Retry-After outside the
remaining sleep/duration budget stops. Capacity is `page_rows * max_pages` rows
per partition; exceeding any bound leaves explicit incomplete evidence.

Multi-page completion requires two agreeing complete passes. Four raw pages plus
one derived manifest represent the two-page conformance case. Subsequent/
verification pages are evidence-only and cannot promote a changed short response.
Collection parsing/replay must cover the original profile: defaults are 15000 rows
and 18000000 bytes; increase local/replay YAML input limits explicitly when needed.
The warehouse retains a finite 1000000-version ceiling. Publication stays
explicit. [Runbook](../../docs/deployment/ssv_local_runbook.md#t12-bounded-admitted-acquisition)
explains journals, incomplete exit2 and recovery. T15 adds separately gated stopped orchestration and optional disabled alerts.

T13 adds offline `health` and `retention-dry-run` using the local YAML above.
Optional `--policy` selects a separate [operations policy](operations.example.yml).
Copy it to ignored `operations.local.yml` to change the local capture-age threshold
or record reviewed calendar/API timing evidence. The default2026 calendar does not
extrapolate, early closes remain reporting dates, and API release timing stays
unknown. Do not transfer the file site's18:00 target into the API setting without
its own evidence reference. The sole supported retention mode is PRESERVE_ALL.

```bash
./scripts/run_finra_short_sale_volume.sh health --config config/finra_short_sale_volume/pipeline.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope nasdaq_chicago_trf \
  --policy config/finra_short_sale_volume/operations.example.yml
./scripts/run_finra_short_sale_volume.sh retention-dry-run --config config/finra_short_sale_volume/pipeline.local.yml
```

Health returns JSON and exits2 for DEGRADED/UNKNOWN,0 for HEALTHY/PENDING.
It separates source refresh failures from still-valid Gold and reports publication
lag/recovery. Retention accounts for every file/version and protects both page
collection passes; it has no deletion/apply option. Neither command loads secrets,
creates locks/stores, probes HTTP, writes parse outcomes or repairs publication.
They refuse busy writers and corrupt evidence. Limits: `--max-captures`1000,
`--max-state-rows`250000, `--max-total-bytes`134217728, `--max-files`50000,
`--max-runs`1000 and `--max-events`10000. YAML input byte limits also apply to raw
captures. See the [operations contract](../../specs/spec012/operations_contract.md)
and [runbook](../../docs/deployment/ssv_local_runbook.md#t13-offline-health-and-retention-accounting).

T14 adds `export-research --destination FILE --output-use PURPOSE --scope SCOPE`.
The exact scope must match the current committed publication. Use
`invented_fixture` for fixture stores, or
`personal_noncommercial_internal_research` with an explicit `internal_export`
grant for provider data. Output parent must exist, outside the source root.
Retries with identical bytes succeed; conflicts refuse without overwriting.
No local YAML schema changes are required. See [T14 acceptance](../../specs/spec012/t14_acceptance.md).

T15 adds a [manual Dagster example](../../resources/dagster-ssv.yml),
`finra_short_sale_volume_job`, and a default-stopped weekday refresh.
Job `live:true` and `FINRA_SSV_LIVE_ACCESS=true` are required in addition to
acquisition YAML `live:true`. Scheduled workers require a separate
`FINRA_SSV_SCHEDULED_LIVE_ACCESS=true`; missing calendar evidence skips.
Optional export destinations require `internal_export` admission.
[Alerts](alerts.example.yml) are independently disabled; sensors default stopped.
See [T15 acceptance](../../specs/spec012/t15_acceptance.md).

Optional `export-research --expected-generation-id UUID` refuses if the current
publication differs from the requested generation. Dagster always supplies this
binding. See [branch review](../../specs/spec012/branch_review.md) for regression
and native-query/publication/export/replay equivalence coverage.

## Native PostgreSQL primary

[Spec019 cutover](../../specs/spec019/evidence/pg_t05_finra.json) migrates the
accepted three-TRF source root into schema `finra_short_sale_volume` in
`additional_market_data`, effective role `finra_ssv_writer`. The ignored current
`pipeline.local.yml` names that same retained root; `postgres.local.yml` contains
only documented connection fields and a password environment reference;
[postgres.example.yml](postgres.example.yml) shows the required shape. The
[warehouse register](../../docs/deployment/postgres_warehouses.md) records all
pipeline targets. Export the named password or use the existing portable script:

```bash
./scripts/run_finra_short_sale_volume.sh migrate-postgres \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --postgres-config config/finra_short_sale_volume/postgres.local.yml
```

This is an explicit, idempotent warehouse migration. Source-use admission precedes
I/O; native COPY, count/content/order checks and transaction commit precede durable
primary binding. A conflicting/nonempty target is refused, and an interrupted
commit-to-binding can reconcile/retry. It does not accept inline passwords,
acquire sources, delete old SQLite/raw files or enable scheduling.

After binding, every existing root-based CLI/Dagster storage operation uses PG
and requires the named password environment variable. Recovery SQLite files are
not a fallback. Current values, cutoffs, frozen publication and recovery retain
their contracts; the internal native attempt ordinal is excluded from logical
replay state. Health stays DEGRADED as before migration and PRESERVE_ALL deletion
is disabled. Explicit replay can still build a separate SQLite recovery artifact;
select PG for that rebuilt root only through a separate verified migration.

## Additional directory exports

Optional automatic copies are independently configured for this pipeline. See
[the common setup guide](../../docs/development/additional_exports.md) and
[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
are available. Existing native publications and activation/use gates still apply.


For the acquisition YAML, optional `publication_max_rows` (default250000,
range1–2000000) and `publication_max_bytes` (default134217728,
range1–1073741824) control the Dagster job's end-date publication. They are
separate from HTTP/page `limits` and do not publish acquisition-only commands.
Booleans, zero, over-ceiling values and unknown keys refuse before I/O.
Existing configs retain their previous defaults. Reads/recovery of a generation
published with larger budgets need the matching explicit CLI overrides.

Health/retention permit explicit `--max-state-rows` through2000000 and
`--max-total-bytes` through2147483648; defaults remain250000/134217728.
The aggregate bound covers native warehouse state, retained frozen rows and files.
Each individual publication is still verified with at most1073741824 bytes.
These bounds support the [selected short backfill](../../specs/spec012/backfill_2026_11_10_12_03.md),
not unlimited history. Offline replay's separate bounds are unchanged.


The job forwards native publication read budgets to both automatic directory
copies and the optional research artifact. Copies still enforce independent
`exports.max_rows` / `exports.max_bytes` delivery bounds (existing maximum512MiB).
A generation can exceed those delivery bounds; native success is retained and the
copy failure remains explicit. Read/recovery flags for the native snapshot are
separate from output delivery limits.


### Snapshot history allowance and manual retention

Health's `--max-publication-rows` defaults to10,000,000 active logical snapshot
rows, independently of source state, per-generation rows and bytes. It is a CLI/
API health budget, not a new acquisition YAML field. The manual
`snapshot-retention` command creates a saved dry-run plan and requires `--apply
--plan <file>` for mutation. Keep current/previous snapshots, pin releases as
needed, retain verified external archives and all raw/source revision/audit data.
See the [runbook](../../docs/deployment/ssv_runbook.md#snapshot-history-capacity-and-retirement--ssv-t20).


### Immutable daily publication selection

CLI `publish --layout` and the Dagster launch field `publication_layout` accept
`auto` (default), `legacy` or `daily_partitions`. These are publication selectors,
not pipeline/acquisition YAML fields. Auto follows the selected layout, using
legacy for a fresh store. Explicit daily opt-in writes immutable date/facility
objects and metadata-only generation references, preserving legacy reads and
all raw/capture/revision evidence. `published --generation-id` reads a historical
generation without moving the current pointer. Supply matching row/byte read
budgets for large generations. Reuse does not raise2m-row/1GiB generation limits.
See [operator commands and rollback](../../docs/deployment/ssv_runbook.md#immutable-daily-publication-layout--ssv-t19)
and [acceptance](../../specs/spec012/t19_acceptance.md). No operative layout or
stored schedule/sensor state changes during this acceptance.
