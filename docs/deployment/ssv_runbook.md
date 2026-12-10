# FINRA daily short-sale-volume operations

The selected API profile supports Nasdaq Carteret TRF, Nasdaq Chicago TRF and
NYSE TRF. Only an explicitly acquired date/facility set is verified coverage.
See [delivery acceptance](../../specs/spec012/acceptance.md),
[local command details](ssv_local_runbook.md),
[configuration](../../config/finra_short_sale_volume/README.md) and
[operations contract](../../specs/spec012/operations_contract.md).
The operator launching the run owns its access admission, credentials, bounds and
response to retained failure evidence. The master handoff names the active work.

## Configure and preview

Copy the pipeline and acquisition examples into this project's ignored local
YAMLs. Choose a pipeline-owned root, the verified manifest, accepted Public API
terms/reference and explicit grants. Acquisition requires `acquire` and
`transform`; local inspection/replay uses `local_import` plus `transform`;
provider exports additionally require `internal_export`. Keep the purpose
`personal_noncommercial_internal_research`. Credential fields name environment
variables; credentials stay in the worker environment. Use this project's trusted
`.env` only when explicitly loading it in the invoking shell. The portable script
and libraries do not automatically load it.

```bash
./scripts/run_finra_short_sale_volume.sh validate-config \
  --config config/finra_short_sale_volume/pipeline.local.yml
./scripts/run_finra_short_sale_volume.sh acquisition-plan \
  --config config/finra_short_sale_volume/acquisition.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope listed_trfs --overlap-days 0
```

Planning makes no provider request, loads no credentials and creates no root.
Resource limits cover expanded dates, partitions, requests/retries, page sizes,
response/total bytes, wait and duration. Review them against expected counts.
Multi-page partitions require two complete agreeing passes; every original page
is retained. Refresh overlap intentionally re-fetches accepted dates to observe
corrections. It does not skip a date merely because a prior run succeeded.

## Manual execution

CLI acquisition requires acquisition YAML `live:true` and explicit `--live`:

```bash
./scripts/run_finra_short_sale_volume.sh acquire \
  --config config/finra_short_sale_volume/acquisition.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope listed_trfs --overlap-days 0 --live
./scripts/run_finra_short_sale_volume.sh publish \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --trade-date 2026-11-09 --scope listed_trfs
./scripts/run_finra_short_sale_volume.sh export-research \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --scope listed_trfs --output-use personal_noncommercial_internal_research \
  --destination data/research/ssv-2026-11-09-generation.json
```

The export parent must exist outside the source root. Use a new filename for a
new generation; identical retries are idempotent and differing bytes refuse.
The export verifies the entire committed generation and rejects pending recovery,
wrong scope or disallowed use. It never reads a new mutable-warehouse projection.
Consumer readback:

```python
from market_data_pipeline.pipelines.finra_short_sale_volume.research_export import read
artifact = read("data/research/ssv-2026-11-09-generation.json",
                expected_scopes=["listed_trfs"],
                output_use="personal_noncommercial_internal_research")
```

For an export tied to a specific publication result, pass
`--expected-generation-id <generation_id>` from `published`/`publish`. A changed
current generation refuses before output writes. Dagster always binds export to
the generation it published; after a race, inspect the current publication and
retry deliberately. [Branch review](../../specs/spec012/branch_review.md) records
this regression and stricter consumer membership/lineage checks.

The source-owned Dagster job `finra_short_sale_volume_job` performs acquisition,
verified end-date publication and optional research export in that order. Use
[the launch example](../../resources/dagster-ssv.yml) with an exact bounded date
range and scope. Job `live:true`, acquisition YAML `live:true` and worker
`FINRA_SSV_LIVE_ACCESS=true` are all required. Optional export use is admitted
before acquisition. `live:false` in the checked-in example deliberately refuses.
Ordinary CI exercises the job using invented injected HTTP, without credentials.
Acquisition YAML `publication_max_rows` / `publication_max_bytes` independently
bound the total end-date projection. Defaults250000/134217728 remain compatible;
explicit ceilings are2000000 rows /1073741824 bytes. HTTP limits are separate.
Read/recovery overrides must admit the published generation. For growing history,
health/retention permit explicit aggregate2000000 rows /2147483648 bytes while
verifying each generation with at most1073741824 bytes. The finite warehouse
ceiling is1000000 versions; no unbounded backfill is promised. Follow the
[reviewed short-backfill sequence](../../specs/spec012/backfill_2026_11_10_12_03.md)
for backup, serial sessions, failure stops and independent calendar coverage.

Materialization records the actual acquisition status/counts, committed generation,
row counts, scope, end date and export outcome. A failed downstream step fails the
job even when earlier captures/publication committed. Inspect phase metadata and
retained evidence before retrying; no failed run produces a success materialization.
Private exceptions are replaced with fixed phase messages. HTTP retries belong
to the bounded source runner; Dagster op/job retries are zero.

## Stop and restart

Remove/set false `FINRA_SSV_LIVE_ACCESS` in the worker environment and reload the
code location/workers to refuse queued/future manual or scheduled execution.
For scheduled work also remove `FINRA_SSV_SCHEDULED_LIVE_ACCESS` and stop
`finra_short_sale_volume_weekday_refresh` in Dagster. The worker rechecks both
applicable gates before publication/export. Cancel the actual running Dagster run
to interrupt in-flight work; environment changes alone do not interrupt an active
HTTP request. The finite source duration/request budgets still apply. CLI `acquire`
uses its own YAML/`--live` gates and is not governed by the Dagster environment gate.

After interruption, inspect audit/acquisition journals, health and publication
state using the local CLI. Retained accepted partitions remain valid when a later
attempt fails. Do not delete journals/captures or fabricate a success to clear a
lock. Locks are nonblocking and released on process exit; identify a surviving
writer before restarting. Repair publication with the commands below; re-run the
explicit bounded date range only after classifying the retained source evidence.

## Publication recovery and offline replay

```bash
./scripts/run_finra_short_sale_volume.sh published \
  --config config/finra_short_sale_volume/pipeline.local.yml
./scripts/run_finra_short_sale_volume.sh recover-publication \
  --config config/finra_short_sale_volume/pipeline.local.yml
./scripts/run_finra_short_sale_volume.sh replay --source-root data/ssv-source \
  --config config/finra_short_sale_volume/replay.local.yml
```

Recovery finishes the exact catalog-COMMITTED staged generation, not a projection
of newer ingestion. Corrupt/missing committed bytes block recovery and new
publication; restore a consistent retained copy rather than creating replacement
evidence. Readers follow `parquet/current.json`, never glob every generation.
If an export fails after publication, recover if necessary, verify `published`,
then rerun `export-research` with an admitted unused/identical destination. A
conflicting output is retained unchanged for review.

Replay needs original Bronze **and the verified terminal warehouse**. It is a
reproducible rebuild, not a database-free backup. Choose an absent/empty disjoint
destination root and grant its original input kind. Input/row/byte limits must
admit the original parser profile, including derived collections. Replay retains
original first-seen clocks, versions, membership and audit, with a fresh warehouse
identity. Publication is explicit afterward. It never contacts FINRA or probes a
proxy. Keep the entire root, including raw originals, collection inputs, warehouse,
publication catalog/files and acquisition journal, in a consistent backup made
while writers are quiesced; there is no automated off-machine backup service in
this slice. Never copy a live SQLite file as if it were a consistent backup.

## Health and retention

```bash
./scripts/run_finra_short_sale_volume.sh health \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope listed_trfs
./scripts/run_finra_short_sale_volume.sh retention-dry-run \
  --config config/finra_short_sale_volume/pipeline.local.yml
```

Both commands are offline and preserve source/store bytes. UNKNOWN_API_TIMING is
honest uncertainty, not proof of lateness or an API SLA. The verified calendar is
bounded to 2026 by default; later years need reviewed policy evidence. The daily
file site's18:00 target is not an API deadline. Pending/closed/valid-empty/missing,
stale capture, later failed refresh, publication lag/recovery and corruption are
distinct. Replay with no transport journal reports LOCAL_ONLY. CLI UNKNOWN or
DEGRADED exits2; inspect JSON rather than assuming every nonzero code is corruption.
Retention is PRESERVE_ALL dry run only; every referenced original/verification
page and observed version remains held. No deletion/apply mode is approved.

## Recurring operation and optional alerts

The weekday refresh defaults **STOPPED**. G3 activation is a separate operator
review/decision; this implementation does not enable it. The proposed cadence is
09:15 America/New_York weekdays for the previous reviewed reporting date, with
two calendar days of correction overlap. It is not a release guarantee. Unknown
calendar years, invalid/overlapping scopes and missing activation settings skip.
Set `FINRA_SSV_CONFIG`, comma-separated `FINRA_SSV_SCOPES`, execution and scheduled
live gates only after access/calendar/capacity review. An optional
`FINRA_SSV_OPERATIONS_CONFIG` supplies the reviewed calendar. Restart/reload the
workers after environment changes, then separately start the schedule and verify
an actual tick/run under G3. Scheduled workers recheck the gate at execution.

Optional `finra_short_sale_volume_slack_success` and `_slack_failure` sensors
also default STOPPED. [Alert YAML](../../config/finra_short_sale_volume/alerts.example.yml)
defaults disabled, references `FINRA_SHORT_SALE_VOLUME_SLACK_WEBHOOK_URL` and has
independent success/failure flags. Configure only if desired, inject the secret
and separately enable each sensor. No Slack send is part of the job itself or
this slice's acceptance. See [delivery limitations](slack_alerts.md).

## Source and research limits

Only the selected three TRFs, API source version 1, exact admitted date bounds and
noncommercial internal use are supported. ADF, ORF, consolidated/TXT and older
schemas remain excluded. The API offers a rolling twelve-month window; acquisition
cannot reconstruct unavailable historical vintages. Backfill first-seen is actual
capture time. Unknown provider publication remains null. Symbols are raw source
identifiers, without a permanent-security crosswalk. Coverage/absence never
creates zero trading or a denominator for an unreported symbol. Ratios describe
matched reported off-exchange flow, not short interest, borrow demand, naked
shorting or a causal measure. No QuantMeridian consumer, external distribution,
cloud activation or unattended production operation is delivered here.


The job forwards native publication read budgets to both automatic directory
copies and the optional research artifact. Copies still enforce independent
`exports.max_rows` / `exports.max_bytes` delivery bounds (existing maximum512MiB).
A generation can exceed those delivery bounds; native success is retained and the
copy failure remains explicit. Read/recovery flags for the native snapshot are
separate from output delivery limits.


## Immutable daily publication layout — SSV-T19

`publish --layout auto` is the default: a fresh or legacy store stays legacy;
a daily head stays daily. Explicit `--layout daily_partitions` creates a new
metadata-only generation using shared immutable objects grouped by reporting date
and facility. Combined research uses its exact multi-facility scope. Equal values
reuse unchanged Silver objects; new captures still retain their own membership,
raw evidence and audit. Corrections/reversions create new immutable versions.
All seven reconstructed tables match the legacy typed contract and ordering.

After verifying a source backup and generation row/byte headroom, an operator
can select an already captured reporting date and opt in explicitly. Supply
`TRADE_DATE` and `GENERATION_ID` from the desired captured date/publication result;
these selectors are intentionally operator choices, not frozen routine windows.
The configured acquisition schedule continues to resolve its dates dynamically.

```bash
./scripts/run_finra_short_sale_volume.sh publish \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --trade-date "${TRADE_DATE:?Select a captured reporting date}" \
  --scope listed_trfs --layout daily_partitions \
  --max-rows 2000000 --max-bytes 1073741824
./scripts/run_finra_short_sale_volume.sh published \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --generation-id "${GENERATION_ID:?Select a published generation}" \
  --max-rows 2000000 --max-bytes 1073741824
```

The Dagster launch field `publication_layout` accepts `auto`, `legacy` or
`daily_partitions`; invalid values refuse before acquisition. The checked-in
[launch example](../../resources/dagster-ssv.yml) explicitly retains `auto` and
closed live/scheduled gates. Layout choice is a publication option, not a new
pipeline/acquisition YAML field or a change to provider scope. Materialization
metadata reports the actual selected layout. CLI publication is offline.

A daily generation has owner/manifest files in `parquet/snapshots/<id>/` and zero
new catalog `snapshot_rows`. Its exact bundle references select objects under
`parquet/partitions/<date>/<facility-or-scope>/`; each object owns immutable
owner/receipt/data files. Bundle/owner/receipt JSON is bounded at64KiB, generation
manifests at1MiB, references at4096. Readers use `parquet/current.json` or an
explicit generation ID; directory globbing mixes histories. Never alter a bundle,
object, receipt or current pointer to repair a failed read. Corruption refuses.

Resume an interrupted publication with `recover-publication` using matching
row/byte limits. Recovery finishes the committed references even if ingestion
has since changed; it does not recollect a replacement snapshot. Keep the dual-
layout reader with backups, daily objects, catalog metadata and any T20 archive
directory. Older application releases cannot read the new layout or retired
legacy generations. Rollback uses a compatible reader/forward fix; a future
explicit `legacy` publication creates a new full generation and consumes its
normal frozen-row/byte allowance. Retain every existing historical reference.

Physical reuse does not stream source collection or reduce a generation's logical
rows/Arrow-byte accounting. Existing2m-row/1GiB generation bounds and independent
export delivery limits remain. T20 health allows10m active historical logical
rows but still checks each generation under its own limits. T20 retirement holds
all daily generations, shared objects and orphan/private stages; daily object
garbage collection is not implemented. [Acceptance](../../specs/spec012/t19_acceptance.md)
records fixture-only adoption; the operative FINRA store remains on its current
layout, with source freshness and API timing reported separately.

## Snapshot history capacity and retirement — SSV-T20

Offline `health` and raw `retention-dry-run` use a separate
`--max-publication-rows` allowance, default and ceiling **10,000,000 active logical
snapshot rows**. Existing `--max-state-rows` and each generation's row/byte bounds
remain independent (ceilings 2,000,000 rows /1GiB). Archived generations retain
metadata but do not consume active publication-history rows. Health still checks
archive receipts, archive checksums and zero-or-exact residual frozen rows.

Generated snapshot retention is separate from raw-data `PRESERVE_ALL`. The initial
policy keeps the current and previous generations, explicit pins, all pending
publications and daily-layout generations. It archives older eligible legacy
snapshots, verifies exact typed restoration, then removes active snapshot files
and their duplicate `snapshot_rows` bodies. Bronze, source versions/membership,
acquisition journals, audit records and immutable generation manifests remain.
No schedule automatically runs retention or deletes archives.

Create and inspect a saved dry-run plan before applying the user-authorized policy:

```bash
./scripts/run_finra_short_sale_volume.sh snapshot-retention   --config config/finra_short_sale_volume/pipeline.local.yml   --archive-directory "$PWD/data/backups/finra-snapshot-archives"   --keep-last 2 > /private/tmp/finra-snapshot-retention-plan.json
./scripts/run_finra_short_sale_volume.sh snapshot-retention   --config config/finra_short_sale_volume/pipeline.local.yml   --apply --plan /private/tmp/finra-snapshot-retention-plan.json
```

`--pin-generation-id` can be repeated during dry-run. Apply takes only the saved
plan; it refuses a changed head/policy, missing/unsafe locks, RUNNING acquisition,
unresolved capture, STARTED source attempt or pending publication. All three
existing regular `.acquire.lock`, `.writer.lock`, `.ingest.lock` files are required;
retention never initializes missing lock/catalog identity state. Archive paths must
be outside the source root and contain no symlink components.

Archive files are durably installed before immutable receipts under
`parquet/retired/`, before transactional frozen-row deletion and known-file cleanup.
Receipt stages stay outside the canonical inventory and remain held after a hard
crash. Every destructive continuation reestablishes archive/receipt durability,
including retries after a failed fsync. Source/archive overlap checks normalize
absolute paths and filesystem aliases. Interrupted application resumes with the **same plan**; complete it before another
publication. Publication refuses an unfinished cleanup so the saved head remains
stable. Current reads still work. Later sweeps skip already-complete archived
generations without deleting under a different receipt plan.

Historical `published --generation-id <id>` validates and reads the archived typed
files in a private temporary directory. It never repoints the current generation.
Retain and back up the archive directory together with source metadata: the new
reader and those archives are required after retirement. Missing/corrupt archives
refuse. Rollback/recovery uses the verified FINRA-only backup or compatible
archive-backed read; do not remove receipts or alter current.json manually.

Recommended next policy review: retain recent recovery archives for90days,
monthly checkpoints for12months and pinned research/acceptance releases
indefinitely. This is a recommendation, not implemented archive expiry. The first
cleanup retains all verified archives indefinitely and only removes redundant
active snapshot copies. Daily partition object garbage collection is deferred.
