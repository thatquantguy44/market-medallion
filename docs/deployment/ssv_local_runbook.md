# FINRA short-sale-volume — local SQLite and Parquet runbook

The source-owned pipeline implements SSV-T01–T16: immutable Bronze, exact
versions/membership, bounded two-pass API acquisition, cutoff Gold/research,
verified Parquet, replay, health, admitted exports and stopped Dagster/Slack
definitions. [Delivery acceptance](../../specs/spec012/acceptance.md) is limited
to the original three-TRF November9 conformance; the selected November10–December3
backfill is separate work. Recurring activation remains unapproved. See
[DAGSTER.md](../../DAGSTER.md) for canonical job/sensor defaults and gates.

The examples below use a new SQLite fixture root. The operational FINRA root has
an explicitly bound native PostgreSQL primary; its SQLite files are recovery
evidence only. Use source-owned APIs to respect the binding, never edit or read
the retained SQLite files as current operational data.

## Setup and invented local run

Complete the repository's Python 3.12 setup. From the repository root, copy the
[fixture-default YAML](../../config/finra_short_sale_volume/pipeline.example.yml)
to `config/finra_short_sale_volume/pipeline.local.yml`. Select a fresh output root;
input and receipt paths below are relative to your working directory.

```bash
./scripts/run_finra_short_sale_volume.sh validate-config --config config/finra_short_sale_volume/pipeline.local.yml
./scripts/run_finra_short_sale_volume.sh run --config config/finra_short_sale_volume/pipeline.local.yml \
  --input tests/fixtures/finra_short_sale_volume/invented-valid.json \
  --receipt tests/fixtures/finra_short_sale_volume/invented-valid.receipt.json
./scripts/run_finra_short_sale_volume.sh gold --config config/finra_short_sale_volume/pipeline.local.yml \
  --trade-date 2026-11-09 --facility nyse_trf
./scripts/run_finra_short_sale_volume.sh history --config config/finra_short_sale_volume/pipeline.local.yml \
  --trade-date 2026-11-09 --facility nyse_trf --symbol 000SYN.A
./scripts/run_finra_short_sale_volume.sh coverage --config config/finra_short_sale_volume/pipeline.local.yml \
  --trade-date 2026-11-09 --facility nyse_trf --symbol 000SYN.A
./scripts/run_finra_short_sale_volume.sh audit --config config/finra_short_sale_volume/pipeline.local.yml --limit 20
```

The first fixture produces two Gold rows, exact decimal-text quantities and
per-observation ratios. Output names capture/version lineage, local knowledge
basis and publication status. Another `run` retains a new capture/audit but adds
no versions if quantities/identifiers are unchanged. A new observed correction
or reversion appends a version. Raw source representations remain immutable.
Source dates and symbols are not shifted or crosswalked.

The script works from other directories with this project installed and explicit
config/input paths. Set `FINRA_SSV_PYTHON` to another installed interpreter;
otherwise it uses the repository `.venv`. Equivalent module entrypoint:
`python -m market_data_pipeline.pipelines.finra_short_sale_volume`.
No `.env` is loaded. See [configuration](../../config/finra_short_sale_volume/README.md)
for provider-input admission; fixture grants do not authorize real-data use.

## Cutoffs and complete membership

`gold` accepts `--as-of` as an aware ISO timestamp and optional
`--as-of-sequence` for an equal-time capture boundary. Use actual capture clocks
reported in audit, never trade date or a guessed historical release time. Historical
imports are current-vintage data; local first-seen is actual archive observation.
Unknown retrieval and provider publication stay null. Source quantities are exact
text; only ratios use the fixed 34-digit half-even method.

A complete response starts at offset zero and has all Record-Total rows. A valid
complete empty array/204 can retract prior membership. Partial pages publish no
rows; failed/invalid refreshes preserve the last committed partition. T12 acquisition assembles multi-page
partitions only after two complete agreeing passes, retaining all original pages. As-of membership selects the last complete capture
at/before the local time/sequence cutoff, including valid empty replacements.

Coverage exposes latest local attempt independently of committed membership:
MISSING means no local attempt; PENDING is an unresolved local STARTED attempt;
FAILED, PARTIAL, COMPLETE and VALID_EMPTY are distinct. These states do not prove
provider release/holiday status. A symbol is NO_REPORTED_ROW only under complete
committed evidence excluding it; otherwise it is UNKNOWN. Never substitute zero
shares or a denominator for absent evidence. Prior Gold may remain usable while
a later failed/partial attempt is reported.

## Retry, failure and storage identity

`run` prints a `capture_id`. Resume an archived capture without new source input:

```bash
./scripts/run_finra_short_sale_volume.sh ingest-capture --config config/finra_short_sale_volume/pipeline.local.yml \
  --capture-id <reported-capture-uuid>
```

Terminal retries verify the original receipt/profile and return its exact result;
they do not add attempts or versions. Nonterminal execution failures retain the
capture and a fixed-code failed attempt. A process interruption leaves STARTED
visible; resume that capture before another. An old failed capture cannot be
promoted after a later terminal capture: ordering uses original local clock plus
sequence, and regression refuses. A postcommit response failure can leave APPLIED
evidence; inspect audit and retry the same capture to resolve it. Partial/rejected
terminal results return CLI exit 2 and remain immutable. Generic execution/config
failure also returns 2 without raw diagnostic or credential material.

`bronze/` is T05's immutable archive. `warehouse/ssv.sqlite` contains source-owned
identity, attempts, terminal captures, versions, capture membership, partition
pointers and the Gold view. Canonical JSON version bodies retain exact quantity
text, with explicit SQL natural-key/time columns. The root `warehouse.json`,
warehouse identity and SQLite metadata must agree. Reads verify actual schema,
foreign keys, membership/version/result checksums and partition scope. Files and
sidecars reject symlinks. Missing/damaged stores or bindings refuse recreation;
initialization damage requires explicit investigation, not deleting identity files.
Do not move/copy a bound warehouse to a new root as a restore procedure.

New versions are bounded at 1,000,000; raw reservations at T05's 100,000. Audit/history
queries accept limits 1–1,000. Database changes and the partition pointer commit in
one transaction. T10 separately publishes immutable database/file generations;
see the recovery protocol below.
T11 adds replay below; it requires both the verified warehouse and raw archive.
The original T06–T08 local acceptance used invented inputs without operational
services. Native-primary operations require a scoped database backup plus source
files; the current bounded backfill design specifies restore verification.

## T09 research Gold

The separate read-only research command uses the same configuration and captured
partitions. For the invented single-facility example above:

```bash
./scripts/run_finra_short_sale_volume.sh research-gold --config config/finra_short_sale_volume/pipeline.local.yml \
  --trade-date 2026-11-09 --scope nyse_trf
```

Repeat `--scope` to request explicit disjoint facilities, or use `--scope listed_trfs`
for all three verified TRFs. Every selected facility must have a complete partition
and each symbol must have a reported row in all of them for an aggregate metric.
Missing partitions return INCOMPLETE_POPULATION and CLI exit2; missing reported
rows withhold population quantities rather than supplying zero. Complete/valid-empty
reports return0. Overlap and excluded scopes fail with exit2. This command creates
no captures, versions or publication changes and does not perform a network probe.

Optional `--as-of` and `--as-of-sequence` apply to all current and prior components.
`--lookback-days` defaults to366 (range1–3660); `--max-symbols` defaults to15000
(range1–250000). The prior date is the nearest earlier complete date for that exact
population at the cutoff, within lookback. Missing membership on the selected
prior date is not skipped to find an older value. The first isolated fixture run
has no prior date, so prior values and changes are null with an explicit reason.

`prior_trade_date` and `calendar_day_gap` are report fields; calendar gaps include
weekends without claiming missing trading sessions. Row fields include current/
prior ratios, ratio changes, missing-row facilities and component version/capture/
source-row lineage. Ratios are ratio-of-summed-quantities using the fixed method.
Current/prior selections share one source-owned database snapshot, including while another
writer commits. `evidence_known_at` describes the latest local capture used by
the report, not provider publication. Operational freshness remains separately
inspectable with `coverage` and `audit`.

[T09 acceptance](../../specs/spec012/t09_acceptance.md) records numeric, missingness,
cutoff, concurrency and actual-script evidence. T10 adds the publication below.

## T10 typed publication and recovery

After a complete local ingestion, explicitly publish the requested date/facility
projection. The example includes Silver history within the bounded lookback,
current Gold, scoped research, observed coverage, capture/membership and audit:

```bash
./scripts/run_finra_short_sale_volume.sh publish --config config/finra_short_sale_volume/pipeline.local.yml \
  --trade-date 2026-11-09 --scope nyse_trf
./scripts/run_finra_short_sale_volume.sh published --config config/finra_short_sale_volume/pipeline.local.yml --table gold
./scripts/run_finra_short_sale_volume.sh recover-publication --config config/finra_short_sale_volume/pipeline.local.yml
```

Use `--scope listed_trfs` only when all three current partitions are complete.
`publish` accepts research cutoff/lookback/symbol options. Current incomplete
population refuses; empty/removal and partial-refresh evidence remain distinct.
Resume any STARTED source attempt with `ingest-capture` before publishing.

The operational warehouse can advance after publication. Published consumers use
`parquet/current.json` and the frozen source-owned publication catalog (SQLite
for fixture roots, native PostgreSQL when explicitly bound); they must
not glob `snapshots/` or combine published files with newer operational Gold.
`published` verifies the whole selected generation even with `--table` filtering.
It checks root/source/catalog identity, schema, row/file hashes, typed fields and
all catalog rows. Decimal quantities/ratios use an exact struct (negative, digits,
exponent), with shares/unit-1 metadata; use `data.snapshot.decode_decimal` to
reconstruct exact text, including large values, scale and signed zero.

Publication shares `.ingest.lock` with source writers. It stages private files,
commits frozen facts plus COMMITTED journal metadata, finalizes/fsyncs files,
atomically replaces the sole pointer, then marks PUBLISHED. An ingestion APPLIED
record does not prove publication. If interrupted, run `recover-publication`
before a new publish. Recovery uses the original staged/final files and frozen
facts even if ingestion is newer. It never rebuilds a pending snapshot from
current operational tables. An unchanged current request/state reuses its UUID;
returning to an earlier projection creates a new event. Supplying an old UUID
cannot roll the pointer back.

While the final mark is pending, a verified new pointer can report COMMITTED,
null `published_at` and `recovery_required: true`. Otherwise the prior coherent
PUBLISHED pointer remains readable, with recovery required. Missing/corrupt
pending artifacts block recovery and new publication. A corrupt selected pointer,
file, schema, catalog or binding refuses; do not delete/recreate bindings or edit
the pointer to bypass this. Preserve evidence and investigate. Recovery removes
only verified owned uncommitted staging orphans. No published files are deleted.
A fresh catalog with no committed generation returns NO_PUBLICATION on recovery;
`published` returns exit2 until a generation exists.

Default publication/read budgets are250000 rows and 128MiB total logical/Arrow/file
bytes. Flags `--max-rows`/`--max-bytes` are separate from input YAML limits; bounded
overrides allow up to2000000 rows /1073741824 bytes, as documented in the
config guide. Publication history caps at10000
generations. A root-bound catalog cannot be moved to another root as a restore.
Files use local POSIX publication; T14 research exchange and T15 stopped
orchestration are implemented. Native bound roots use the native frozen catalog. [T10 acceptance](../../specs/spec012/t10_acceptance.md)
records the seven injected failure boundaries, numeric parity and CLI evidence.

## T11 offline replay

Use the original Bronze archive **and** verified terminal source warehouse.
Replay is not a database-free backup. Copy the example to a new ignored
`replay.local.yml`, set its `root` to a separate absent/empty destination, and keep
compatible manifest, operation grants and parser limits. Never point the replay
config at the original root or an existing operational store.

```bash
./scripts/run_finra_short_sale_volume.sh replay --source-root data/finra_short_sale_volume/local-demo \
  --config config/finra_short_sale_volume/replay.local.yml
./scripts/run_finra_short_sale_volume.sh gold --config config/finra_short_sale_volume/replay.local.yml \
  --trade-date 2026-11-09 --facility nyse_trf
```

The source root is a CLI path; the destination `root` resolves relative to its
YAML. No `.env`, credentials, HTTP, network probe or service is used. Source
archive/ingestion locks freeze capture inventory and terminal ledger during the
rebuild. Unresolved STARTED, failed-only or unprocessed captures, missing original
parse outcomes, unsupported profiles, corrupt lineage or clock regression refuse
before destination creation. Resume/investigate the original source capture first;
replay cannot convert execution failure into successful observation history.
Historical failed/interrupted attempts followed by terminal retries are retained.
Partial/rejected captures remain unpromoted and cannot retract prior membership.

Reparse original payloads/profiles in sequence order, retain clocks/UUIDs/slots,
and compare exact versions, removals, membership, partition pointers, Gold and
original audit attempts. The private sibling stage is exposed only after parity
and final-path identity sealing. A fresh warehouse UUID is expected; source
version IDs and cutoff results must match. This sealing initializes a newly
reconstructed store and does not permit relocating arbitrary existing stores.
Failures before installation remove only owned staging and leave destination
contents intact. Concurrent destination content is never overwritten.

Success writes `replay.json` with source/destination IDs, original capture
inventory, logical-state hash, counts and a separate replay completion clock.
A response/fsync failure after installation can leave a complete target: inspect
that report and verify the target with ordinary readers. A repeated replay into
any populated target refuses; it is not an implicit overwrite/resume operation.
A hard process interruption may leave an ignored private sibling staging directory;
there is no automatic adoption of such leftovers. Preserve it for investigation
and rerun into a fresh empty destination. Never manually promote an unverified stage.

Default bounds are 1000 captures, 250000 logical state rows and 128MiB combined
archive/state bytes, with explicit finite overrides in the config guide. Original
unused sequence reservations remain allocator-only evidence, preserving the next
sequence without manufacturing observations. Up to 16 original parse profiles per
capture are reparsed and compared. Source root bindings and all original source
files remain unchanged.

Replay does not copy source T10 publication files/catalog/UUIDs. Run `publish`
with an explicit date/scope on the destination to create its own verified event;
its logical tables should match the corresponding source publication. Compare
warehouse facts/cutoff answers, not warehouse/publication UUIDs or replay wall time.
[Acceptance](../../specs/spec012/t11_acceptance.md) records actual script and failure
checks. T12 acquisition, T13 health, T14 interchange and T15 jobs are implemented;
T16's original G1/G2 acceptance remains limited to the documented Nov9 delivery.

## T12 bounded admitted acquisition

Use separate [acquisition YAML](../../config/finra_short_sale_volume/acquisition.example.yml)
and its [configuration guide](../../config/finra_short_sale_volume/README.md).
The checked-in example has pending admission and live execution disabled. Record
applicable Public API terms/operation grants, export credential variables privately,
choose an output root and validate a bounded plan before explicit execution:

```bash
./scripts/run_finra_short_sale_volume.sh acquisition-plan --config config/finra_short_sale_volume/acquisition.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope nasdaq_chicago_trf --overlap-days 0
./scripts/run_finra_short_sale_volume.sh acquire --config config/finra_short_sale_volume/acquisition.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope nasdaq_chicago_trf --overlap-days 0 --live
```

Execution requires config `live:true` too. The script does not load `.env`.
A plan performs no network/credential read/store creation. Default overlap expands
backward 2 calendar days and re-fetches existing complete dates; expanded days and
all scopes count against budgets. Dates obey the current New York rolling
12-month guard. ADF/consolidated/ORF/TXT, paid credentials and async jobs remain
excluded. Network config never grants source access.

The run selects one shared HTTP route with a fixed FIP HEAD probe and redirects
disabled. Basic credentials go only to that trusted endpoint; POST obtains an
in-memory expiring bearer token, then metadata GET validates the selected schema.
Raw response requests use exact date/market filters, reviewed fields and raw-symbol
sort. Auth/token/cookie material never enters receipts or tracked evidence.

Complete single responses use the original transaction path. Larger partitions
collect bounded contiguous pages with stable counts and unique symbols, then fetch
a second complete pass and require exact normalized equality. Each original page
is retained separately; verification/subsequent pages have an evidence-only tag.
A new derived collection manifest binds both ordered pass-ID lists. Its payload
hash describes that manifest; it is not a fabricated HTTP body. Only a complete
verified collection changes membership. Its new clock/sequence follows all input
pages; original page clocks/offsets/hashes remain available. Observed agreement
does not establish a provider snapshot token or historical publication time.

`acquisition/runs/<uuid>/request.json`, immutable `events/` and atomic `result.json`
record plans, auth/metadata/probe/data failures and per-partition outcomes. The
root binding must match manifest/input kind/root identity; damaged or foreign
bound journals refuse recreation. `COMPLETE` means all planned partition outcomes
are APPLIED. `INCOMPLETE` returns exit2, including partial pages, changed verification,
denial, schema/rejection, resource limits and NOT_ATTEMPTED partitions. Request
counts include a conservative two-probe allowance; `http_attempts` counts the
post-probe requests. No-response transport errors have no fabricated raw capture.
Truncated/oversized responses preserve only bounded incomplete evidence.

Retry-After and transient retries use the same client and budgets. Redirects,
auth/access/schema errors are not followed/retried into success. A later failed
network refresh can leave prior committed Gold intact; consult acquisition
journals as well as `coverage`/`audit`. Local coverage alone is not source-aware
freshness. Release/holiday/pending/stale interpretation is T13, not proof from
HTTP success or zero rows.

A crash can leave a RUNNING journal or archived unprocessed capture. Preserve its
evidence, inspect capture/audit, and resume that original capture through admitted
local `ingest-capture` before another acquisition. Existing unresolved captures
block new network work. A newly archived collection can report ARCHIVED until its
transaction finishes. A new acquisition run explicitly re-fetches its bounded
range/overlap; it does not silently adopt or skip a previous run's partitions.
Ensure local/replay limits cover collection profiles (default 15000 rows/18MB).
Original unused sequence slots remain reserved. Never delete bindings to bypass
refusal. Acquisition history caps at10000 runs; source storage bounds still apply.

Parquet publication stays explicit. [T12 acceptance](../../specs/spec012/t12_acceptance.md)
records one real Chicago date with 5849 rows, two-pass agreement, offline replay
and typed publication. It does not certify all facilities/history or advance
G1/G2 by itself. T13 health/retention, T14 interchange and T15 stopped
orchestration are implemented. The original delivery did not activate recurring
FINRA jobs, Slack alerts or schedules.

## T13 offline health and retention accounting

Use an admitted local config, without credentials/live flags:

```bash
./scripts/run_finra_short_sale_volume.sh health --config config/finra_short_sale_volume/pipeline.local.yml \
  --start-date 2026-11-09 --end-date 2026-11-09 --scope nasdaq_chicago_trf
./scripts/run_finra_short_sale_volume.sh retention-dry-run --config config/finra_short_sale_volume/pipeline.local.yml
```

`health` checks explicit requested date/facility partitions against retained
Bronze, terminal ingestion, acquisition journals and frozen publication evidence.
Its JSON keeps committed coverage, local/source last success, trailing failure,
release expectation, capture age and publication state separate. Exit2 means
DEGRADED/UNKNOWN or refusal; exit0 means HEALTHY/PENDING. Missing API timing causes
UNKNOWN even when source refresh/Gold/publication are sound. This is an explicit
policy-evidence gap, not a fetch failure. Check `refresh_status`, `coverage`,
`release_status` and `publication.status` before choosing a recovery action.

The default verified FINRA calendar covers2026 only. Early closes remain reporting
dates; federal bank holidays do not establish equity closures. API timing defaults
to unknown; the file site's18:00 target is a different delivery surface. Use optional
`--policy config/finra_short_sale_volume/operations.local.yml` after copying the
[operations example](../../config/finra_short_sale_volume/operations.example.yml).
An API deadline needs its own evidence reference. A pre-release valid empty cannot
satisfy a later deadline. The24-hour capture-age threshold is an operator setting,
not a FINRA SLA; historical partitions may be stale unless explicitly refreshed.

For FAILED source refresh, inspect the linked run/result and retained attempts;
old committed Gold remains available. Choose a bounded authorized overlapping
`acquire` only as a separate action. RUNNING/unresolved captures require the T12
recovery procedure; the reader never resumes them. Busy locks require retry after
the active writer stops. For SOURCE_ADVANCED, explicitly publish if that scoped
current-vintage publication is intended. For RECOVERY_REQUIRED, use the existing
T10 recovery command with original budgets. Corrupt bindings/artifacts refuse;
preserve them and investigate, without deleting identities or manually promoting.

`retention-dry-run` verifies/counts all root bytes and logical versions. Its JSON
explains current partitions, version origins, observation memberships, attempts,
journals, frozen publications and collection inputs across **both** passes. All
files/versions are held under PRESERVE_ALL, including unknown artifacts/stages.
There is no apply/delete flag, no approved finite deletion/backup policy and no
inherited365-day rule. SQL rows are counted separately from physical database bytes.

The read commands take existing nonblocking shared locks and bounded read
transactions; they make no network call or filesystem mutation. Defaults and
bounded CLI overrides are documented in [configuration](../../config/finra_short_sale_volume/README.md).
The [T13 acceptance](../../specs/spec012/t13_acceptance.md) records four actual
script checks against the isolated T12 real source/replay stores,5849 versions in
each and93 files unchanged. At that original T13 checkpoint jobs/Slack were
absent; T15 subsequently added the stopped definitions listed in DAGSTER.md.
This historical acceptance does not establish current instance activation.
NAAIM remains paused.


## Bounded historical growth

The warehouse has a finite1000000-version cap. The acquisition YAML's optional
`publication_max_rows` / `publication_max_bytes` control the Dagster publication;
defaults remain250000 rows /128MiB, ceilings2000000 rows /1GiB. CLI publication,
read and recovery take their explicit `--max-rows` / `--max-bytes` budgets.
Health/retention keep their defaults and allow aggregate2000000 rows /2GiB via
`--max-state-rows` / `--max-total-bytes`; each generation's verification is
independently capped at1GiB. Offline replay limits remain unchanged.
See the [bounded November backfill](../../specs/spec012/backfill_2026_11_10_12_03.md)
for the serial acquisition, verified backup and publication acceptance sequence.
