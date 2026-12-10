# SSV-T19 — immutable daily publication partitions

## Scope, authority and acceptance

User-authorized on December 5, 2026: create a branch and implement immutable files
by trade date/facility, exact generation references, new correction versions,
readable prior generations and retained raw/audit evidence. Branch
`feat/finra-immutable-daily-partitions`, base merged main
`31b918d9700c8d7051809708f40e6266fb886bc9` (PR35). No PR exists for this slice.

SSV-REQ13 / SSV-AC16 extends publication storage only. Existing admitted facilities,
exact Decimal codec, first-seen/capture clocks, source transforms, cutoffs, admission
and raw-data PRESERVE_ALL remain unchanged. T20 separately authorizes backed-up
retirement of older legacy generated snapshots; daily objects remain held. No HTTP, new source, operative-store migration,
provider acquisition, automatic retention, schedule/sensor or live activation.
No new dependencies, database DDL, native binding identity or warehouse mutation.
The larger streaming-health/budget redesign and bulk-write optimization are separate.

Acceptance:
- AC16a: unchanged historical data objects are reused by content identity, with
  no overwrite; changed date/facility observations create new immutable versions.
- AC16b: each generation freezes exact daily bundle IDs and per-table receipts;
  readback returns the same seven logical tables/order/state hash as legacy.
- AC16c: raw ingestion is unchanged: no-change refresh still adds captures/audit/
  membership, even while unchanged Silver objects are reused. Corrections,
  reversions, removals, valid empties and partial attempts retain existing meaning.
- AC16d: mixed legacy/daily generations remain readable by explicit generation ID;
  staging/commit/finalization/pointer/mark failures recover the frozen generation,
  including after newer warehouse changes. No mixed or false success pointer.
  Install-before-bundle interruption must retry from the durable object receipt;
  corruption of that orphan must refuse without overwriting it.
- AC16e: missing/corrupt/cross-store/referenced symlink/path-traversal/duplicate
  references refuse; existing budgets and all source/export gates stay enforced.
- AC16f: at least three generations (initial, unchanged capture, correction),
  new-day reuse, interleaved capture ordering/equal clocks, CLI/job/exports and
  health/retention work on fixtures; native parity uses a disposable database.

## Existing contracts and compatibility decision

Current `io/snapshot.collect` constructs seven bounded lists in one warehouse
transaction. `publication.py` freezes those lists into `snapshot_rows` and writes
seven per-generation files; `io/catalog.py` owns root-bound SQLite/native metadata.
The native adapter derives its DDL hash from that catalog, so changing DDL would
require a separate migration. This slice leaves the schema/identity unchanged.

Add a layout discriminator `layout: finra-ssv-daily-partitions/1` to the generation
manifest. The typed table contract remains `finra-ssv-parquet/1`; exact schema
fingerprints and exported research wire semantics stay unchanged. Legacy manifests
have no layout field and keep their existing full-file/frozen-row verification.
Daily generations store their reference manifest in the existing `generations`
row, with **zero** `snapshot_rows` for that generation. The manifest hash stored
in the catalog binds immutable bundle/object hashes; recovery uses these frozen
references, never a new query against mutable warehouse facts. Unexpected frozen
rows under a daily generation are corruption and refuse.

Public `publish(..., layout="auto")` accepts only auto/legacy/daily_partitions.
Auto follows the current recovered generation's layout, or legacy for a fresh
store. Thus existing stores/default tests remain compatible; explicit opt-in
starts daily layout and later auto runs retain it. Explicitly changing layout
creates a new generation even for the same logical state. An existing explicit
UUID can only be reused for identical state **and** layout. Public summaries for
daily layout add `publication_layout: daily_partitions` and `partition_count`;
legacy summary shape is unchanged. No live root is opted in by implementation.

Add optional `generation_id` to read(): absent means the existing selected-head
semantics; explicit IDs must be published (or the currently selected pending head
under the existing recovery semantics). Validate the current pointer/chain first,
then verify the requested frozen generation without repointing anything. Missing,
unpublished or malformed IDs refuse. This makes prior-generation readback an
actual supported API rather than an internal verifier call.

## Immutable object and bundle format

Create pure `data/daily_partitions.py` and I/O `io/daily_partitions.py` under the
existing FINRA package. No shared framework or new provider package.

`parquet/partitions/YYYY-MM-DD/<facility_key>/` contains:
- `<table>/<object_sha256>/owner.json`, `receipt.json` and `data.parquet` for immutable table data;
- `bundles/<bundle_sha256>.json`, a canonical immutable daily bundle descriptor.

Fact/audit/capture/coverage/Silver/Gold rows use their literal admitted facility.
Membership obtains date/facility from its referenced capture record, rejecting
missing/duplicate capture identities. Research spans facilities: use the key
`scope_<sha256 of the exact ordered requested facility_ids>` for its combined
scope, never duplicate it under individual facilities. Derived rows are recomputed
by the existing collector before chunking, so their current/prior dependencies
and cutoff semantics remain unchanged.

Group rows without changing their within-group order. An object ID is SHA256 of
`{schema: fingerprint(table), trade_date, facility_key, rows}` with the existing
canonical JSON digest. Its owner is exactly the object-format ID, current
catalog_id, table, trade_date, facility_key and object_id. Catalog ownership
prevents cross-store adoption, even when values happen to match.

Use existing `parquet.write_table/read_table` and receipt keys unchanged. An
existing object must have exactly owner.json/receipt.json/data.parquet, correct owner/receipt,
logical digest and partition grain before reuse. The durable receipt is canonical
JSON bounded by64KiB, with exactly the existing six Parquet receipt fields. On
reuse read it independently of any bundle, validate/read the existing file with
that receipt, recompute its object ID from the decoded rows and compare the exact
expected logical rows. Bundle receipt and object receipt must agree. Thus an
installed object orphaned before bundle publication is independently verifiable;
a corrupt orphan refuses rather than being overwritten. It is never rewritten. A new
object is written/read back/fsynced in a private same-filesystem directory under
`parquet/.partition-staging/`, then atomically renamed to its content path and
parent fsynced. The private directory includes fsynced owner and receipt before
installation. Normal failures clean only that invocation's private directory;
hard-crash leftovers and installed unreferenced objects remain held. There is no
object garbage collection or deletion in this slice.

A bundle is canonical JSON with exactly schema_id (bundle format version),
trade_date, facility_key and `files`, mapping each nonempty table to its object_id
and unchanged Parquet receipt. Its SHA is the bundle filename and generation
reference. Write exclusively/idempotently with existing _put; bound it by the
implemented 64 KiB bundle-document limit (generation manifests remain bounded by1MiB). Empty tables have zero aggregates and retain their
pinned schema without inventing an observation/file. Empty facility captures still
have their coverage/capture/audit bundle evidence.

A daily generation retains all original manifest keys, adding layout and
partitions. `partitions` is a sorted list of exact
{trade_date, facility_key, bundle_id} references, unique by day/key, at most4096.
`files` changes only for this explicitly discriminated layout: each of the seven
tables has aggregate {rows, bytes, arrow_bytes}, summed from its referenced
receipts. Validate total rows/bytes/Arrow buffers with existing explicit budgets.
No arbitrary stored file path is accepted. Dates must be canonical ISO labels;
facilities must match the requested admitted set or its one exact research scope;
SHA values must be64 lowercase hex characters. Check every existing path component
for symlinks/non-directories before creating/reading children, and every file must
be regular. Bundle/object JSON must be canonical, size-bounded and exact-keyed.
Reject duplicated references, wrong grain, unsupported table/schema and conflicting
existing bytes. Corruption is not repaired or reclassified as missing data.

## Logical reconstruction and publication protocol

Read/verify bundles and objects, accumulating bounded per-generation counters,
then reconstruct the original seven tables. Captures merge by archived_at and
capture_sequence. Silver merges by first_seen_at/capture_sequence. Audit merges
by archived_at/capture_sequence; ties only occur within a single capture's daily
partition, whose original attempt insertion order is preserved. Membership merges
by its capture's archived_at/capture_sequence and preserves within-capture source
ordering. Gold and coverage concatenate by date and requested facility order;
research uses its one exact combined-scope partition. Do not use ticker sorting
to replace preserved binary/native order. Check membership capture references and
row grain while reconstructing. Existing source_state_sha256 must match exactly.

The existing ingestion lock and COMMITTED/PUBLISHED protocol remain: verify/recover
old head; collect source; install complete immutable objects/bundles; write only
owner.json/manifest.json in the generation stage; commit the reference manifest
with no frozen row copies; verify; rename stage; verify; replace current pointer;
mark published. Reuse existing failure checkpoints. Legacy staging cleanup already
allows owner/manifest, so daily stages need no unsafe recursive cleanup. Global
objects remain held after an uncommitted stage is cleaned. Missing committed
objects block recovery, preserving previous selected publication where applicable.
Read/recovery/health never create objects or probe the network.

Old reader releases will reject the new layout; retain the dual-layout reader
once an operator adopts daily publication. Deployment rollback is disabling future
opt-in before adoption or a forward fix retaining the reader afterwards, never
rewriting historical files/identities or rolling back current.json by hand.

## File changes and increments

A. Create data/daily_partitions.py, io/daily_partitions.py and
`tests/test_ssv_daily_partitions.py`: grouping/order, object identity, reuse,
receipt/grain/path validation and fault cleanup on invented rows.
B. Modify publication.py and io/catalog.py; create
`tests/test_ssv_daily_publication.py` and add disposable native cases in
`tests/test_ssv_postgres.py`: metadata-only journal, dual reads, historical read,
layout transitions and all existing failure boundaries. DDL stays byte-identical.
C. Modify cli.py, dagster_defs.py and operations.py. CLI `publish --layout` chooses
layout; `published --generation-id` selects history. Job launch field
publication_layout defaults auto, is validated before acquisition and forwarded;
materialization records actual layout. Retention labels partition objects and
private object stages as held; existing capture/version generation references
come from the common fully verified table read. No budget-policy rewrite.
D. Health accounts for the logical rows of every active legacy/daily generation
through bounded metadata preflight before table loading; daily generations must
have zero frozen snapshot_rows. T20 subsequently separates the active-history
allowance (default/ceiling10m) from state/per-generation2m/1GiB limits and excludes
verified retired legacy generations from active totals. Preserve those current
semantics and archive-backed legacy reads in mixed histories. Daily file/catalog
deduplication does not relax per-generation logical row/byte limits. Streaming
source collection/health and daily-object garbage collection remain separate.
E. Update DAGSTER.md, resources/dagster-ssv.yml, pipeline config README, FINRA
runbooks, Spec012 README/data contract/plan/todo/acceptance, master pipeline register
and current handoff. Create actual EGM and conformance evidence under
`specs/spec012/evidence/t19/`; preserve prior review reports. Fresh final reviewers
must cover affected prior Spec022/backfill source/doc record input sets to rebind
them honestly; unchanged unrelated policy/OTC records remain independent.

## Verification and delivery boundary

Read the required workflow/pinned QuantSmith guidance; two fresh read-only EGM
personas review this design and source context before implementation. Exit design
review after resolving actual findings. Characterize existing behavior offline,
then implement/test A/B/C incrementally and complete fresh final exact-byte review.

Run `.venv/bin/python -m pytest -q tests/test_ssv_*.py` and focused export/CLI/
Dagster tests, full offline regression, Ruff lint/format, canonical Dagster docs,
current EGM records and source/wheel packaging checks. Native tests require an
isolated disposable database/schema, never the operative FINRA schema. A synthetic
legacy-to-daily sequence must prove complete table/state equivalence, reuse
unchanged file hashes/mtimes and no growth in legacy frozen-row count across at
least three daily generations. Inject failures at every publication boundary;
verify a correction/reversion/removal, partial attempt, empty scope, interleaved
capture clocks and tampered/symlinked artifacts. Export/replay/health must keep
exact lineage and all raw files. No live acquisition or operative migration is
part of acceptance. Keep current finite warehouse/per-generation/health limits;
this slice improves reference storage, not an unlimited-history guarantee.

## December9 closeout from3c1850b

The existing implementation is checkpointed; this bounded closeout reconciles
current T20 behavior, completes canonical fresh review and proves acceptance.
Preserve previous actual returns/design_exit.json as historical evidence; add
current design_review.json and final review.json with exact reviewed-byte hashes.
Archive superseded current Spec022/backfill review records before rebinding them,
retain all actual returns/resolutions and use only newly completed reviewers that
read every required target/context/standard in those original records. Also cover
T20 review inputs if operator-documentation changes invalidate that record.

Add `scripts/verify_spec012_t19.py` as a standard-library subprocess driver with
`--python`, `--wheel-python`, `--work`, optional `--postgres-config`, and `--output`
arguments; refuse a pre-existing nonempty work directory and write JSON evidence.
Hidden worker modes execute the same absolute script with `python -I` and import
pipeline APIs from that interpreter. Use the project's source interpreter and
an independently installed wheel. It must exercise initial legacy plus at least
three daily generations (initial, no-change capture, correction), unchanged
object SHA/mtime reuse and zero added daily frozen rows; exact seven-table
source-collector/legacy/daily equality, historical reads, new-day publication,
reversion/removal/empty/partial behavior, bounded health and all export formats.
Use fixed synthetic capture clocks and compare identical stored roots across
source and installed readers so random run/generation IDs cannot mask differences.
Prove the wheel imports its installed package, outside source/PYTHONPATH, and
makes no provider request. Preserve raw bytes/lineage before and after read-only
checks. Exercise replay to a fresh fixture root and compare all seven tables.

Native parity uses a dedicated disposable PostgreSQL container/database/schema,
never config/pipeline.local.yml or the operative warehouse. Existing native
publication/recovery tests run with that dedicated config; additionally migrate
the synthetic mixed history, verify exact typed readback and catalog row counts,
then create a correction generation and recover an injected commit-boundary
failure after a newer source observation. Every native mutation is confined to
the disposable schema. Record actual command outcomes, source/wheel origins,
logical hashes/counts, unchanged artifact hashes/mtimes and native fingerprints
under evidence/t19; keep bulk roots/configs/logs ignored under data/operations/.

Complete runbook/config/contract guidance for auto/legacy/daily_partitions,
explicit historical reads, compatible-reader rollback, archive dependencies,
finite capacity and operator opt-in. No operative conversion occurs during
acceptance. Full tests, focused native/CLI/Dagster/export tests, Ruff, packaging,
canonical Dagster inventory and staged handoff freshness must pass. Reassess
per-generation1GiB headroom from existing read-only evidence only; source refresh
or capacity redesign is a separate bounded task. Acceptance moves the next queue
to OTC-T10, without implementing that separate pipeline here.
