# OTC-T10 — exact typed snapshots and recoverable publication

## Scope and authority

The user requested typed snapshots after SSV-T19 acceptance. Work starts from
84117032bf86554075d021f46e6e558ad82f4cdc on
`feat/finra-immutable-daily-partitions`; no PR is created by this task.
OTC-REQ10 / OTC-AC10 and common C07 own this slice. Preserve T09 exact Gold,
all six invented profiles, source identity/completeness/clocks, current/as-of
selection and real-source denial. No acquisition, operative namespace migration,
provider schema expansion, replay service, retention deletion, jobs or automation.
OTC-T11 follows acceptance. Other pipelines and vendored guidance stay unchanged.

## Public interface and increments

Add pipeline-owned `publication.py` with `publish`, `read`, `recover` functions.
Every entry admits `operation=fixture` before any filesystem/database access.
`publish(root, *, partitions, approved_use, as_of=None, as_of_sequence=None,
max_rows=10000, max_bytes=67108864, _fault=...)` uses explicit validated partitions.
`read` accepts optional `generation_id` and the same budgets; `recover` resumes
only committed frozen content. Reads never initialize or repair storage.
CLI names are `publish-snapshot`, `snapshot`, `recover-snapshot`, all requiring
`--invented-fixture`. Publication requires repeated `--partition` selectors and
supports existing cutoff flags; historical reads use `--generation-id`.
`run`/`ingest-capture` retain their existing source/automatic-copy semantics.
No implicit all-partition publication or automatic new publication is introduced.

T10a: pure `data/snapshot.py`, typed `io/parquet.py`, codec tests.
T10b: `io/snapshot_catalog.py`, `publication.py`, journal/fault tests.
T10c: CLI integration and actual CLI checks (no pipeline.py change is required).
T10d: native-source and source/wheel conformance, final review and owning docs.
Each increment is limited to at most five implementation/test files plus docs.

## Coherent source and derivative catalog

Validate the existing source root and warehouse v2 through `warehouse._root`,
`_base`, `_connection`; legacy stores require the existing explicit migration.
Bound native roots continue validating their configured primary and fail closed
if unavailable, even for snapshot reads/recovery. Never use retained SQLite source
files as a fallback. Under the existing root `.writer.lock`, read source membership
and latest attempts in one transaction via `history_read.inspect`, derive Gold
once through `derive_features`, and require COMPLETE_FIXTURE for every requested
partition. Missing, partial or degraded selected coverage refuses a new snapshot;
complete empty partitions are admitted with zero observations and retained coverage.
Explicit historical cutoffs retain their existing capture/sequence semantics.

The publication journal is a **derivative filesystem catalog**, independent of
the operational source warehouse. It lives at `parquet/catalog.sqlite`, for both
SQLite and native PostgreSQL source roots. This choice avoids silently changing
the native source DDL/identity or migrating an operative schema. PostgreSQL still
owns all source observations/membership; the local catalog freezes only generated
snapshot state and its file protocol. Publication APIs always validate the selected
source backend; the derivative catalog never provides source fallback. Native
parity must prove all existing source table fingerprints/DDL/identity stay unchanged.

Use a separately owned catalog identity (UUID, canonical root SHA, format/schema
fingerprint) and append-only generation records: id, contiguous ordinal, previous
ID, COMMITTED/PUBLISHED, generated/published UTC times, immutable manifest/body
and canonical hashes. Frozen body includes request and complete exact Gold.
New catalogs use SQLite rollback journal, FULL/EXTRA synchronous mode, foreign
keys, application/user/schema markers and a256MiB hard page/file budget. At most
100 generations; frozen body per generation <=caller byte bound. No catalog schema
repair/migration occurs on read. Foreign/changed schema, identity or unexpected
WAL/shared-memory files refuse. A read encountering a rollback journal refuses
rather than triggering hot-journal repair; authorized writer recovery may use
normal SQLite rollback after validating safe paths and storage identity.

Catalog creation occurs only after source/request validation. A partial first
initialization cannot advertise a publication and must fail closed. Existing
catalogs are never overwritten or silently reset. Root/path ownership and known
staging contents are validated before cleanup. Preserve all published generations.
The coordinated existing regular root writer lock is acquired nonblocking and
held across collection/publication/recovery; missing/unsafe locks refuse rather
than creating them on read. No source network client/probe is involved.

## Exact logical and typed contract

Format is `finra-otc-parquet/1`. Four files: `participants.parquet`,
`populations.parquet`, `combined.parquet`, `coverage.parquet`.
Participants are flattened T09 participant records, populations omit their nested
participants, combined retains exact cross-product Gold, coverage freezes the
partition/publication/latest-attempt descriptors. Preserve original deterministic
ordering. Frozen Gold is revalidated by reconstructing its canonical source panel
(strip only the four T09 feature additions) and comparing `derive_features` exactly.
This validates count totals, rational denominators/null reasons, scope and lineage.

Expose typed reporting week/date fields as date32, aware capture/first-seen clocks
as UTC microsecond timestamps, sequences/row counts as int64, identity/source
symbols and supplied IDs as strings. Never infer IDs or midnight publication.
Participant share/trade counts use decimal128(38,0); aggregate quantities and
exact ratio numerator/denominator structs use decimal256(76,0), nullable when
withheld/undefined. The current38-digit/10000-row source limits fit those wider
aggregate fields without float conversion or ambient Decimal rounding.
Record original token strings, identity basis, capture/version IDs and membership
lineage. Each row additionally retains complete canonical `record_json` so no
context/coverage field is discarded. Reads must compare every typed column to a
reconstructed expected table, not merely parse record_json. Schemas include
contract/table/origin/unit metadata and serialized Arrow schema SHA fingerprints.

Caller `max_rows` is a strict integer1..10000 bounding selected participant rows;
`max_bytes` is a strict integer1..64MiB. Gold/frozen canonical body, aggregate
Arrow buffers and aggregate four-file bytes independently obey the byte budget.
Each table is bounded by source row/partition counts (physical aggregate at most
3*max_rows+312; coverage <=312). Metadata is <=1MiB. Validate manifest counters,
file checksums, schema/footer row counts before materializing Parquet. Reject
symlinks/nonregular files and unexpected generation files; preserve empty schemas.
Counters and logical hashes bind immutable catalog facts, request and root/catalog
identity. Typed readback must match frozen state and exact source flags.

## C07 protocol and crash recovery

Directories: `parquet/.staging/<generation-id>/` and
`parquet/snapshots/<generation-id>/`, plus `parquet/current.json`.
A generation contains exactly owner.json, manifest.json and four typed files.
The pointer contains generation ID, ordinal and manifest SHA bound to the catalog.
No glob-reading, pointer regression, multiple pending generations or broken chain.

1. Admit/validate request and budgets; lock root; validate source and existing
   catalog; reconcile any pending generation before collecting a fresh state.
2. Read one coherent source transaction, derive/validate full complete Gold and
   freeze request. Equal current request/state is idempotent. Create a new UUID
   and stage typed files, owner and manifest; read back every typed value.
   Fsync files and stage before journal commit.
3. Transactionally append COMMITTED plus immutable frozen body/manifest and hash.
   No source warehouse row is changed. This is the C07 snapshot DB commit.
4. Finalize directory by same-filesystem rename and fsync its parent; verify
   all files against frozen catalog state, never recollecting mutable source.
5. Atomically replace and fsync current.json and its parent, then transactionally
   mark PUBLISHED with a UTC event time. Prior generation bytes stay immutable.

Fault points: staged, before_commit, committed, finalized, pointer, before_mark,
published. Also characterize partial file writing/finalization and concurrent root
writers. A failure before catalog commit keeps the previous pointer; uncommitted
known owned stages are cleanup-only and never published. A failure after commit
resumes the exact frozen generation (even after newer ingestion), re-verifying
files and all hashes. A selected COMMITTED generation after pointer update is a
coherent readable generation with recovery_required true; final marking is pending.
Recovery never reconstructs lost committed files from newer source state. Missing,
corrupt, foreign, unsafe or unexpected artifacts refuse without replacing them.
Readers validate one pinned pointer/catalog generation under the root lock and
may select an explicitly published historical ID; they never repoint current.
No previous clean pointer means NOT_PUBLISHED/error, never an invented empty state.

## Acceptance, evidence and compatibility

Characterize all six profiles plus two-product/multi-tier selections; exact38-digit
counts (>int64), leading IDs/suffixes, date precision, null/zero ratio semantics,
grouped attribution, complete empty, unavailable/partial/degraded refusal and
current/as-of membership. Prove typed+canonical round trips and frozen Gold equality,
untouched source tables/raw files, no duplicate on unchanged publication, correction/
reversion/removal history and explicit prior-generation reads.
Inject every C07 fault on SQLite and disposable native PostgreSQL; after a committed
fault ingest newer values, then prove recovery selects the old frozen facts.
Test tampered files/schema/typed columns/metadata, missing objects, cross-root/unsafe
paths, budget refusal before writes, legacy refusal, concurrent locks and no-network
admission failures. Verify actual CLI invocations and isolated installed-wheel
read/write parity on invented roots. Never load operative OTC config or populate
its empty primary. Existing source/native contracts and automatic copies regress.

Record actual fresh codebase_details and implementation_readiness design returns
before implementation, finding decisions, then a fresh exact-byte final review.
T09's existing review record includes affected CLI/data-contract inputs: preserve
its old record and rebind only after final reviewers read its full required input
set. Unchanged unrelated review records should continue validating. No MANIFEST or
Dagster inventory change is planned. Keep new acceptance/evidence under Spec013.
Run focused OTC/CLI/native tests, full regression, Ruff, package and canonical
Dagster inventory checks. Update README/data contract/plan/todo, master register
and current handoff; next engineering is OTC-T11. Commit/push the accepted bounded
slice on the existing branch under the user's continuing publication instruction.

## Review amendments — exact inventory, identities and public results

The normative [four-table schema](t10_schema.md) fixes column order, nested
children, nullability, metadata and every projection path. Implement it directly;
record_json supplements the typed columns. This resolves OTC-T10-CB-01/IR-T10-01.

Create: `data/snapshot.py`, `io/parquet.py`, `io/snapshot_catalog.py`,
`publication.py` under `src/market_data_pipeline/pipelines/finra_otc_transparency/`;
`tests/test_otc_parquet.py`, `tests/test_otc_snapshots.py`,
`tests/test_otc_snapshots_postgres.py`; `specs/spec013/t10_acceptance.md` and
`specs/spec013/evidence/t10/` actual review/conformance records.
Modify: existing OTC `cli.py`, `tests/test_otc_cli.py`; Spec013 README/data_contract/
plan/todo, docs/pipelines.md and docs/handoffs/project_bootstrap.md/state JSON.
No deletions. Source warehouse, native adapter, pipeline ingestion/exports and
shared modules stay unchanged. T10a uses data/snapshot+io/parquet+codec tests;
T10b uses catalog+publication+snapshot tests; T10c uses CLI+CLI tests; T10d uses
native tests/conformance and owning docs. This resolves OTC-T10-CB-02.

### Independent catalog ownership and hot recovery

`parquet/identity.json` is canonical <=64KiB and exactly
{format:'finra-otc-snapshot-catalog/1', catalog_id:UUID, root_sha256:SHA256 of
canonical absolute root, schema_sha256:SHA256 of the fixed catalog DDL list}.
Fsync this independently before installing the catalog. The SQLite singleton
identity row repeats that exact object and hash. Generation owner.json is exactly
{format:'finra-otc-snapshot-owner/1', catalog_id, root_sha256, generation_id} and
is written/fsynced first, before any typed stage file. Unknown/unsafe stage entries
refuse cleanup. Partial known owned stages may be cleaned without publishing them.

Initialization creates/fsyncs a private catalog file before exclusive installation
and parent fsync. A crash with identity.json but no catalog can retry only the
same identity, with no published directories or unrelated entries. Abandoned
`.catalog-init-<catalog-id>-<nonce>.sqlite` files/sidecars remain held, never adopted
or deleted; bound their count at10 and refuse other entries. Missing identity for
an existing catalog, identity/schema/UUID mismatch or partial installed catalog
refuses, never resets. Source validation still precedes initial ownership writes.

Before any normal SQLite open: validate independent identity, regular bounded
catalog file/header, no WAL/shm, and use a read-only **immutable** probe connection
(which ignores rollback files) to check application/user/schema markers and the
singleton identity against the independent marker. The probe never repairs.
Readers refuse any rollback journal or transaction guard without mutation.

Every writer transaction installs/fsyncs canonical `parquet/transaction.json`
before BEGIN IMMEDIATE, containing exactly format='finra-otc-catalog-transaction/1',
catalog_id, operation_id:UUID, before_sha256, after_sha256:null. Hashes describe
all SQL identity/generation rows in fixed column/ordinal order as newline-delimited
canonical lists, streamed without decoding frozen bodies. After DML, update/fsync
the guard's after_sha256 from the uncommitted SQL view; only then COMMIT, fsync
the catalog, remove the guard and fsync parent. Ordinary exceptions rollback and
verify the before fingerprint before removing the guard. Faults/crashes retain
any unresolved guard; the identity/schema tables are immutable after creation.

A writer encountering a journal must also find a valid owned guard. Copy bounded
catalog and journal bytes (regular/no symlink; DB<=256MiB, journal<=272MiB) to a
private temporary directory, allow SQLite rollback **only on that copy**, verify
its independent identity/schema and logical fingerprint equals guard.before or
its non-null guard.after. Reject foreign/mismatched/corrupt recovery without any
live mutation. Only then may a normal live rw open perform its corresponding
rollback; verify its fingerprint equals the verified copy before guard cleanup.
A leftover guard without a journal is removable only when immutable-probe identity
and live logical fingerprint match before/after. A journal without a guard refuses.
Recovery does not authenticate the provenance of a SQLite journal: its format
contains no catalog/operation UUID. Admission is based on proven logical-state
equivalence with our durable guard and identity, not a claim of journal ownership.
Tests must prove foreign catalog identity, and a journal recovering any state
outside our guard.before/after, leave every live byte unchanged. Also test a
schema-compatible foreign journal that leaves our identity intact and recovers
exactly guard.before: it is accepted as logically equivalent, never labelled
source-authenticated. This preserves C07 facts and avoids an impossible provenance
guarantee; see [SQLite journal format](https://www.sqlite.org/fileformat2.html#the_rollback_journal). This resolves IR-T10-02 while
preserving recoverability of actual uncommitted/committed crash boundaries.

### Public envelopes and selectors

`read(root, *, approved_use, generation_id=None, max_rows=10000,
max_bytes=67108864)` and `recover(root, *, approved_use, max_rows=10000,
max_bytes=67108864, _fault=...)` complete the signatures. UUID selectors are strict.
All successful APIs return exactly: format='finra-otc-snapshot/1', status='PUBLISHED'
if selected journal is PUBLISHED else 'RECOVERY_REQUIRED', generation_id,
ordinal, state (COMMITTED/PUBLISHED), generated_at, published_at (null until marked),
recovery_required (whether any committed generation remains), manifest_sha256,
request, row_counts for four tables, origin='INVENTED_FIXTURE',
source_conformance='NOT_CHECKED', knowledge_basis='OBSERVED_CAPTURE', and gold
(the complete frozen T09 object). Read reconstructs/verifies all four typed tables;
Parquet consumers can read the actual files using the pinned schema contract.
Idempotent publish/recover returns the identical selected envelope, never a new
success time. A selected COMMITTED pointer is readable with recovery_required true,
state COMMITTED, status RECOVERY_REQUIRED and published_at null. Recovery completes
the frozen generation then returns PUBLISHED. No current pointer means a ValueError
(NOT_PUBLISHED), not an invented result or empty publication. Complete fixture-empty
snapshots still return PUBLISHED and zero observation rows with coverage retained.

`publish-snapshot` accepts root, repeated partition, fixture acknowledgement,
cutoff/sequence and max-rows/max-bytes. `snapshot` accepts root, acknowledgement,
optional generation-id and limits, no partition/cutoff; `recover-snapshot` accepts
root, acknowledgement and limits only. CLI emits JSON on success: exit0 only for
PUBLISHED with recovery_required false, exit2 for coherent RECOVERY_REQUIRED or PUBLISHED with recovery_required true,
exit1 with existing sanitized OTC_LOCAL_OPERATION_FAILED on missing/invalid state.
Argument errors remain argparse exit2. Missing snapshots and missing/unsafe roots
must leave the filesystem unchanged. This resolves IR-T10-03.
