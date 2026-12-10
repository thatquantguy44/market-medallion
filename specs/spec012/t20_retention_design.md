# SSV-T20 — Publication capacity and backed-up snapshot retention

## Authority and bounded requirements

On December9,2026 the user directed: “Make it a 10 million allowance and then
start recommending a policy for retention and start removing older snapshots”.
This authorizes deletion of redundant generated snapshots after review/verification;
raw Bronze, operational warehouse versions/membership/captures/audits, current
publication and rollback predecessor remain held. No source acquisition, schedule,
sensor, daily-layout adoption or external integration is part of this task.
SSV-T19 remains a separate unfinished acceptance. Work stays under Spec012 and
`pipelines/finra_short_sale_volume/` on `feat/finra-immutable-daily-partitions`.

SSV-REQ14: default/maximum aggregate **active publication** history allowance is
10,000,000 logical rows. Keep existing state/per-generation row (2,000,000),
per-generation byte (1GiB), HTTP, file and source-integrity bounds unchanged.
Add `max_publication_rows` to offline health/retention snapshot reads and CLI
`--max-publication-rows`; validate strict integer1..10000000 before source reads.
Each generation's verifier still receives existing `max_rows` / `max_bytes`.
This changes an admission budget, not a claim that ten-million rows fit memory
at once. All-generation metadata remains capped1000. Expose active/archived
publication counts and logical rows in health metadata.

SSV-AC17a: aggregate history above2m and at/below10m is admitted by metadata
preflight;10m+1, boolean or malformed limits refuse before any generation tables
are read. Existing per-generation2m/1GiB limits remain effective.
SSV-AC17b: deterministic dry-run selects only PUBLISHED legacy generations older
than the newest two, holding current, its predecessor, explicit pins, any pending
publication and all daily-layout objects. Pending publication/source attempts
block application. Invalid pins/keep counts, unsafe paths or broken chain refuse.
SSV-AC17c: archive and verify before deleting. User-specified archive directory is
outside the source root, regular and symlink-free; normalize both source and archive
to safe absolute paths and compare actual filesystem identity as well as lexical
ancestry, including relative/unresolved paths and case aliases; no secrets are written there.
Compressed archive contains exactly owner.json, manifest.json and seven Parquet
files, preserving bytes and names, with no executable extraction/path traversal.
Compare source to immutable catalog with the existing verifier before archive;
stream-copy/checksum exact bytes, bounded member/aggregate sizes, and verify typed
readback plus source_state hash from a temporary restored copy. Write an exclusive temporary archive, flush/fsync it, verify its restored typed
content, install it exclusively without overwriting an existing file, and fsync
the archive parent directory. Before receipt installation, durably create `parquet/retired`: reject unsafe
existing entries, mkdir/fsync the new directory, and fsync its parent `parquet`
(or use the existing durable _publish_directory helper). Only then install/fsync
the canonical receipt and its parent before SQL/file removal. Tests assert that
first-retirement directory creation and parquet-parent fsync precede receipt
commit and every destructive boundary. A completed orphan archive (installed before
receipt) is reused only after full restored validation against original frozen
catalog rows; conflicting/unsafe orphan archives refuse without overwrite.
Existing conflicting archive bytes refuse. Archive SHA, byte count, catalog identity, generation identity
and manifest SHA are bound by a canonical immutable retirement receipt under
`parquet/retired/<generation_id>.json`. Journal DDL and generation rows/manifests
remain byte-identical; there is no native identity/schema migration. Add `catalog.connect(..., writable=True)` as an
existing-only write mode, mutually exclusive with create=True. It performs the
same identity/schema/marker validation but skips all initialization on SQLite and
native targets. Native missing publication_identity or marker files must refuse
without recreating/repairing anything. Test those failures against exact before/
after fingerprints.
SSV-AC17d: receipt installation is the durable retirement commit, before deletion.
Canonical receipt installation stages in `parquet/.retirement-staging/`, outside
the strict retired-receipt inventory. A hard crash may leave held private stage
files; these never count as unknown canonical receipts and are not auto-deleted.
After it, generation is archive-backed even if a crash leaves its files or frozen
rows present. Before every SQL/file deletion continuation, including retries of
visible existing receipts/directories, re-fsync the archive and receipt files and
their directory chains through existing source/common ancestors. Visibility after
a failed fsync is not evidence of durability. Test pre-parent-fsync interruptions
and actual os._exit crashes at receipt link/commit boundaries. Application is idempotent: verify archive/receipt then transactionally
delete only that generation's `snapshot_rows`, followed by unlinking only validated
known snapshot files/directory. Retry completes partial cleanup. Persist the snapshots-parent directory even when
the retired generation directory is already absent on retry. An existing retired generation directory, including an empty one after the final
unlink, remains pending in health, the publication guard and different-plan skip.
Only the original saved plan may remove it and fsync the snapshots parent.
Publication must reestablish that removal durability before accepting cleanup as complete. Check
caller row/byte counters before archive extraction, preserving read limits. Never recursively
remove arbitrary paths or follow symlinks. Source/current pointer, live tables,
other generations and archive bytes stay unchanged. No archive garbage collection.
SSV-AC17e: health validates every retirement receipt and its archive hash/envelope,
retains catalog chain validation and reports archived generations; it verifies
active tables under the separate10m aggregate bound. Archived rows no longer
consume active-history allowance. Existing all-capture/version raw holds remain.
Explicit historical `publication.read(generation_id=...)` restores archived files
to a private temporary directory and applies existing manifest, schema, Parquet
receipt and logical-state validation; it permits zero frozen rows only with a
verified retirement receipt. Bind per-table frozen-row counts and SHA256 digests
of canonical `[row_number,body_text]` records (newline-delimited) in that receipt.
Health streams residual snapshot_rows ordered by table_name,row_number, requiring
known table names, contiguous zero-based ordinals, bounded canonical JSON bodies,
exact counts and matching per-table digests, or zero total rows after cleanup.
This detects partial deletion and same-count body/member corruption without reading
archived Parquet. Receipt digest counts must match immutable manifest table counts.
Temporary extraction never writes into the source
root. Current head must never be retired. Missing/corrupt archive, forged identity,
partial/conflicting frozen rows or unknown retirement receipts fail closed.
SSV-AC17f: frozen-row cleanup accepts only zero rows (already cleaned) or the exact
original immutable projection; partial rows refuse. Application uses the existing
coordinated nonblocking exclusive locks on existing regular `.acquire.lock`,
`.writer.lock`, then `.ingest.lock`, followed by an existing-only native writable
connection/advisory lock. Dry-run uses nonblocking shared locks in that same order.
All three locks must exist; a missing/unsafe lock refuses without initialization.
Hold locks through final cleanup. Refuse RUNNING acquisition journal entries,
unresolved Bronze captures and STARTED source attempts, not just pending publication.
Recheck a supplied dry-run stable plan/current-head identity after locking and
refuse stale plans. All pending publications are held.
Archive reads enforce exact member list, regular file flags, no encrypted members,
limits and recorded checksums. Missing/symlink files or archive parents refuse.
SSV-AC17g: prove legacy and mixed active/archived chain reads, current/previous
protection, pins, stale plans, faults after archive/receipt/SQL/files boundaries,
partial unlink recovery, corruption and prompt refusal for each held lock on invented
fixtures. Explicitly test receipt-before-SQL health with exact residual rows, zero
rows, partial rows and same-count changed canonical bodies on SQLite and native.
Assert archive fsync/install/receipt ordering and orphan reuse. Retry the original
multi-candidate saved plan after the first retirement commits; changed-head and
changed-policy plans must still refuse.
Run actual disposable native PostgreSQL parity before operative SQL cleanup.
Before operative deletion, save/checksum a FINRA-only backup and prove recovery
of the selected generation from its archive; final health/current/source fingerprints
must match the baseline except intentional retirement files/frozen rows.

## Implementation and policy

Add pipeline-owned `snapshot_retention.py` with explicit `plan`, `apply` and
archive/receipt verification helpers. Keep it separate from the existing raw-data
PRESERVE_ALL `retention-dry-run`. New CLI `snapshot-retention` defaults dry-run,
accepts archive directory, keep-last>=2 and optional pinned IDs; `--apply` requires
a saved plan JSON. Plans bind catalog/current IDs, candidate manifests and policy;
application compares an immutable projection: schema/catalog/source identity,
current-head ID/manifest SHA, keep/pin policy, archive directory, and selected
candidate IDs/ordinals/manifest SHAs. File/row counts and cleanup progress are
reported separately and are not compared as stale-plan fields. Derivation includes
already-retired matching candidates, so the original saved plan remains retryable
after one candidate commits, including multi-candidate partial success. A changed
head, policy, candidate manifest or conflicting receipt refuses. Recovery may resume committed
receipts even if active files/rows were partially cleaned; no new retirement is
inferred from absence. Errors retain archive/receipt and report cleanup pending. Publication refuses to
advance the head until committed retirement cleanup is complete; current reads
remain available. The saved-plan hash guard remains mandatory for every SQL/file
deletion. Later plans may only read-only skip a previously committed archive with
zero residual frozen rows and zero active snapshot files; they never delete under
a different receipt plan. Tests trace SQL to prove those skips perform no DELETE.

Integrate archive verification into publication._verify via a private helper
that reads verified archived files when a receipt exists and checks zero or exact
frozen rows; active generations retain their current strict frozen comparison.
Health branches before loading archived generation tables, validates receipts and
streams archive checksum/envelope only. Retirement receipts are recognized held
files in existing inventory/retention reporting. Do not change `catalog.DDL` or
native `DDL_SHA`. Catalog chain/ordinal metadata stays append-only.

Initial applied policy: keep current plus predecessor hot, preserve explicit pins,
archive older eligible legacy snapshots indefinitely, and remove only their active
copies and redundant frozen-row bodies. Retain compact generation metadata,
archives, raw captures, capture membership, observed revisions and audits.
Recommend a later time-based archive policy (90-day recent recovery, monthly
checkpoints for12months, pinned acceptance/research releases indefinitely) after
actual growth measurements; it is not automatic archive deletion in this slice.
Daily partition object garbage collection and streaming full-history health remain
separate. Retired archives become a required backup/portability dependency; old
readers cannot read retired snapshots. Rollback is a forward archive restore with
the compatible reader, not deleting receipts or repointing current.json by hand.

## Verification and evidence

Fresh read-only codebase_details and implementation_readiness reviews precede
implementation; retain actual native JSON and every finding decision. Then fixture
RED/GREEN increments, focused FINRA/CLI/health/catalog/native tests, full offline
suite, Ruff, packaging and Dagster inventory (behavior unchanged). Complete fresh
final review binding actual modified files. Native tests use a dedicated disposable
database/schema, never live source tables. Operative plan, baseline/backup hashes,
archive readback, exact deleted file/row counts, unchanged source/current fingerprints
and final readback live in ignored `data/operations/finra-retention-2026-12-09/`;
commit only aggregate/redacted acceptance evidence under this spec.
