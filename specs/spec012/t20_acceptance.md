# SSV-T20 acceptance — publication capacity and snapshot retention

Accepted December9,2026 on `feat/finra-immutable-daily-partitions`, from verified
base `d3b50924eb0016bb216733cee94cacd9f1ff8019`. Resolve this change's enclosing
commit from Git. The user authorized ten-million allowance and removal of older
snapshots; this changes generated-publication retention only.

SSV-REQ14 / SSV-AC17a–g are implemented under the
[reviewed design](t20_retention_design.md). Aggregate active publication history
now defaults to, and is capped at,10,000,000 logical rows. State/per-generation
ceilings remain2,000,000 rows and1GiB. Increasing history allowance does not raise
those independent limits or implement streaming full-history health.

The initial policy keeps current plus predecessor hot, honors explicit pins,
and holds pending/daily-layout generations. Older eligible legacy snapshots are
archived and restored/verified before any active copy or duplicate frozen row is
removed. Compact catalog generations/manifests, raw captures, operational versions,
membership and audits remain preserved. Archives are retained indefinitely.
Recommend a later review of90-day recent recovery copies, monthly checkpoints
for12months and indefinite pinned research/acceptance releases; archive expiry
and daily-object garbage collection are not implemented or activated here.

## Actual first cleanup

[Machine conformance](evidence/t20/conformance.json) records the checks and hashes.
A FINRA-only backup preserved1,787 source files/544,624,968 bytes, plus a native
schema dump. An actual isolated restore matched all10 native table fingerprints.
Only generation `49235c42-79ea-43fb-90d6-932d145f354e` was selected by the saved
plan. Its verified archive is15,480,346 bytes;9 active files/15,845,719 bytes and
88,082 duplicate frozen rows were removed. Active frozen rows fell from1,198,353
to1,110,271. Both current `66c5611f-8148-4e74-b06b-01182266cc17` and predecessor
`34017103-9b2e-43aa-be6b-3ce60a1dba9d` remain active.

All other source files, the current pointer and the other9 native tables match
baseline fingerprints. The exact retained frozen-row projection matches the
precomputed exclusion of only the selected generation. Archive-backed historical
readback matches the original typed tables and every receipt's canonical frozen
row digest. Generation catalog metadata/chain are unchanged. Removed active bytes
are not a net disk-saving claim: recovery archives and full backups remain, and
PostgreSQL DELETE does not promise immediate physical file shrinkage.

Final offline health confirms **PUBLISHED**,2 active/1 archived generations,
1,110,271 active/88,082 archived logical rows and no pending publication/cleanup
or unresolved captures. Partition reports match baseline exactly:54 COMPLETE
and21 calendar-closed pairs. Overall health remains **DEGRADED** (CLI exit2)
because captures are stale and API release timing is unknown; this operation
does not claim refreshed source coverage. The dedicated restore/test container
was removed after verification; backup files remain.

Private backup/plan/scripts/logs/archive and complete source fingerprints are
ignored under `data/operations/finra-retention-2026-12-09/`; no source data,
credentials or runtime configuration is committed with this evidence.

## Verification and remaining work

All66 retention tests pass on SQLite/disposable native PostgreSQL; the full suite
passes **2,754 tests /92 optional skips**. Ruff check/format, source/wheel builds,
and the canonical Dagster inventory (8 jobs /8 schedules /12 sensors) pass.
Fault tests cover archive/receipt durability, orphan reuse, real process exits,
SQL/file boundaries, last-unlink empty directories, missing-parent fsync retries,
caller read budgets, source locks, stale plans and read-only later-plan skips.

[Current exact-byte review](evidence/t20/review.json) validates two actual fresh,
completed, clean persona returns. Earlier actual findings and decisions remain
under [T20 evidence](evidence/t20/design_resolutions.md); the initial design record
is historical phase evidence. This is a bounded persona review, not a claim of
upstream full-loop convergence. QuantSmith's checkout still differs from its pin;
adopted guidance was read from checksum-verified pinned Git blobs, without
repinning or copying its runtime/history.

No provider request, source refresh, operative daily-layout adoption, recurring
retention or automation activation occurred. SSV-T19 final acceptance remains
next, followed by OTC-T10. NAAIM's pause and existing source/access holds remain.
