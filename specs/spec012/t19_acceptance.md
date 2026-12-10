# SSV-T19 acceptance — immutable daily publication partitions

This slice completes the existing implementation on
`feat/finra-immutable-daily-partitions`, from verified base
`3c1850bf839e07ff5c514d856c3365e35c2f3393`. Resolve the enclosing publication
commit from Git. Scope is SSV-REQ13 / SSV-AC16a–f under the
[daily design](t19_design.md), compatible with [T20 retention](t20_acceptance.md).
The operative store remains on its selected legacy layout. Source acquisition,
live adoption, extra capacity and recurring activation are separate operations.

## Implemented behavior

Immutable date/facility objects reuse unchanged typed values and retain new
capture/membership/audit evidence. Each daily generation freezes exact bundle and
object receipts, writes zero duplicate catalog snapshot rows, and reconstructs
the original seven typed tables/order/state hash. Combined research uses its
exact multi-facility scope. Corrections, reversions, removals, valid empties,
partial observations and first-seen semantics remain source-owned.

Auto follows the current layout, starting legacy on a fresh store. Explicit
legacy/daily selection creates a generation without rewriting prior history.
Readers support mixed legacy/daily generations and T20 archived legacy snapshots.
Recovery completes frozen references despite newer ingestion. Unsafe, missing,
corrupt, duplicate and cross-store references refuse. Bundle/owner/receipt JSON
is capped at64KiB; generation manifests at1MiB/4096 references. Native DDL and
binding identities are unchanged.

## Actual conformance

The repeatable [driver](../../scripts/verify_spec012_t19.py) and
[machine evidence](evidence/t19/conformance.json) use invented data only.
The source package and an independently installed wheel agree on ten saved
legacy/daily generations: initial, unchanged capture, correction, new date,
second correction, reversion, removal, empty and partial evidence. Every
reconstructed table equals the source collector; source/wheel reads compare
identical stored generations rather than masking random identities.

Unchanged Silver paths, bytes and nanosecond mtimes are reused, while corrections
create new immutable objects. All existing partition files retain their hashes/
mtimes. Daily generations add no frozen rows. A fresh replay reproduces all seven
tables and original raw bytes. Synthetic T20 retirement archives only the old
legacy generation; source/wheel historical readback and bounded health still
agree. Exported Parquet, CSV, JSONL and research artifacts match across source and
wheel, with complete value round trips and unchanged source files.

A dedicated PostgreSQL17.6 container/database/schema receives the synthetic mixed
history. Migration preserves every historical table hash. A commit-boundary
failure followed by newer ingestion recovers the committed50 observation rather
than the newer70 observation. The installed wheel reads that recovered generation,
then publishes the newer state into the disposable native schema; source readback
matches it, old history remains readable, and frozen rows remain zero. Isolated
interpreter imports prove that wheel operations use the installed package.

The actual existing daily/native baseline passed58 tests. Current full-suite,
package, lint, canonical Dagster and exact-byte review results are recorded in
[evidence](evidence/t19/verification.json). Unit/CLI/Dagster/export fixtures also
cover publication failure boundaries, orphan retry/corruption, interleaved/equal
clocks, scope ordering and held retention objects. Private roots/configs/logs
remain ignored under `data/operations/finra-t19-acceptance-2026-12-09/`.

## Review and operation

Original reviewer returns and design_exit.json remain historical evidence.
Fresh [design record](evidence/t19/design_review.json) was checked before closeout
implementation; the64KiB documentation nits are resolved in the final documents.
[Final review](evidence/t19/review.json) binds current bytes and completed fresh
personas. Affected Spec022/backfill/T20 records retain superseded copies and are
rebound only to actual fresh reviewers covering every input. This is bounded
persona review, not upstream full-loop convergence. QuantSmith's current checkout
still differs from its pin; adopted parent guidance came from checksum-verified
pinned Git blobs, with no repin or copied runtime/data.

The [operator guide](../../docs/deployment/ssv_runbook.md#immutable-daily-publication-layout--ssv-t19)
and [configuration](../../config/finra_short_sale_volume/README.md#immutable-daily-publication-selection)
cover explicit selectors, current/historical reads, compatible-reader rollback,
archive dependencies and recovery. [DAGSTER.md](../../DAGSTER.md) remains the master
inventory; launch examples retain auto and closed live/scheduled gates. No stored
instance state, source access hold or operative layout changed.

Per-generation2m-row/1GiB limits still apply to the full logical projection;
physical reuse is not streaming or unlimited memory. T20's10m active-history
allowance is independent. The previous verified operative generation used
863,109,616 Arrow bytes, leaving210,632,208 bytes under1GiB at that checkpoint;
new captures require a new finite assessment. This fixture acceptance does not
certify live refresh headroom or source freshness. Daily objects stay held; no
shared-object garbage collection or archive expiry was activated. OTC-T10 typed
snapshots is the next engineering slice.
