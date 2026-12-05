# OTC-T09 — exact scoped Gold acceptance

Verified locally on 2026-12-02, America/New_York, on
`feat/otc-complete-population-features`, from main
`29ee77f579b5beef5d67559e5ea4389c46ef7220`. No implementation commit/PR yet.
This closes the invented-fixture portion of OTC-REQ09 / OTC-AC09 and Checkpoint C.
T10 typed snapshots are next; real-source conformance remains NOT_CHECKED.

The [design/wire contract](t09_design.md) defines read-only `pipeline.gold_panel`
and CLI `gold`. Each uses one existing current/as-of v2 panel, on SQLite or the
selected native PostgreSQL reader, followed by a pure transform. Existing inspect,
history, storage schemas and source state are unchanged. Gold rejects v1 until
explicit migration. Fixture admission precedes filesystem access.

Counts and sums remain lossless integer strings; every ratio is an unreduced
numerator/denominator string pair. A zero denominator yields null with
ZERO_DENOMINATOR; a zero numerator with a positive denominator remains defined.
Participant/security and attribution denominators never mix products, tiers,
weeks or raw symbol variants. Combined ATS fractions require both explicit,
complete products to report the security in that week/tier. Not requested,
unavailable, complete-empty or unreported symbols withhold combined totals/ratios
as WITHHELD_COVERAGE. Grouped and name-only identities remain explicit; unknown
identities stay unkeyable with a visible zero coverage bucket.

All original participant fields, tokens, first-seen, immutable value occurrence
and selected membership lineage are retained. Corrections, reversions, removals,
empty/revival and equal-clock sequence cutoffs match inspection. Failed refreshes
retain prior complete populations with DEGRADED_FIXTURE/latest-attempt evidence;
this makes no claim about current provider freshness. The pure boundary rejects
contradictory counts, coverage, identities, scope, clocks and latest-attempt
composition. Reader seal assurance covers the selected snapshot and referenced
versions; complete historical chain/inventory checks remain the history API.

| Verification | Actual result |
| --- | --- |
| Gold arithmetic/integration/admission/CLI/bounds | 90 passed, 1 optional native PostgreSQL skip |
| Entire OTC suite | 525 passed, 51 optional native PostgreSQL skips |
| Full offline repository suite | 2,422 passed, 207 optional skips |
| Ruff lint and format | Passed; 383 Python files formatted |
| Source and wheel build | Passed with `build --no-isolation` |
| Actual source/installed-wheel CLI comparison | 71 identical status/JSON/error results; installed import path verified |
| Fixture storage hashes/mtimes | Unchanged across Gold reads and rejected operations |
| Bounds | Existing explicit 312 partitions / 10,000 rows; Gold input/output <=64 MiB |

[Machine evidence](evidence/t09/verification.json) records counts and wheel hash.
Wheel checks cover six profiles and current/first/correction cutoffs for Gold,
inspection and history, all three combined tiers, bounded-read errors, legacy
Gold rejection/inspection, migrated-deferred and out-of-order capture cutoffs. A fresh wheel venv used existing system dependency
packages; the runtime package import was verified inside that venv.

The dedicated native parity case migrates only disposable fixture storage,
removes recovery SQLite, and compares current/cutoff Gold plus a new correction.
It was **NOT_RUN/skipped**: no dedicated disposable PostgreSQL server/configuration
was available. Docker Desktop was not started; no operational primary was touched.
Existing native storage acceptance remains its own dated evidence, not a new
runtime-health claim from this slice.

Two fresh EGM personas completed final review with no findings; the bounded
record verifies 21 exact design/code/test/context inputs. Actual
native returns, content bindings and prior findings/decisions are retained under
[evidence/t09](evidence/t09/); see [resolution history](evidence/t09/design_resolution.md).
This is a bounded persona review, not upstream full-loop convergence. Earlier
nonconforming status tokens are retained as historical input, never normalized
into successful review evidence. QuantSmith's checkout verifier still reports
drift; all 61 pinned guidance Git objects were independently verified read-only.
Agent-skills' 188 entries and EGM's 111-file guidance pin verify unchanged.

No real OTC source data, provider calls, Parquet, replay service, jobs or activation
were added. ICI remains gated on source-owner/operation-specific permission
evidence; NAAIM remains paused. Unrelated `prompts/` is preserved and excluded.

## Additional-export follow-up on the same branch

On 2026-12-03 the independently owned [Spec022](../spec022/acceptance.md) added
optional downstream copies after successful native runs, including OTC fixture
ingestion. T09's read-only Gold transform, clocks and complete-population rules
remain unchanged; T10 authoritative typed snapshots are still pending. The full
current branch passes 2,512 tests with 207 optional skips; 90 additional-export
tests pass. No live provider or operational PostgreSQL verification is inferred.
The current T09 review record is rebound to the actual completed whole-branch
reviews of all 21 current inputs, retaining the export test/provenance findings
and their explicit fixes under Spec022. Original T09 native returns above remain
historical evidence.
