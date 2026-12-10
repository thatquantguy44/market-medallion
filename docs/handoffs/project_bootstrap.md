# Project bootstrap and master handoff

Last updated: 2026-12-09.

## Agent start here

**Completed user-directed OTC-T10 typed snapshots.**
Branch `feat/finra-immutable-daily-partitions`; implementation/acceptance commit
`d7b8c358099b0f96dc459eb1d5af618a46d6d75d` is verified on origin. Its base is
`84117032bf86554075d021f46e6e558ad82f4cdc`; no PR. This documentation closeout
records that observed publication SHA; resolve its enclosing commit from Git. [Acceptance](../../specs/spec013/t10_acceptance.md)
and [actual conformance](../../specs/spec013/evidence/t10/conformance.json) deliver
explicit four-table exact Parquet, a separately owned derivative catalog and C07
frozen recovery on fixture SQLite/native PostgreSQL roots. Source/native DDL,
ingestion and automation are unchanged; every actual provider profile stays gated.

Final verification: **642 OTC/native tests; full2820 passed/92 optional skips**;
Ruff lint/format, source/wheel build and50 Dagster-documentation tests pass with
unchanged8/8/12 inventory. Isolated installed-wheel conformance matches all six
profiles/18 participants across three generations, recovers frozen50 despite newer70,
and publishes current70 without changing ten native source tables. All41 checked
raw files and the original generation's6 files retain hashes/mtimes. Actual
process exits, guarded hot rollback, typed corruption, ownership and all three
byte-budget preflights are characterized. The dedicated test container/volumes
and conformance schemas are disposed; ignored fixtures/logs remain local.

Both actual fresh final reviewers read all47 required inputs and returned no
findings. [Current T10 review](../../specs/spec013/evidence/t10/review.json) and
[T09 rebind](../../specs/spec013/evidence/t10/record_rebinding.json) preserve the
superseded record and every prior native finding/decision. Safety fixes validate
both generation parents before a move and preflight canonical, Arrow and encoded
Parquet budgets before first ownership/new staging. Native authors saved their
own exact JSON reports; no parent-generated report was adopted. This is bounded
review, not full upstream convergence. QuantSmith guidance was read from pinned,
checksum-verified Git objects because the external checkout still differs.

Exact next implementation is **OTC-T11 archived source replay**, following the
structured pickup below. No real source acquisition, operative population,
retention sweep or job activation occurred. Preserve NAAIM's pause and ICI/
Presidential source holds; FINRA live capacity/adoption and SEC URL repair remain
separate. Prior completed-task notes below describe their dated checkpoints.

**Completed user-directed SSV-T19 final acceptance.**
Branch `feat/finra-immutable-daily-partitions`, verified base
`3c1850bf839e07ff5c514d856c3365e35c2f3393`. Runtime implementation is unchanged
from that source checkpoint; this enclosing commit records conformance, operator
docs and acceptance. Resolve/verify its SHA and origin branch from Git. No PR was
created by this closeout. [Acceptance](../../specs/spec012/t19_acceptance.md) and
[machine evidence](../../specs/spec012/evidence/t19/conformance.json) complete
SSV-REQ13 / SSV-AC16a–f, with T20's10m active-history allowance and unchanged
2m-row/1GiB per-generation bounds.

Actual synthetic conformance: source and isolated installed wheel agree on ten
legacy/daily generations, exact seven-table reconstruction, raw replay, historical
archive reads and complete Parquet/CSV/JSONL/research export values.53 raw files
and257 immutable files retain hashes/mtimes; daily generations add zero frozen
rows. Fixture T20 cleanup removes only the old legacy generation's34 frozen rows.
Disposable PostgreSQL migration retains every historical table hash; recovery
finishes committed50 despite newer70 ingestion. The installed wheel then publishes
the newer native state and source readback matches; old generations remain readable.
The dedicated test container/volumes were removed after checks. All bulk roots,
configs/logs and wheel environment remain ignored/private; no operative root or
live runtime configuration was used.

Verification:58 daily/native baseline tests; full **2754 passed /92 optional skips**;
50 final Dagster-documentation checks, Ruff, source/wheel build and canonical8/8/12
inventory pass. The conformance driver is included in the source distribution;
the one-line MANIFEST inclusion follows the existing verifier pattern and received
ordinary review, followed by two clean fresh packaging/policy reviews covering
the complete affected Spec021 input set. Runtime package files match the exact
tested installed wheel. The final extracted source archive validates all seven
current review records offline;45 focused policy tests pass.
Actual fresh final reviewers read all72 required inputs and returned
no findings. [T19 review](../../specs/spec012/evidence/t19/review.json), current
Spec022/backfill/documentation/T20 bindings and independent Spec021 policy verify.
[Rebinding map](../../specs/spec012/evidence/t19/record_rebinding.json) preserves
superseded records and prior finding decisions. Earlier design phase records are
historical byte bindings.64KiB bundle/1MiB generation-manifest documentation nits
are fixed; no limit was expanded. This is bounded review, not full-loop convergence.
QuantSmith's current checkout still differs from its pin; adopted parent guidance
was read from checksum-verified pinned Git blobs, without repinning.

Exact next engineering pickup: **OTC-T10 typed snapshots**, owned by
`specs/spec013/todo.md`, plan and data contract. Start that separate bounded design
from the current pushed branch/latest reviewed base; retain fixture-only source
admission and reviewed OTC-T09 exact scoped Gold. No OTC implementation starts
in this T19 closeout. FINRA live refresh/adoption first needs a new finite assessment:
the previous verified generation used863109616 Arrow bytes (210632208 bytes below
1GiB at that checkpoint); fixture acceptance does not certify new live headroom.
The latest operative health remains the dated T20 readback below, including stale
captures/UNKNOWN_API_TIMING. SEC URL compatibility repair remains separate.
No provider request, operative layout conversion or stored automation change
occurred. NAAIM remains user-paused; ICI/Presidential live and existing access
holds remain gated. Keep the compatible daily/archive reader and all referenced
objects, metadata and archives with backups.

**Completed user-directed SSV-T20:10m capacity and backed-up snapshot retention.**
Branch `feat/finra-immutable-daily-partitions`, verified source/base
`d3b50924eb0016bb216733cee94cacd9f1ff8019`; no PR. This enclosing commit is the
publication closeout; resolve/verify its SHA and origin ref from Git. The user
explicitly authorized removal of older generated snapshots. [Acceptance and
actual conformance](../../specs/spec012/t20_acceptance.md) supersede the old2m
aggregate history boundary, while preserving2m-row/1GiB per-generation limits.

The default/ceiling is now10,000,000 active publication-history logical rows.
Manual retention keeps current plus predecessor and pins, holds pending/daily
layouts, verifies durable archives before removing only redundant active files
and frozen rows, and preserves raw/source revisions/membership/audits and catalog
metadata. The first cleanup archived49235c42 and removed9 files/15,845,719 bytes
plus88,082 duplicate frozen rows. Current66c5611f, predecessor34017103, all other
source files/current pointer and the other9 native tables match baseline hashes.
Archive-backed typed readback matches. FINRA-only backup restore matched all10
table fingerprints; the disposable test container was then removed. Backups and
archives remain ignored under `data/operations/finra-retention-2026-12-09/`.

Actual final health: PUBLISHED,2 active/1 archived generations,1,110,271 active/
88,082 archived logical rows, no pending cleanup/publication or unresolved captures.
All75 partition reports match baseline (54 COMPLETE/21 calendar-closed).
Overall health is still DEGRADED for stale captures/UNKNOWN_API_TIMING; no source
refresh is claimed. Keep archives and compatible readers with source backups.
Suggested future archive expiry is90-day recovery/monthly12months/pinned releases
indefinitely; this slice retains all archives and activates no retention automation.

Verification:66 retention SQLite/native checks; full **2754 passed /92 optional
skips**; Ruff, source/wheel builds and canonical Dagster8/8/12 inventory pass.
Two actual fresh final reviewers returned clean findings; the current exact-byte
[evidence record](../../specs/spec012/evidence/t20/review.json) verifies. Earlier
actual findings/decisions are retained; historical design records are not current
byte bindings. QuantSmith's external checkout still differs from its pin; adopted
guidance was read from checksum-verified pinned Git blobs without repinning.

Exact engineering pickup: finish SSV-T19 final canonical review and remaining
source/installed-wheel conformance/operator acceptance, then OTC-T10. Native
regressions ran in this task, but T19's separate acceptance remains incomplete;
no operative daily-layout adoption occurred. For more FINRA refreshes, reassess
per-generation1GiB capacity independently; T20 changes aggregate allowance only.
SEC's exact official URL-path compatibility repair remains a separate manual
refresh blocker. No provider request or automation state changed here: NAAIM stays
paused, ICI/Presidential live gated, and existing source/access holds remain.

**Completed operation 2026-12-09: dynamic manual refreshes with explicit blockers.**
Source/checkpoint `e8cafcc0570f16aee9d38153b0a8bb74c293d806` is committed and
verified on origin at `feat/finra-immutable-daily-partitions`; no PR was created.
This documentation closeout follows; resolve its enclosing commit from Git.
The user selected eligible refreshes through today's New York date and dynamic
windows. [Execution report and all62 run IDs](../operations/manual_jobs_2026-12-09.md)
record59 SUCCESS /3 FAILURE with no active/queued runs at final readback.

AAII's runtime Nov11–Dec9 overlap found0 new revisions;2052 reported dates through
Dec3 remain healthy. All54 Nasdaq/NYSE selected dates/providers throughDec8
succeeded; native readback has33 COMPLETE /21 COMPLETE_EMPTY and no planned gaps.
FOMC's built-in recent-year mode resolved2025–2026, acquired30 documents using32
data requests /9707528 bytes, and passed archive health. Presidential offline
rebuild/snapshot/capture inventory/review are VALID, with stale captures and2023
study coverage still explicit. No live Presidential source was fetched.

SEC's corrected Sep15–30 overlap and Oct1–14 captures succeeded;51410 new versions
bring native facts and verified selected typed publication to168435 rows through
Oct14. The original erroneous Sep16 manifest rejection is retained. Oct second
half and Nov first half then failed startup HTTP404 on the admitted old URL path;
the official index lists a newer path the adapter currently rejects. No guard was
bypassed. Remaining SEC refreshes need a separate reviewed exact-path compatibility
repair and retry. Source coverage remains PARTIAL, not certified complete.

FINRA was held before acquisition/publication:1198353 existing frozen rows plus
996925 comparable generation rows =2195278, above the2000000 aggregate health
ceiling. The current operative generation/layout is unchanged. Finish T19 final
review/native conformance and its separately documented capacity work before
another operative publication. AAII/FINRA/FOMC schedule windows are dynamic;
SEC/Reg SHO still require explicit partition selectors. The one-off dynamic
preparation is not a permanent discovery implementation.

Evidence/configs are ignored under `data/operations/manual-refresh-2026-12-09/`.
Stored NAAIM schedule remains STOPPED; both FOMC alert sensors remain RUNNING;
other stored automation state is unverified. No UI/daemon, schedule/sensor state,
permanent config or access gate was changed. NAAIM stays paused; ICI/Presidential
live stay gated; OTC has no job. Exact next engineering pickup remains SSV-T19
acceptance, then OTC-T10; SEC URL/discovery repair and FINRA health capacity are
explicit bounded follow-ups, not silently completed work.

**Publication checkpoint 2026-12-09: SSV-T19 immutable daily partitions.**
The user requested committing and pushing all pending changes on
`feat/finra-immutable-daily-partitions`, based on merged main
`31b918d9700c8d7051809708f40e6266fb886bc9` (PR35, verified merged December5).
No PR exists for this branch; this checkpoint is not final slice acceptance.
The commit containing this panel is the checkpoint publication; resolve its SHA
from Git and verify its origin ref before continuing.

The pending implementation includes pure daily grouping/content identities,
immutable objects with durable receipts, metadata-only generation references,
legacy/daily reads and recovery, explicit historical reads, CLI/job layout
selection, export equivalence and logical health/retention accounting. Invented
fixtures now exercise those paths. [Design](../../specs/spec012/t19_design.md)
and [task](../../specs/spec012/todo.md) own the bounded scope. Current validation:
125 focused passes; full offline **2565 passed /215 skipped**; Ruff lint/format,
Dagster inventory **8 jobs /8 schedules /12 sensors**, source/wheel build and
pinned agent-skills/EGM bundle integrity pass. Optional native tests are skipped;
no disposable PostgreSQL parity or installed-wheel conformance is claimed.

Existing actual design reviewer returns and findings are preserved under
`specs/spec012/evidence/t19/`. Its `design_exit.json` is a historical phase note,
not a verifier-compatible bounded-review record: `--review` rejects its fields.
Final exact-byte implementation review and affected prior evidence rebinding are
**NOT_RUN**, not accepted. QuantSmith reference verification also fails because
the external checkout revision/tree differs from its pin; no pin/library was
changed. Existing Spec021 policy review still verifies independently.

Exact engineering pickup: finish T19's canonical review record from actual fresh
returns, complete remaining conformance/native compatibility and operator docs,
then record acceptance; OTC-T10 follows. Source semantics, finite budgets and
operative publication layout are unchanged by this checkpoint. No provider
request, operative adoption or automation activation occurred during publication.
The user additionally authorized eligible manual Dagster refreshes after the push,
with runtime-derived windows through December9, preserving source holds and
publication capacity limits. Inspect actual readiness before executing; these
runs have not started. NAAIM stays paused; ICI/Presidential live stay gated.

**Published 2026-12-05: [PR #35](https://github.com/thatquantguy44/market-medallion/pull/35) is open against main.**
The user requested commit, push and PR creation. Branch `manual_jobs_2026_12_04`
was verified on origin at `78732fbc71aac37f2cdc42976267e742c474f3c0`; this
publication closeout follows. The PR covers all unmerged branch work: OTC-T09
exact coverage-aware features, Spec022 independent automatic exports, the master
handoff prompt/manual-run notes, and SSV-T17/T18 capacity plus selected backfill
acceptance. Main/base is verified as `29ee77f579b5beef5d67559e5ea4389c46ef7220`.
No merge is requested. Source implementation remains `5a71889`; local validation
is 2,529 full passes / 207 optional skips, with actual backfill/restore evidence
below. No new acquisition or automation activation occurred during publication.

For exact head `78732fb`, both [push handoff](https://github.com/thatquantguy44/market-medallion/actions/runs/47540347617)
and [PR handoff](https://github.com/thatquantguy44/market-medallion/actions/runs/47540429688)
checks passed. The [PR Python/warehouse check](https://github.com/thatquantguy44/market-medallion/actions/runs/47540429695)
and its push counterpart were in progress at this observation; inspect the final
PR head separately. Next engineering pickup remains OTC-T10 after branch review;
FINRA's additional-publication capacity boundary and all source holds below remain.

**Completed user-directed task: SSV-T17/T18 selected FINRA backfill.**
Branch `manual_jobs_2026_12_04`; initial notes `a352fca081f24971d3d63a431b67f51bce687dff`,
verified capacity/source commit `5a71889bb5f2403d3d88edcabd380565a9370f92`; included in PR #35.
This operational closeout follows; resolve its enclosing documentation commit
from Git. Source and backup/read checks are complete, not inferred from history.
The user selected Nov10–Dec3 across all three admitted TRFs. All17 source sessions
are COMPLETE:51 new partitions/441284 observations. Including unchanged Nov9:
18 dates/54 partitions/466514 observations, zero selected calendar gaps.
All466514 raw observations reconcile to native values; Nov9 fingerprints and172
retained immutable files are unchanged. New first-seen is actual Dec5 UTC capture
time (Dec4 New York); unknown provider publication stays null.

Final Dagster run `480484e5-2741-4010-8cf9-19bd403c96b4` is SUCCESS (14m55s step),
with no active/queued runs remaining. Generation `66c5611f-8148-4e74-b06b-01182266cc17`,
ordinal3, is PUBLISHED/no recovery:466514 Silver,491744 membership,25610 Dec3 Gold,
12365 research,54 coverage and319 each captures/audit. Its996925 total rows use
863109616 Arrow bytes/144685009 file bytes; independent typed readback and rebuilt
warehouse projection have identical state SHA. Previous generations are retained.
Final source-owned health verifies all history:54 COMPLETE/refresh SUCCESS,
21 calendar-closed pairs, no stale/trailing failures or pending publication.
Health remains UNKNOWN solely because API release timing is undocumented.
See [acceptance/readback/capacity boundary](../../specs/spec012/backfill_acceptance.md)
and [machine conformance](../../specs/spec012/evidence/backfill_2026_11_10_12_03/conformance.json).
Private scripts/config/logs/receipts live in
`data/operations/finra-backfill-2026-11-10_12-03/`.

SSV-T17 verified823 focused passes/24 optional skips, full2529 passes/207 optional
skips, Ruff and canonical8/8/12 inventory. Actual source/export findings and the
separate fresh corrected-runbook review verify; no full-loop convergence claim.
FINRA-only backup preserved218 files/205437776 bytes plus28730091-byte dump;
all10 table fingerprints matched an actual isolated restore, then its DB was removed.
Existing ignored manual acquisition YAML now has explicit2m-row/1GiB publication
budgets, with prior bytes backed up and all other settings unchanged. .env/live
activation/export settings are unchanged. No schedule, sensor, daemon or Slack
activation. NAAIM stays paused; ICI/Presidential live stay gated.

**Capacity boundary before more FINRA publications:** the frozen catalog now has
1198353 rows. Another comparable full-history generation would exceed the2m
aggregate health allowance; review catalog/snapshot growth before another publish
or broader backfill. This selected gap is closed; full rolling-year/recurring
operation is not accepted. Next separate engineering slice returns to OTC-T10.

**Completed read-only check 2026-12-04: FINRA short-volume coverage gaps.**
Branch/source head `feat/otc-complete-population-features` / `cce1888`. Verified
against the bound native primary and source-owned immutable snapshot reader:
only 2026-11-09 exists in both current partitions and historical value versions.
All three admitted TRFs are present for that date (12,349 Carteret / 5,849 Chicago /
7,032 NYSE rows = 25,230 total). Both retained source acquisitions are COMPLETE
and select that same date. Historical parse outcomes include 28 PARTIAL and
6 APPLIED attempts on Nov09; the three promoted heads are APPLIED page collections.
No missing facility partition is found within Nov09.
For the conservative Nov09–Dec03 window, FINRA's official holiday calendar yields
18 eligible trading dates / 54 date-facility partitions: 3 observed, 51 missing
across 17 dates Nov10–Dec03. Weekends/Thanksgiving Nov26 are excluded; Nov27's
early close remains eligible. Today Dec04 is also absent but reported separately
because the API release deadline is unknown; no provider outage/late-release claim
is made. This is local coverage missing after the first retained date, not a
certification of available provider history or ticker-level completeness.

Exact read-only SQL, independent Python/SQL calendar reconciliation and full
missing-date/facility lists are retained in ignored
`data/operations/finra-gap-check-2026-12-04/audit.py` and `audit.json`. Existing
staged operational docs are preserved. No acquisition, backfill, provider data
request or automation change occurred. Continuous time-series use needs a
separately requested bounded backfill and deliberate overlapping refreshes;
review growing-history read/publication budgets before that operation. The next
implementation priority remains OTC-T10; source/access holds remain unchanged.

**Completed operation 2026-12-04: six programmatic manual jobs succeeded.**
Branch/source head `feat/otc-complete-population-features` /
`cce1888593d1dc4e52dbe7ce85759aff87fc11cc`. The user requested running the six
listed manual Dagster paths. All six final runs are verified SUCCESS in the
existing persistent `.dagster/` instance, with no active/queued runs remaining.
See [execution report and run IDs](../operations/manual_jobs_2026-12-04.md).
AAII Nov06–Dec04: 4 new versions, 2,052 dates through Dec03, healthy. SEC September
second-half: 66,693 rows/0 new versions, retained PARTIAL coverage; the user's
declared contact resolved the initial HTTP403 on one retry. Nasdaq Oct30:
79 rows/0 new versions, COMPLETE. FINRA Nov09/all three TRFs: 3 complete partitions,
25,230 Gold/12,355 research rows, verified PUBLISHED; release-aware health remains
UNKNOWN because API release timing is unknown. Presidential retained-input
rebuild: valid snapshot/captures/review, study through 2023. FOMC 2026 backfill:
14 selected documents, 4 requests/830,114 bytes, completed and archive healthy.
Its first 600-second run exhausted the elapsed budget during local archive
verification with no provider requests/pointer changes; one retry raised only
its ignored per-run elapsed bound to 1,800 seconds. Both failed attempts remain
retained. Private evidence/configs live in `data/operations/manual-jobs-2026-12-04/`.

This operation appended native captures/audits/publications. Source code,
permanent access settings and automation activation are unchanged; no daemon/UI,
schedule, sensor or alert delivery was started. NAAIM stays paused; Presidential
live and ICI remain gated; OTC has no job. The execution report and this handoff
are local documentation changes, not a new implementation commit. The exact next
implementation remains OTC-T10 after reviewing this branch; use the report's
explicit historical selections when deliberately repeating manual jobs. Earlier
implementation/readiness/migration paragraphs below are dated checkpoints.

**Published Spec022 / EXP-T01–T03 and OTC-T09.**
Branch `feat/otc-complete-population-features`; verified base main is
`29ee77f579b5beef5d67559e5ea4389c46ef7220`. On 2026-12-04 the user authorized
commit and push of both completed slices. Implementation commit
`bb1c0d465b2d05e898b8adb4d06b2ee54627f5ad` is verified on origin at
`refs/heads/feat/otc-complete-population-features`; upstream tracking is set.
This documentation closeout follows that implementation. Resolve its final
publication head from Git/origin; no PR was created and CI is not yet observed. All eight implemented pipelines own
independent disabled-by-default export settings: one to sixteen directories,
Parquet by default, CSV/JSONL alternatives, automatic after native success when
enabled. Source-owned coherent selection and provenance/use gates are preserved.
Copy failures keep the committed native result/audit, report every destination,
and surface nonzero CLI/additional_exports Dagster failures without provider
retries. Read [Spec022 acceptance](../../specs/spec022/acceptance.md) and the
[configuration guide](../development/additional_exports.md). No operational
settings, live sources, databases, schedules or credentials were changed; ICI
stays gated on permission evidence and NAAIM stays paused.

**2026-12-04 follow-up: requested handoff prompt and job readiness.**
The user requested committing `prompts/master_handoff.md`; it is retained as a
reusable implementation prompt and published as `cce1888593d1dc4e52dbe7ce85759aff87fc11cc`. The canonical project handoff remains this
current panel; implementing the prompt's proposed workflow is a future scoped
task. Existing source work, requirements and next priority OTC-T10 are unchanged.
Read-only job verification imports eight explicit jobs/eight stopped schedule
code defaults/twelve sensors. The configured local Dagster UI on port 3030 is
unavailable, so current instance activation/runs cannot be confirmed. PostgreSQL
port 55438 accepts TCP; database authentication/warehouse health was not checked.
Manual job paths exist for AAII, SEC FTD, Reg SHO, FINRA short volume, FOMC and
Presidential offline rebuild, subject to their own config/use gates. NAAIM stays
paused; Presidential live/ICI remain gated; OTC has no job. No job, daemon,
schedule or provider request was started. Publication of this documentation
follow-up is authorized; resolve its enclosing commit from Git.

**Verified 2026-12-03:** 90 export passes; full offline **2,512 passed /
207 optional skips**; Ruff lint/format; canonical Dagster inventory **8 jobs /
8 schedules / 12 sensors**; source/wheel build. Installed-wheel verification
checks the imported runtime location, 71 matching OTC read/error results, six
successful AAII/OTC automatic runs across three formats/two identical copies,
and a SEC PARTIAL/exit-2 run preserving native SUCCEEDED/snapshot. Machine cases
and wheel SHA live in [verification.json](../../specs/spec022/evidence/verification.json).
No dedicated disposable PostgreSQL server is configured: native parity remains
NOT_RUN/skipped; FOMC uses an isolated boundary/audit fixture, not a live PG proof.
All prior findings and fixes are retained. Two fresh final native reviewers
completed with no findings (56/44 full reads); the final bounded record verifies
30 exact inputs. The policy/T09 records independently verify 16/21 current inputs,
using actual completed whole-branch returns and explicit export finding fixes.
This is bounded review, not upstream full-loop convergence.

**Completed local user-directed slice: OTC-T09 / OTC-REQ09 / OTC-AC09.**
Branch `feat/otc-complete-population-features`, from verified main
`29ee77f579b5beef5d67559e5ea4389c46ef7220`; implementation/push is verified at
`bb1c0d465b2d05e898b8adb4d06b2ee54627f5ad`, no PR created.
The read-only Gold API/CLI derives exact rational share/trade features from one
selected v2 fixture membership, preserving security/week/product/tier scope,
weighted attribution coverage, zero-denominator nulls and all value/membership
lineage. Combined ATS fractions require both explicitly selected products to
report that symbol; missing/empty/unreported counterparts withhold totals/ratios.
See [design](../../specs/spec013/t09_design.md),
[acceptance](../../specs/spec013/t09_acceptance.md) and
[review evidence](../../specs/spec013/evidence/t09/). The original T09 review completed with no findings. Its current bounded record
is refreshed from actual whole-branch reviews covering all 21 current inputs;
export test/provenance findings are explicitly fixed and retained under Spec022.
Prior T09 findings and nonconforming historical returns remain in its resolution
log; no upstream full-loop convergence is claimed.

**Verified 2026-12-02:** 90 focused passes / 1 optional skip; 525 OTC passes /
51 optional skips; full offline 2,422 passes / 207 optional skips; Ruff lint/format;
source/wheel build and 71 identical CLI read/error results from a wheel whose
installed import path was checked. No dedicated disposable PostgreSQL server was
configured, so the new native parity case is NOT_RUN/skipped. Existing native
adapter is reused; this slice made no operational warehouse or runtime changes.
ICI stays gated on source-owner/operation-specific permission evidence; NAAIM
stays paused. No real-source requests, automation activation or ICI work occurred.

QuantSmith's checkout still differs from its pin; all 61 pinned Git guidance
objects were verified read-only and relevant modeling/quality/time instructions
read from those objects. No library upgrade/repin is authorized. Agent-skills
(188 entries) and EGM (111 guidance files) pins verify. The initially excluded
`prompts/master_handoff.md` is now tracked at the user's subsequent request.

**Spec021 is merged and reviewed.** [PR #34](https://github.com/thatquantguy44/market-medallion/pull/34)
merged as `6ba9b8815230a9af3fc7218259f598138ff5cf38`; the owner merged it while the agent's
independent review was running. Root plus two fresh read-only reviewers completed
against `9da502583541b0872677086f0ccf404d622c5fe9` with no Critical/Required findings or
merge blockers. Both push and PR freshness/Python checks passed for that head.
All nine retained native artifact hashes/sizes were manually rechecked; enforcing
those copies automatically remains an optional improvement, not a CI guarantee.
See [PR review](../../specs/spec021/evidence/pr34_review.md).
Local `main` was synchronized and its EGM documentation closeout committed at
`29ee77f579b5beef5d67559e5ea4389c46ef7220`, the verified base of the current OTC
branch above. No EGM implementation remains; ICI-T01 stays gated and NAAIM paused.


**Completed native follow-up: EGM-T03.** On the same
`feat/elephant-goldfish-agent-guidance` branch, full EGM 0.1.1 is installed and
enabled in Codex CLI 0.160.0 from the same upstream pin. The official marketplace
HEAD and all 111 installed guidance hashes match. Both upstream native tests
passed in 264.71 seconds with `gpt-6.1-terra`: actual parent-turn isolation and
brainstorm/draft/review with 17/17 completed native reviewers, all required
artifacts, final/draft byte identity and no implementation code. Interactive
approvals are simulated fixture inputs; instruction-file exclusion and semantic
quality are unverified. Temporary test registrations were removed.
See [native setup](../development/egm_native_setup.md) and
[sanitized evidence](../../specs/spec021/evidence/native_installation.json).

Claude Code 2.1.296 also has the complete project-scoped plugin, matching 111
hashes, eight visible skills and a valid manifest. Its inspector reports zero
agents despite ten installed adapter files. Claude is signed out; the user
selected Codex, so Claude live registration/workflow/isolation are NOT_RUN.
Portable project settings and a repo-owned SHA-pinned catalog are added; no
personal paths, credentials or new permission/global-hook settings are committed.
The original native setup policy review completed with no findings. The current
16-input policy record is refreshed from actual whole-branch reviews because
MANIFEST.in adds Spec022 evidence packaging. Their export-only findings are
explicitly resolved with the retained tests and fresh corrective review; the
policy itself and the 111-file guidance snapshot remain unchanged.
Updated source/wheel packaging passed with the portable native catalog/settings
included in source and absent from the runtime wheel; extracted source validates
the 111-file pin and the current review record. Focused checks remain 45 passed.

**Completed user-directed task: Spec021 / EGM-T01–T02 — uniform Elephant-Goldfish
agent guidance.** Active branch: `feat/elephant-goldfish-agent-guidance`, based
on verified main `6cbf5595e4c3a0e3cb78f38ef1c72a81c9285405`. The user authorized commit/push publication on 2026-12-01. Implementation
commit `ea5d9a38dffac860c17ceee06f4c3b19d5dfaac0` and publication head
`9da502583541b0872677086f0ccf404d622c5fe9` were merged through PR34 as
`6ba9b8815230a9af3fc7218259f598138ff5cf38`.
That implementation branch is complete; the current checkout is the OTC branch
above. Resolve current heads from Git rather than inventing self-referential SHAs. The portable pin has
111 unchanged upstream guidance files at `8b1553f5c6dc84c60b7e065f0040199d72c54c54`.
The [protocol](../development/elephant_goldfish.md), offline verifier, CI wiring
and native JSON review record are implemented. Two fresh native reviewers
completed the final bounded pass with no findings; this is not upstream full-loop
convergence or a host-isolation probe. See [acceptance](../../specs/spec021/acceptance.md)
and [review evidence](../../specs/spec021/evidence/review.json).

**Verified locally:** 45 focused EGM/reference passes; full offline 2,332 passed /
206 optional skips; Ruff lint/format; existing 188-entry agent-skills pin and Node
skill/link validators; unchanged canonical Dagster inventory (8 jobs / 8 schedules /
12 sensors). Source/wheel build passed; the extracted source bundle independently
verifies all 111 files and both native returns. The wheel carries no agent-library
runtime files. Staged handoff verification passed with FRESH metadata; re-run
it after any further staged changes.

**Exact pickup:** Both requested slices are implemented and pushed. Review
`origin/feat/otc-complete-population-features` and its current-head CI before any
separately requested PR/merge; no PR was created. Implementation SHA is recorded
above; the handoff closeout and requested prompt publication follow it. The
manual run report above records the six completed operational jobs. The canonical
next task remains Spec013 OTC-T10. Re-run staged handoff refresh/check
after any change; use `--task-file specs/spec013/todo.md` because Spec022 is
complete at closeout. Begin T10 only as a separately bounded implementation
after reviewing this branch's acceptance. Spec021/PR34 remains complete; do not restart EGM or infer provider/runtime
activation. ICI-T01 remains an unresolved rights gate.

Re-run `python3 scripts/verify_elephant_goldfish.py --review
specs/spec021/evidence/review.json` after changing reviewed policy inputs;
changes require fresh review. Follow staged handoff refresh/check before commits.

**Next implementation: OTC-T11 — replay archived OTC source history.**
OTC-T10 is accepted with final verification/review at the top of this panel.
Begin T11 as a separate bounded design from the latest pushed branch. SSV-T19/T20 remain
accepted; FINRA source refresh, operative daily adoption and further capacity work
remain separate.

ICI-T01's documentary review and pure guard are merged in
[PR #32](https://github.com/thatquantguy44/market-medallion/pull/32) as
`e5d207aceccd3b56ad4fb83334233f7d3df58cb0`. Named source owner, agreement reference
and operation-specific permission evidence remain unresolved; ICI T02 and all
real-data operations remain gated. User-attested access does not supply that evidence.
PostgreSQL primary consolidation is complete.
The user authorized every existing pipeline to use `additional_market_data` as its
primary warehouse. All Spec019 PG-T01–PG-T11 tasks are accepted locally. Read
[acceptance](../../specs/spec019/acceptance.md) and the
[warehouse register](../deployment/postgres_warehouses.md) for evidence and exact
schema/writer/root/config mappings. Spec019's work branch was
`feat/postgres-pipeline-consolidation`;
[PR #30](https://github.com/thatquantguy44/market-medallion/pull/30) merged as
`acaa75021cc405d86af8d1909c98329f63a3fa36` on 2026-11-18. The handoff/CI
reconciliation is committed on `docs/handoff-ci-refresh` at `8ff5c66c47c7d578dec069255daabf6ca9e8707a`;
the earlier OTC work branch started from that commit. [PR #33](https://github.com/thatquantguy44/market-medallion/pull/33)
merged into `main` as `6cbf5595e4c3a0e3cb78f38ef1c72a81c9285405` for the combined handoff and OTC clock work.

### Current work and highest priorities

| Order | Work | Status and exact pickup | Owner |
| --- | --- | --- | --- |
| — | Spec021 Elephant-Goldfish guidance | Complete locally on `feat/elephant-goldfish-agent-guidance`: pinned bundle, protocol, 40 new failure cases, bounded review plus full Codex native installation/isolation/workflow tests; Claude installed/live unverified; PR34 merged as `6ba9b88`; independent review found no merge blockers. | [Acceptance](../../specs/spec021/acceptance.md) |
| — | Spec019 PostgreSQL primary consolidation | Complete: all eight primaries, retained migrations, exact restored backup and operating selectors verified. | [Acceptance](../../specs/spec019/acceptance.md) |
| Gate | Spec020 ICI-T01 source/use admission | [Source review](../../specs/spec020/source_review.md) and pure guard merged in PR #32; 18 focused tests, Ruff lint/format and source/wheel build passed at that checkpoint. User-attested access to both series; source owner/agreement and allowed operations pending. No ICI request, file, parser or live-use profile. Continue at [T01](../../specs/spec020/todo.md#ici-t01--decide-source-rights-and-enforce-admission). | Source owner decision pending |
| — | Spec013 OTC-T08 reporting and availability clocks | Complete for six invented profiles on `feat/otc-reporting-availability-clocks`: date precision and actual capture first-seen preserved; holiday, null publication, date-only revision and malformed clock checks pass. PR #33 CI passed 2,381 tests with 117 optional skips, Ruff and package build. Real-source conformance remains open. | [Task](../../specs/spec013/todo.md#otc-t08--separate-reporting-and-availability-clocks) |
| — | Spec013 OTC-T09 venue features | Complete locally on `feat/otc-complete-population-features`: exact current/as-of rational Gold, coverage withholding, zero-denominator nulls; 525 OTC checkpoint / 2,512 current full passes; pushed as `bb1c0d4`, no PR created. | [Task](../../specs/spec013/todo.md#otc-t09--calculate-complete-population-venue-features) |
| — | Spec022 additional exports | Complete locally: all eight independent automatic exports, clean final bounded review, 90 export / 2,512 full passes; pushed as `bb1c0d4`, no activation/PR. | [Acceptance](../../specs/spec022/acceptance.md) |
| — | Spec012 SSV-T17 history capacity | Complete at5a71889: finite storage/publication/health bounds, native/export budget forwarding,2529 full offline passes, resolved actual reviews and restore-verified FINRA backup. | [Acceptance](../../specs/spec012/backfill_acceptance.md) |
| — | Spec012 SSV-T18 selected historical backfill | Complete: Nov09–Dec03 coverage18 dates/54 partitions/466514 observations; raw/native/typed parity, unchanged baseline, final SUCCESS/PUBLISHED. T20 resolves the aggregate history boundary; per-generation limits remain. | [Acceptance](../../specs/spec012/backfill_acceptance.md) |
| — | Spec012 SSV-T19 immutable daily partitions | Accepted: ten mixed source/wheel generations, native migration/frozen recovery, wheel publication, replay/exports, clean72-input final reviews and operator guidance. Runtime source3c1850b; operative layout unchanged. | [Task](../../specs/spec012/todo.md#ssv-t19--reuse-immutable-daily-publication-partitions) |
| — | Spec012 SSV-T20 history allowance/retention | Accepted at3c1850b:10m active-history allowance; oldest legacy snapshot archived/verified,9 active files and88082 duplicate frozen rows removed; raw/source/current/previous preserved. | [Acceptance](../../specs/spec012/t20_acceptance.md) |
| — | Spec013 OTC-T10 typed snapshots | Accepted:642 OTC/native and2820 full passes, isolated-wheel parity, C07 frozen recovery, all budgets before writes and clean47-input fresh reviews. | [Acceptance](../../specs/spec013/t10_acceptance.md) |
| 0 | Spec013 OTC-T11 archived replay | Next: network-free empty-target rebuild preserving source order, versions/removals and capture first-seen. | [Task](../../specs/spec013/todo.md#otc-t11--replay-archived-source-history) |
| 1 | Spec014 SEC N-PORT | Planned; follows Spec013 delivery acceptance. | [Spec014](../../specs/spec014/README.md) |
| 2 | Spec015 NY Fed primary dealers | Planned; follows Spec014. | [Spec015](../../specs/spec015/README.md) |

### Last completed work and commits

| Checkpoint | Verified local commit |
| --- | --- |
| OTC-T10 typed snapshots | Implementation/acceptance `d7b8c358099b0f96dc459eb1d5af618a46d6d75d`, verified on origin `feat/finra-immutable-daily-partitions`; this documentation closeout records that SHA. [Acceptance](../../specs/spec013/t10_acceptance.md). |
| SSV-T19 final acceptance | Closeout `84117032bf86554075d021f46e6e558ad82f4cdc`, verified on origin before T10; runtime source `3c1850bf839e07ff5c514d856c3365e35c2f3393`; this enclosing closeout commit owns conformance/docs/review acceptance, resolved from Git. [Acceptance](../../specs/spec012/t19_acceptance.md). |
| SSV-T20 capacity/verified oldest-snapshot cleanup | `3c1850bf839e07ff5c514d856c3365e35c2f3393`, verified on origin before T19 closeout. |
| Dynamic manual refresh operation / prior T19 implementation checkpoint | `d3b50924eb0016bb216733cee94cacd9f1ff8019` / `e8cafcc0570f16aee9d38153b0a8bb74c293d806`; dated execution and blockers remain preserved above. |
| OTC-T09 exact Gold and Spec022 per-pipeline exports | `bb1c0d465b2d05e898b8adb4d06b2ee54627f5ad`, verified on origin `feat/otc-complete-population-features`; this handoff closeout follows. [T09 acceptance](../../specs/spec013/t09_acceptance.md), [exports acceptance](../../specs/spec022/acceptance.md). |
| Spec021 pinned guidance, bounded review and native Codex installation/tests | Implementation `ea5d9a38dffac860c17ceee06f4c3b19d5dfaac0`; PR34 merge `6ba9b8815230a9af3fc7218259f598138ff5cf38`; documentation closeout follows on main. |
| OTC T07 implementation / closeout | `7935bd15d8e83dd06dce4b2e13b08a7c38130708` / `73780722c7aaa133408776bbf5a904913ed5929e` |
| OTC T08 clock implementation / formatted checks | `2a2c16675b07dc67f08eacbff5ee5b856ed0f941` / `ecdde609e3999a3fdc645ccb87ca2288d694fe20` |
| PG foundation, roles, SEC/threshold native migrations | `0900c7de6d19dd5eb290e38630374c4e13587195` |
| FINRA native adapter / real cutover | `f953d293024952a31cfa9c7c72722a751b8a4746` / `c8f7152359bd61e442c1b8842b353302ec651d53` |
| OTC empty native primary | `b1702dcdaad9050407970f0076677df8925065d1` |
| Presidential native primary and retained migration | `11700e7c53cd82659eb7f2da4ff42b8412a08cbe` |
| NAAIM native primary and retained migration | `55ac940bf5c5d68e3c18d232fcca127e9a9d3933` |
| Final operating acceptance | Resolve with `git log -1 -- specs/spec019/acceptance.md`; never invent a self-referential SHA. |

GitHub `main` was verified on 2026-12-01 at
`6ba9b8815230a9af3fc7218259f598138ff5cf38`, the PR #34 merge commit.
PR #30 includes the preceding OTC T01–T07 work and Spec019 consolidation;
PRs #30–#34 are merged; local main was fast-forwarded to GitHub merge
`6ba9b8815230a9af3fc7218259f598138ff5cf38` before this documentation closeout.
This tooling review used the local checkout for offline checks; no new pipeline
runtime or deployment check was performed.

### Historical PostgreSQL migration acceptance

All eight configured primaries share `127.0.0.1:55438/additional_market_data` and
separate owned schemas/effective writer roles. Shared login `market_data` is an
administrator, not a restricted reader; passwords remain only in this project's
private environment. Each writer is NOLOGIN/non-superuser with no cross-pipeline
schema access. Existing AAII reader grants remain unchanged.

AAII/FOMC retain their original 34 table counts. SEC FTD has 117,025 facts and
four audit/coverage records; thresholds have 408 memberships and ten audits/
coverage records. FINRA short volume has 25,230 versions/memberships, 17 captures/
attempts, three TRF partitions and the same frozen publication. Presidential has
3,903 facts/memberships, three captures and two publication-journal records with
the unchanged frozen bundle. NAAIM has 131 delayed versions, one retained raw
capture/snapshot/event and identical current/latest values. OTC is initialized
empty: zero captures/versions/memberships and no invented operative data. Source
hashes/mtimes are unchanged: SEC30, thresholds39, FINRA115, presidential65, NAAIM8.
All first-seen clocks, sequence, exact values, revision/reversion and publication
semantics are retained. See per-source Spec019 evidence for hashes and counts.

Bound roots use native PostgreSQL for reads/writes/history and fail closed when
PG is absent; retained SQLite/JSON files are recovery evidence. NAAIM health/export/
retention also use PG; its local latest file is derivative. Private `.env` selectors
now name the accepted PG configs/roots. Activation flags remain unchanged and no
worker was restarted. No provider request, job launch, Slack message, operative
retention deletion or schedule activation occurred. FINRA health remains DEGRADED;
NAAIM remains capture_stale and explicitly paused. Migration is not a source refresh.

### Current verification and backup

**Current December9 T19 closeout:**58 daily/native baseline and2754 full passes/
92 optional skips;50 final Dagster-doc checks; Ruff, canonical8/8/12 inventory,
final source packaging and byte-identical tested/final wheel payloads pass.
Two completed fresh reviewers cover all72 current inputs; T19, Spec022, backfill,
documentation, T20 and independent Spec021 policy records verify. Synthetic
native test container/volumes were removed. Current T19 acceptance is fixture-only;
operative FINRA backup/archival/source-health evidence is the dated T20 record
above. The following dated verification/backup checkpoints are preserved history.


**EGM publication:** implementation `ea5d9a38dffac860c17ceee06f4c3b19d5dfaac0` was verified on
origin. [Push handoff check](https://github.com/thatquantguy44/market-medallion/actions/runs/46789424251)
passed. The [Python/warehouse run](https://github.com/thatquantguy44/market-medallion/actions/runs/46789424174)
was in progress at this review; inspect current-head checks separately from that
implementation checkpoint. No CI success beyond observed results is inferred.


**Publication:** [PR #30](https://github.com/thatquantguy44/market-medallion/pull/30)
and [PR #32](https://github.com/thatquantguy44/market-medallion/pull/32) merged
on 2026-11-18. The main push Python/warehouse and handoff checks passed at
`e5d207a`. Scheduled handoff checks passed on November 19–20, then four
[scheduled runs](https://github.com/thatquantguy44/market-medallion/actions/runs/45503502068)
failed November 21–24. The latest failed job lasted about two seconds and its
API record has zero steps and no runner name; logs were unavailable through the
connected GitHub tool. The cause is unverified, and there is no evidence that
`verify_handoff.py` ran in those jobs. The handoff/CI branch push and the OTC
branch push also produced zero-step failures in both workflows; the latest
[OTC handoff run](https://github.com/thatquantguy44/market-medallion/actions/runs/45564148295)
and [Python run](https://github.com/thatquantguy44/market-medallion/actions/runs/45564148264)
have no recorded steps. On 2026-12-01, PR #33's
[handoff check](https://github.com/thatquantguy44/market-medallion/actions/runs/46553334027)
passed. Its [Python check](https://github.com/thatquantguy44/market-medallion/actions/runs/46553333982)
ran setup, dependencies, handoff verification, Dagster documentation and Ruff
lint, then stopped at Ruff format for `tests/test_otc_clocks.py`; pytest was
skipped. After the pinned Ruff 0.14.2 format fix, PR #33's
[Python check](https://github.com/thatquantguy44/market-medallion/actions/runs/46553994401)
and [handoff check](https://github.com/thatquantguy44/market-medallion/actions/runs/46553994282)
passed. The Python job recorded **2,381 passed / 117 optional skips**, Ruff
lint/format and sdist/wheel build; the push jobs passed too. Scheduled-job
startup cause remains unverified. This is CI evidence, not a claim about
pipeline runtime health.

Prior Spec019 offline regression: **2,263 passes / 206 optional skips**. All **201 actual
PostgreSQL integration cases** pass in disposable storage (119 consolidation/SEC/
threshold and 82 AAII/FOMC), plus twelve shared settings/binding cases. Six native
CLI cases pass while importing exclusively from the built wheel. All **209 runtime
Python modules** match source/sdist/wheel bytes; private configs are excluded.
Ruff lint/format, focused Dagster checks and canonical inventory (eight jobs/eight
schedules/twelve sensors) pass. Temporary validation databases were removed.

Both ignored backup folders are retained under `data/backups/`: pre-change
`postgres-consolidation-2026-11-17` and final `postgres-consolidation-2026-11-18-final`.
The final 225,443,684-byte custom dump was actually restored: all **78 tables** match
row hashes/counts/owners. Roles omit password hashes. Final backup also verifies
all writer boundaries and unchanged original AAII/FOMC counts. See
[restore evidence](../../specs/spec019/evidence/pg_t11_backup.json).

**Runtime check 2026-11-18:** local Dagster UI unavailable for read-only verification.
Current stored activation state is unverified; no restart was performed. The last
successful observation (2026-11-15 06:23 EST: eight stopped acquisition/import
schedules; only two FOMC Slack sensors running) is historical. Consult
[DAGSTER.md](../../DAGSTER.md#current-local-state) before runtime work.

### Exact next slice: OTC-T11

Read Spec013 README/data_contract/plan/todo,
T07 revision/migration and T10 acceptance/review, then Bronze reservations/receipts,
source history/warehouse/native adapters and Gold/publication interfaces.
Bound the separate design to network-free replay of immutable capture order into
an empty target. Preserve source identity, versions/reversions/removals, complete
membership and actual capture first-seen/sequence cutoffs; compare source tables,
Gold and typed snapshots across original/rebuilt roots. Reject populated targets
and source access. Complete pinned workflow and fresh EGM design review before
implementation. Keep OTC real acquisition/conformance, retention, research export
and jobs deferred; no operative empty primary or automatic migration/population.
Preserve NAAIM/ICI/Presidential holds; FINRA live capacity/adoption and SEC URL
compatibility remain separate. Dated checkpoints do not certify current health.

### Operating holds and freshness

- **NAAIM remains paused by the user.** Do not capture or restart its schedule.
- All source access/recurring activation gates remain separate. FINRA G1/G2 cover
  the original Nov09 delivery plus the separately verified Nov09–Dec03 selected
  extension above; full rolling history/G3/G4 remain open. ADF/TXT/
  ORF/consolidated are excluded; API timing is unknown; default calendar ends 2026.
- FINRA raw/source revisions and audit remain PRESERVE_ALL. T20 permits reviewed,
  archive-verified manual retirement of older eligible legacy snapshots; the first
  cleanup is accepted above. Current/previous and all daily objects stay held; no
  automatic archive expiry or daily-object garbage collection. Runtime freshness
  stays separate from retention acceptance and documentation maintenance.

### Keep this panel current

After changing this panel, stage intended files, run `python3 scripts/verify_handoff.py
--refresh --task-file specs/spec013/todo.md --summary "Describe the actual review"`,
stage the panel/state JSON, then run `python3 scripts/verify_handoff.py --staged`.
Preserve dated history below. Check HEAD and clean status before handing off.

## Historical checkpoints and retained context

The following text is preserved from prior handoffs. For present priorities,
branches, merged commits and next actions, use [Agent start here](#agent-start-here).

The current repository name is `market-medallion` (MarketMedallion), at
`https://github.com/thatquantguy44/market-medallion`. The local checkout is
`pipelines/market-medallion`; the previous checkout path is a compatibility
symlink for archived absolute paths and existing workspace references. Package
distribution metadata and the request identifier use the new name. The import
path remains `market_data_pipeline`, and both CLI names are supported.
Existing PostgreSQL, roles, Docker projects/volumes and data are preserved.

User-requested outbound HTTP configuration is implemented in
[`shared/http.py`](../../src/market_data_pipeline/shared/http.py), with
[configuration and behavior](../development/outbound_http.md). Live AAII/NAAIM,
SEC FTD and threshold entrypoints select direct/proxy once per run, including
explicit automatic fallback preference, NO_PROXY, timeouts and verified custom
CA support. CLI and Dagster forward pipeline-owned settings. SEC/threshold
validation, health, planning, local ingestion and export make no request. All
new live schedules default stopped.

## 2026-11-14 current pickup — FINRA T13 health/retention implemented; T14 next

T13 is implemented on **`feat/finra-health-retention`**, created from latest main
`12edd0f` after T11–T12 merged in PR25; [PR26](https://github.com/thatquantguy44/market-medallion/pull/26) tracks this branch. Read [T13 acceptance](../../specs/spec012/t13_acceptance.md),
[operations contract](../../specs/spec012/operations_contract.md),
[evidence](../../specs/spec012/evidence/t13_operations_conformance.json) and
[Spec012 pickup](../../specs/spec012/README.md#next-agent-handoff). T01–T13 are
implemented; T14–T16, broader facility/history coverage and G1/G2 remain open.

`health` combines retained Bronze/outcomes, terminal warehouse attempts/membership,
source acquisition runs and verified frozen publications. A later failed/no-response
refresh stays visible above valid old Gold. Replay reports LOCAL_ONLY, without
inventing original network success. Valid empty, missing, stale capture, unresolved
work, pending/overdue/unknown release and publication lag/recovery stay separate.
The verified2026 FINRA calendar does not extrapolate. API timing stays unknown;
the daily-file18:00 target is not an API SLA. Optional strict per-pipeline operations
YAML allows an evidence-bound API deadline/local age threshold. A pre-release empty
does not satisfy the later deadline. ADF/TXT/consolidated/ORF remain excluded.

`retention-dry-run` holds every file/version under PRESERVE_ALL, explaining origin,
membership, attempt, journal, frozen publication and **both-pass** collection-page
references. No apply/delete flag, finite approved deletion/backup policy or365-day
inheritance exists. Reads require existing regular nonblocking lock files and
bounded transactions; no store creation, HTTP probe, parse-outcome write or repair.

**Verified:**47 new /673 FINRA tests; full offline1661 passed /92 optional skips,
Ruff/format and wheel/source readback (35 FINRA modules) pass. Four actual offline portable-script commands on the
isolated real T12 Chicago2026-11-09 source/replay stores reconcile5 captures,
5849 versions and four collection input pages in each; all53 source/40 replay files
stay unchanged. Source SUCCESS and replay LOCAL_ONLY remain distinct; both report
UNKNOWN_API_TIMING and valid PUBLISHED snapshots. No new provider request, other
operational store, service, schedule, Slack message or sibling config changed.
Pinned agent-skills188 entries and QuantSmith61 Git guidance objects verify;
known external checkout drift is unchanged. NAAIM stays paused.

**Next: SSV-T14 / SSV-REQ12 / SSV-AC14.** Build a rights-admitted versioned research
interchange from the verified publication boundary, retaining exact quantity text,
scope/units, raw symbols, coverage, source, clocks and rights labels. Include an
invented consumer fixture/readback test and reject disallowed use before writes.
Keep private runtime paths/credentials/operational details out of the artifact.
Do not build a QuantMeridian consumer or T15 job in this slice. Track current-head
PR checks/reviews separately from earlier acceptance. No merge is implied.

## 2026-11-13 current pickup — FINRA T12 acquisition added; T13 next

The user added **SSV-T12** to **`feat/finra-parquet-publication`** /
[PR #25](https://github.com/thatquantguy44/market-medallion/pull/25), following T11.
T01–T12 are implemented. Read [T12 acceptance](../../specs/spec012/t12_acceptance.md),
[acquisition contract](../../specs/spec012/acquisition_contract.md),
[evidence](../../specs/spec012/evidence/t12_acquisition_conformance.json) and
[Spec012 pickup](../../specs/spec012/README.md#next-agent-handoff). T10 merged in
PR #24; main `ac4d520` is integrated. Track this PR's current T12 head, not old T11 CI.

`acquisition-plan` previews an admitted explicit date/facility range and backward
correction overlap without credentials/network/store creation. `acquire` uses
separate strict YAML and both config/CLI live opt-ins. Defaults stay disabled.
All expanded dates, partitions, pages, requests/retries, bytes, sleeps and duration
are bounded. Re-fetch complete dates under overlap; never permanently skip revisions.
Source-owned network settings use the shared client once per run, fixed trusted
endpoints, verified TLS and no redirects. FIP HEAD establishes routing where
metadata HEAD404/documentation HEAD403 failed; POST authenticates and metadata GET
checks schema. Tokens/cookie material never enter evidence. Existing Public access
and the prior user-attested noncommercial scope are unchanged.

Complete single responses retain their accepted path. Multi-page partitions use
raw-symbol sort, contiguous actual offsets, stable totals and unique rows, then
require exact agreement with a second complete pass. Retain every original page;
verification/subsequent pages are explicitly evidence-only. A separately tagged
derived manifest binds both page-ID lists and receives a new capture clock/sequence.
It is not a fabricated provider response. Changed/shrunk/missing/unsafe/budget-
exhausted evidence cannot remove or replace prior membership. Two-pass equality
is observed consistency, not a provider snapshot token. Source publication stays
unknown; local first-seen is actual capture/collection time, never trade date.

Acquisition journals record plan/events/atomic results, transport failures and
NOT_ATTEMPTED states. A later failed network refresh can leave old Gold valid;
local coverage alone is not source freshness. T11 replay preserves all page/
collection formats and original versions/membership/audit, with destination input
limits covering the original collection profile (default 15000 rows/18MB).
T10 Parquet publication remains explicit. Do not delete bindings or manually
promote an unverified capture/stage to bypass refusal.

**Verification:** 75 new / **626 FINRA tests**, full offline **1,614 passed /
92 optional skips**; Ruff and package/source readback pass. Real conformance is
**Chicago TRF 2026-11-09 only: 5,849 rows**, two agreeing two-page passes,6 post-probe
HTTP attempts / 8 charged units. Four raw pages plus one derived collection replay
exactly. Nine actual local script commands match Gold/audit and all typed tables;
40 original source files remain unchanged. Raw licensed rows remain ignored;
tracked evidence contains aggregate counts/hashes/IDs. Pinned agent-skills 188
entries and QuantSmith 61 Git guidance objects verify; existing external checkout
drift is unchanged, with no refresh.

**Next: SSV-T13 release-aware health and lineage-safe retention dry run.** Combine
acquisition journals, terminal outcomes, committed partitions and publication
state; distinguish failed refresh, incomplete/no-response, valid empty, pending/
unknown release and stale capture. Verify official FINRA calendar/release evidence;
empty responses do not establish holidays. Keep retention dry-run-only and account
for page/collection/version/publication references. T14 interchange and T15 stopped
jobs remain later. One real date/facility does not advance all-history/facility
acceptance or G1/G2. No other operational store, Slack destination, service or
schedule changed. NAAIM stays paused. No merge is implied.

## 2026-11-13 current pickup — FINRA T11 replay in PR #25; T12 next

The user added **SSV-T11** to the existing **`feat/finra-parquet-publication`**.
T10 PR #24 merged while T11 was in progress; this same branch now delivers
[PR #25](https://github.com/thatquantguy44/market-medallion/pull/25). Its original
base is T09 main `55dcd5d`; merged T10 main `ac4d520` was integrated without
changing the validated implementation tree. T01–T11 are accepted for the selected three-TRF
invented local profile. Read [T11 acceptance](../../specs/spec012/t11_acceptance.md),
[replay contract](../../specs/spec012/replay_contract.md),
[evidence](../../specs/spec012/evidence/t11_replay_conformance.json) and
[Spec012 pickup](../../specs/spec012/README.md#next-agent-handoff).

`replay --source-root ... --config <destination-yaml>` uses original Bronze plus a
verified terminal source ledger, rebuilding only an empty disjoint destination.
It reparses original profiles and recomputes versions, exact terminal outcomes,
membership, removals and partition pointers. Original source clocks, capture/run/
version IDs, sequence slots and validated attempt evidence survive. Failed-only,
STARTED, unprocessed or corrupt source captures refuse before target creation;
historical failed retries stay evidence and partial/rejected rows stay unpromoted.

A private sibling rebuild must match every logical table/Gold before final-path
identity sealing and atomic installation. This initializes a fresh replay store;
it is not a relocation tool for existing bound databases. The new warehouse UUID
and replay completion time differ from original knowledge. Installed `replay.json`
records inventory/state hashes/counts. Publication stays explicit: T10 catalog/
files/event IDs are not copied. A new publication reconciles to source table values.

**Verification:** 41 new / **551 FINRA tests**; full offline **1,539 passed,
92 optional skips**. 24 actual portable-script commands across eight invented
captures verify audit/Gold/research, original cutoffs and new Parquet-table parity;
38 original source files remain unchanged. Failure cleanup, concurrent target
population, installed-response failure, ordering/provenance/corruption/budget
refusal, original allocator-only slots, extra profiles, fractional and 4096-digit
quantities pass. Ruff and package source readback pass. Pinned agent-skills 188
entries and QuantSmith 61 Git guidance objects verify; external checkout drift is
unchanged, with no library refresh.

**Next: SSV-T12 bounded admitted acquisition.** Read official access/schema
references before coding; define finite dates/pages/requests/rows/bytes and
correction overlap. Cross-page assembly is absent and needs an explicit complete
partition design. Use `shared/http.py` after source access gates, preserve raw
retries/outcomes, test injected transport first and keep live conformance separate.
T13 health/retention, T14 interchange and T15 stopped jobs remain open. G1/G2 and
real complete-source coverage stay open. No provider-data request, credential
loading, operational-store change, Slack message or service/schedule activation
occurred. Keep NAAIM paused.

Track PR #25's T11 head checks/review threads; earlier T10 CI alone does not
verify this extension. No merge is implied. Earlier handoffs below are historical.

## 2026-11-13 current pickup — FINRA T10 typed publication; T11 next

The user requested a new branch off latest main for **SSV-T10**.
**`feat/finra-parquet-publication`** / [PR #24](https://github.com/thatquantguy44/market-medallion/pull/24)
starts at main **`55dcd5d`**, merged T09 PR #23.
T01–T10 are accepted for the selected three-TRF invented local profile. Read
[T10 acceptance](../../specs/spec012/t10_acceptance.md),
[publication contract](../../specs/spec012/parquet_contract.md),
[evidence](../../specs/spec012/evidence/t10_parquet_conformance.json) and
[Spec012 pickup](../../specs/spec012/README.md#next-agent-handoff).

Explicit `publish` freezes one bounded SQLite source transaction into seven typed
Parquets and a separate immutable-fact publication catalog. A COMMITTED/PUBLISHED
journal and sole `parquet/current.json` pointer keep published database rows/files
coherent across failures. Recovery finishes exact frozen bytes before new
publication, including after newer ingestion. A verified COMMITTED pointer has
null `published_at` and `recovery_required`; only the final journal mark reports
PUBLISHED. Existing operational schema and ingestion remain compatible.

Date32/UTC/int64/boolean/string schemas include versioned exact-decimal structs,
shares/unit-1/method metadata and fingerprints. Values beyond decimal256 retain
all coefficient digits, scale and sign. Readback compares schemas, counts, hashes,
all typed fields and catalog facts. Missing/corrupt bindings or artifacts refuse
repair/reinitialization; do not glob files or manually repoint a snapshot.

**Verification:** 79 new / **510 FINRA tests**, full offline **1,498 passed /
92 optional skips**; Ruff lint/format and package source readback pass. Seven
publication failure boundaries, uncertain commit, newer ingestion, corrupt files/
pointers/catalog, empty/removal/partial evidence, cutoffs, exact extreme quantities
and concurrent publishers are covered. Eight actual portable-script commands
leave all ten original source files unchanged. agent-skills verifies188 entries;
QuantSmith checkout drift is recorded, with61 pinned Git objects independently
verified; no library refresh or external checkout change.

**Next: SSV-T11 offline replay into an explicitly empty destination**, preserving
capture ordering, original first-seen clocks/sequences, versions/removals and
complete membership. Compare logical history/Gold; generation UUIDs are events,
not logical replay keys. T12 acquisition, health, research exchange and jobs stay
open. G1/G2 and real complete-partition/history coverage remain open. No provider
data request, credential loading, operational-store change, Slack message or
service/schedule activation occurred. Keep NAAIM paused.

Track the T10 branch's current PR head checks and review threads; no merge is
implied. Earlier handoffs below are historical and unchanged.

## 2026-11-13 current pickup — FINRA T09 accepted in PR #23; T10 next

The user added working T09 to the existing **`feat/finra-local-revisions`** /
[PR #23](https://github.com/thatquantguy44/market-medallion/pull/23). **T01–T09 are complete**
for the three-TRF API profile. Read [T09 acceptance](../../specs/spec012/t09_acceptance.md),
[research contract](../../specs/spec012/research_gold_contract.md),
[evidence](../../specs/spec012/evidence/t09_research_gold_conformance.json) and
[the next-agent handoff](../../specs/spec012/README.md#next-agent-handoff).

`research-gold` sums exact matching quantities across explicit disjoint scopes,
then applies the fixed ratio method. Missing partitions/rows withhold population
metrics. The prior date is the nearest earlier population-complete date at the
same local cutoff; absence there is not skipped. Calendar-day gaps include
weekends without inferring trading sessions. Component lineage, original capture
time/sequence and CURRENT_VINTAGE / LOCAL_CAPTURE labels remain explicit.
All requested dates/facilities share one read-only SQLite transaction. The old
`gold` interface and ingestion/schema remain compatible.

**Verification:** 52 new checks / **431 FINRA tests**; full offline **1,419 passed,
92 optional skips**. Lint/format and package source readback pass. Eight invented
CLI captures reconcile weighted metrics against rational oracles, prior changes,
empty/partial evidence and original cutoffs. Raw/SQLite inventories remain exact
across research reads; a concurrent writer cannot mix snapshot generations.
Agent-skills integrity passes; existing QuantSmith checkout drift remains recorded,
with all 61 pinned guidance objects independently verified. No library refresh.

**Next: SSV-T10**, lossless typed Parquet and the C07 publication/recovery journal.
Preserve quantities beyond standard fixed-width decimals, schema fingerprints,
committed-generation selection and all failure boundaries. T11 replay and later
acquisition/health/export/jobs remain open. Checkpoints B/C are accepted for
invented local input; G1/G2 and real complete-partition/history coverage remain
open. No provider-data requests, credential loading, operational-store change,
Slack message or service/schedule activation occurred. Keep NAAIM paused.

The T09 extension is committed and pushed to PR #23; track its new head checks/review threads;
the prior T06–T08 CI result alone does not verify this extension. No merge is implied.
Earlier accepted checkpoints below are historical and unchanged.

## 2026-11-13 accepted checkpoint — FINRA T06–T08; T09 next

Branch **`feat/finra-local-revisions`** starts from merged T05 PR #20 / main
`9f211ce`, delivered in [PR #23](https://github.com/thatquantguy44/market-medallion/pull/23). Current main `6790882`
was integrated before final verification. The user selected the next few working tasks; **SSV-T01–T08 are complete**
for the selected three-TRF API profile. Read [acceptance](../../specs/spec012/t06_t08_acceptance.md),
[storage contract](../../specs/spec012/local_storage_contract.md),
[evidence](../../specs/spec012/evidence/t06_t08_local_conformance.json),
[next-agent handoff](../../specs/spec012/README.md#next-agent-handoff) and
[local runbook](../deployment/ssv_local_runbook.md).

T06 supplies audited SQLite Silver/Gold and strict per-pipeline YAML/CLI/script;
T07 supplies observed corrections/reversions and UTC/sequence cutoffs; T08 supplies
complete membership/removal/return and honest local absence states. Exact decimal
text and capture lineage survive reopen. Partial/rejected/failed refreshes cannot
change committed membership. Attempts retain settings; interrupted STARTED work
must resume before another capture. Root/schema/kind identity and version/result/
membership integrity refuse missing or damaged stores rather than recreating them.

**Verification:** 64 new checks / **379 FINRA tests**; full offline suite
**1,367 passed, 92 optional skips**. Lint/format and package source/config/script
readback pass. Nine invented CLI/script captures reconcile nine audits, eight
versions, eleven complete-membership rows and all cutoff counts. All seven prior
FINRA core/Bronze modules are unchanged. Agent-skills integrity passes; QuantSmith
checkout drift persists, with all 61 pinned guidance objects verified independently.

**Next: SSV-T09**, scope-safe research Gold with denominator-matched aggregation,
prior available trade date and explicit gap/population rules. Define those
semantics before code; preserve fixed ratios, exact quantities and local capture
knowledge. Checkpoint B is accepted for invented input. G1/G2 and real complete
partitions/history remain open; cross-page assembly, Parquet/C07 file journaling,
replay, acquisition, health/export and Dagster remain later tasks. No provider-data
request, credential loading, operational-store change, Slack message or service
activation was part of this slice. NAAIM remains paused and schedules stopped.

The completed slice is committed and pushed in PR #23. Track its current-head checks/reviews.
The user's prior commit/push/PR authorization persists; no merge is implied.
Earlier FINRA and FOMC acceptance records below remain historical and unchanged.

## 2026-11-13 accepted checkpoint — FINRA SSV-T05; T06 next

The user selected working implementation on **`feat/finra-daily-short-sale-volume`**,
based on merged main `b580689` (FOMC quality PR #19), delivered in
[PR #20](https://github.com/thatquantguy44/market-medallion/pull/20). **SSV-T01–T05 are complete**
for the selected three-TRF API profile. Read [T05 acceptance](../../specs/spec012/t05_acceptance.md),
[Bronze contract](../../specs/spec012/bronze_contract.md),
[sanitized evidence](../../specs/spec012/evidence/t05_bronze_conformance.json) and
[the next-agent handoff](../../specs/spec012/README.md#next-agent-handoff).

T05 stores exact admitted API-response bytes plus manifest/schema/run/capture
lineage before parsing, and appends immutable sanitized parse/rejection outcomes.
It enforces approved use before I/O, refuses unsafe request identities and
recognizable credential bodies, excludes opaque auth/cookie/proxy evidence,
verifies readback and refuses corruption. UUID retries preserve original clocks
and sequences; concurrent writers and interrupted capture publication are tested.
Local archive observation is distinct from explicit nullable retrieval completion;
provider publication stays unknown and no Silver first-seen is assigned.

**Verification:** 49 Bronze / 315 focused FINRA checks; full offline suite
**1,169 passed, 92 optional skips**. Lint/format, wheel/sdist source-byte readback
and four invented captures pass. Existing five FINRA core modules are unchanged.
Agent-skills integrity passes; QuantSmith checkout drift persists, with all 61
pinned guidance objects verified independently. No library refresh was performed.

**Next: SSV-T06**, one invented complete API partition into audited SQLite
Silver/Gold, with transaction/validation failure preserving prior committed
publication. Follow the task's limits; cross-page assembly/replacements, revision
history, Parquet, replay, acquisition, export and jobs remain later work.
T05 makes no G1/G2, full-history or whole-pipeline production claim. No provider
data request, credential loading, live DB/service operation or Slack message was
needed. Schedules remain stopped; NAAIM remains paused. The earlier FOMC accepted
archive and quality results below remain unchanged.

The implementation is committed and pushed in PR #20. Track its current-head
checks and review threads before merging. The user's prior commit/push/PR
authorization persists; no merge or schedule activation is implied.

## 2026-11-13 accepted checkpoint — FOMC quality Q01–Q03

Branch **`feat/fomc-text-quality`**, from merged main `1bd4ab5`, packages the
three user-selected working slices in [PR #19](https://github.com/thatquantguy44/market-medallion/pull/19).
Read the [contract](../../specs/spec017/quality_contract.md),
[plan](../../specs/spec017/quality_plan.md), [closed tasks](../../specs/spec017/quality_tasks.md)
and [three-slice closeout](../../specs/spec017/quality_remediation_acceptance.md).
Track current-head checks/reviews before merging; no merge or acquisition activation.

- **Q01 accepted:** deterministic offline report over pinned verified catalogs;
  522 versions, 4,018 units, 9,790 chunks and 1,087 unit/issue findings reconcile.
- **Q02 accepted for eight cases:** source/render-hash-bound review covers all
  four observed strata: four charts/images, one sampled text match, one OCR
  candidate and two unresolved source-damaged passages. No native parser defect
  was confirmed. Another 1,079 flagged units remain outside this sample.
- **Q03 bounded no-native-fix path accepted:** working `quality-remediation-plan`
  revalidates the actual pack/reviews and refuses incomplete evidence. All 26
  replacement-character representations have the same 112 literal UTF-8 U+FFFDs
  in their originals as in extracted text. No number was inferred, flag cleared,
  extractor/profile changed or new derivative published. New restore/replay were
  not required or performed; do not report them as passing executions.

The actual portable commands are `quality-report`, `quality-review-plan`,
`quality-review-pack`, `quality-review-record`, `quality-review-check` and
`quality-remediation-plan`, all through `scripts/run_fomc.sh`. Q01/report and pack
export use the owned PostgreSQL config; plan/record/check/assessment are local
and do not connect to PostgreSQL. Consult the acceptance records for exact flags.

Final read-only qualification matches **all 29 tables, 1,081 capture originals/
receipts/clocks, 10,207 canonical files and all pointers** to the accepted
backfill's last restore-verified checkpoint; health remains healthy. All seven
old extractor/acquisition module hashes remain exact. All 167 review-required
representations and 1,520 flagged chunks remain explicit. Tests: **1,120 offline
passed (92 optional skips), all 395 FOMC checks with isolated PostgreSQL, and 51
focused checks**. Lint/format, build/source-byte checks and actual scripts pass.

Ignored report/review artifacts live under
`data/fomc_meeting_minutes/quality/4e4d302658dd7040b91a78cdd08adb25ba68181a359441921c0674c426f05001/`.
Its `review-plan.json` and `review-34a710fc4639429c5b4a75a2a3d234e71439bb89471a828f4b630e2fe7878bda/`
contain the source pack, PNG evidence, `reviews.json`, `review-check.json` and
`remediation.json`. The temporary review browser is closed; no new service was
installed. Raw documents and rendered evidence stay ignored; sanitized evidence
is committed alongside each slice's acceptance.

Next scoped work: additional source-page review beyond the sample, verified
source reconciliation for damaged HTML, and an explicit OCR/text-layer policy.
No OCR engine/service or new publication is selected. Deliberate recent-year
refreshes remain the path for later releases/corrections. T07 optional embeddings
stay separate. Only the two configured FOMC status sensors run; all acquisition
schedules remain stopped, NAAIM paused and FINRA at SSV-T05. QuantSmith checkout
drift remains reported; pinned Git guidance was verified without repinning.

## 2026-11-13 accepted checkpoint — released 1997–2026 backfill

The user-requested 1997–2026 expansion passed all 21 bounded Dagster batches and
final per-year reconciliation on the existing `feat/fomc-1995-1996-backfill`
branch in merged [PR #18](https://github.com/thatquantguy44/market-medallion/pull/18).
Read [acceptance](../../specs/spec017/1997_2026_acceptance.md),
[contract](../../specs/spec017/1997_2026_contract.md) and
[evidence](../../specs/spec017/evidence/1997_2026_dagster_backfill.json).
Its final checks passed before merge; recurring acquisition remains stopped.

All 390 unique selected primary URLs are
archived. The current archive has 1,081 captures,
522 text representations, 3,200 PDF pages,
25,537,392 characters and 9,790 chunks
(8,270 eligible, 1,520 review-flagged).
All 172 baseline receipt bytes/clocks and append-only rows are intact. No
unacquired inventory references remain. Other source outcomes are
`{"not_listed": 49, "review_required": 167, "unavailable": 1}`; original-byte coverage does
not certify source availability or extraction/OCR quality. Latest listed 2026
meeting: 2026-09-16, explicit release
2026-10-07. October/December minutes have no listed link.

All 32 schema/filesystem checkpoints were restored and all 21 selected-catalog
replays passed with HTTP/transforms disabled; the final read-only audit confirmed
all 29 tables, original readbacks, exact source spans/citations and retained
archive checksums/receipts. Each requested Dagster run has acknowledged Slack
success. A separate completed 2025–2026 operation was explicitly retained in the
1999–2000 checkpoint pointer chain; subsequent verification snapshots hold the
source advisory lock. Historical HTML and asset fixes were needed; all 194
pre-fix selected extraction results/IDs remain exact. Capture-time semantics,
schema and dependencies are unchanged.

Durable ignored local records are under
`data/fomc_meeting_minutes/1997-2026-backfill-review/` (`state.json`, per-batch
`verified.json`/`checkpoint.json`, `final-acceptance.json`). All batches are
accepted; **do not relaunch the completed bulk run**. Backups and their verification
receipts remain under the ignored FOMC `backups/` directory. Scratch targets were
removed. Both FOMC sensors remain running; all six acquisition/import schedules
and the other eight status sensors remain stopped. NAAIM stays paused.

Next FOMC work: flagged extraction/page-quality review and deliberate bounded
recent-year refresh after the next official release. Preserve captured revisions
and first-seen semantics. FINRA stays at SSV-T05; embeddings remain independent.

## 2026-11-13 accepted checkpoint — bounded FOMC 1995–1996 accepted

The user authorized the next historical batch after merged PR #17. Current branch:
`feat/fomc-1995-1996-backfill`, from main `f3925f8`, in
[PR #18](https://github.com/thatquantguy44/market-medallion/pull/18). Track its
[checks](https://github.com/thatquantguy44/market-medallion/pull/18/checks) and
[review threads](https://github.com/thatquantguy44/market-medallion/pull/18/files)
against the current head before merging; no merge or acquisition activation is implied.
The requested originals/text/chunks/health/Slack/restore/replay gates are explicitly
closed in the [acceptance checklist](../../specs/spec017/1995_1996_acceptance.md#acceptance-gate-checklist).
A fresh read-only audit reconfirmed all current tables, originals, text/chunk spans,
retained archive checksums/restore receipts and the exact Slack reaction, with no
provider HTTP or source mutation. This gate review preceded the expanded backfill above. Read
[acceptance](../../specs/spec017/1995_1996_acceptance.md),
[contract](../../specs/spec017/1995_1996_contract.md),
[evidence](../../specs/spec017/evidence/1995_1996_dagster_backfill.json) and the
[runbook](../deployment/fomc_runbook.md).

The existing Dagster job acquired all **16 listed 1995–1996 HTML minutes**, eight
per year, using unchanged finite settings and source code. Run
`12d67c3f-4aab-41a1-bdb1-83a5c0532d9c` and operation
`db6830d0-2415-46ff-8279-6ed9351e6c17` completed in **20 data GETs plus two
probes, 1,155,323 bytes**. Four inventories refreshed; 29 verified nonselected
pages retained their old clocks. All three pointers and the successful result
committed together; archive health passed. Slack success-sensor tick **147**
acknowledged this exact run. Both FOMC alert sensors remain RUNNING; the other
eight alert sensors and all six acquisition/import schedules remain STOPPED.

Current archive: **172 captures** (61 inventories, 89 documents, 22 PNGs),
**89 text representations, 624 PDF pages, 689 units and 2,771,872 characters**.
Chunks: **1,193 total, 568 eligible and 625 review-flagged**. New HTML minutes add
599,726 characters and 200 eligible chunks; native outcomes are 38 extracted and
51 review-required. Current inventory is unchanged: 33 pages, 371 meeting claims,
470 references and 561 associations. Gaps: 383 unacquired references, 49 not-listed
claims, one unavailable 1994 href and 51 review cases. Complete history and
text/OCR accuracy remain uncertified; no OCR/model service was called.

All **152 prior originals/receipt bytes/clocks and append-only rows** are intact.
The six intervening inventory captures from live 1990 reruns explain the increase
from the older 146-capture acceptance to the pre-batch 152. Fresh before/after
backups restored all **29 tables** and exact canonical file hashes (1,337/1,546
files). Actual empty-target replay preserved all 172 originals, selected catalogs,
chunk rows/eligibility and the latest operation audit with HTTP and transforms
disabled. Offline health/plan/recovery passed; disposable databases/roots were
removed and other operational namespaces remained unchanged. Backups, configs,
credentials and raw/derived data remain ignored.

Verification: **1,050 regression tests passed, 80 optional skips; all 313 FOMC
checks passed with isolated PostgreSQL enabled**, including 70 backend checks.
No runtime, dependency, schema or provider semantic change was needed. The local
workflow snapshot and 61 pinned QuantSmith Git objects were verified; external
working-tree drift was left untouched. **Next core batch: bounded 1997–1998**
through the same job or script with the same recovery gates. Keep NAAIM paused,
embeddings independently selected and FINRA at SSV-T05.

## 2026-11-13 accepted checkpoint — configurable success and failure alerts

The user requested success alerts through configuration and a real rerun.
`slack.on_success` defaults false; `slack.on_failure` defaults true, preserving
existing YAML behavior. Each pipeline now owns two stopped-by-default status
sensors. FOMC's ignored alert YAML enables both flags, and both FOMC sensors are
**RUNNING**. All six schedules and the other eight alert sensors remain **STOPPED**.
The existing failure sensor name/cursor is retained. Current work stays on
`feat/pipeline-slack-alerts` in [PR #17](https://github.com/thatquantguy44/market-medallion/pull/17).

Live run `cfa76508-63c2-43fa-bf05-52a0cddea51b` succeeded for the same manual
1990 backfill: all 16 originals reused, three data GETs plus two probes, 350,095
bytes, coherent promotion and healthy archive readback. Success-sensor tick 55
was SUCCESS and logged acknowledgement-backed `slack_alert_delivered` for that
exact run with `status=success`. Local evidence is ignored
`data/dagster/fomc-success-alert-rerun.json`. The prior live rerun
`1187ee91-bfd8-4a8e-8b71-0434648f14da` also succeeded before success alerts
were enabled. Historical coverage remains bounded through the accepted 1990–1994
batches; chunks remain 993 (368 eligible, 625 review-flagged). Next historical
batch remains 1995–1996. NAAIM acquisition remains paused.

Verification: **1,050 regression tests passed, 80 optional skips; 313 FOMC checks
passed with isolated PostgreSQL enabled**. Status flag gates, defaults, labels,
real success event/cursor behavior and legacy failure routing pass. See
[Spec018](../../specs/spec018/README.md) and the
[updated runbook](../deployment/slack_alerts.md). Secrets stay ignored; no
acquisition schedule, dependency, storage schema or provider semantic was changed.

## 2026-11-12 accepted checkpoint — optional pipeline-owned Slack alerts

**Subsequent operational verification:** the user configured the FOMC webhook and
requested a real job-driven alert. The manual local Dagster UI/daemon is running
on `http://127.0.0.1:3030`. FOMC's alert YAML is enabled and its failure sensor is
**RUNNING**; the other four sensors and all six schedules remain **STOPPED**.
Intentional test run `621d5cfc-d83e-46b2-974b-ea189c31b153` failed at the closed
live-access gate (`preflight_failed`) before source acquisition/database access.
Sensor tick 4 completed successfully, associated that exact run and logged
`slack_alert_delivered`. Ignored local evidence is
`data/dagster/fomc-alert-test-result.json`; webhook/config secrets remain ignored.
No LaunchAgent or durable installation was added. The earlier disabled-only
feature acceptance below remains historical; this paragraph owns current runtime
alert state.

PR #16 is merged; local Dagster defaults to port 3030. The user requested a new
branch for configurable Slack alerts with separate optional YAML per pipeline.
Current branch: `feat/pipeline-slack-alerts`, based on merged main, in
[PR #17](https://github.com/thatquantguy44/market-medallion/pull/17). Track its
[checks](https://github.com/thatquantguy44/market-medallion/pull/17/checks) and
review threads against the current head before merging. See
[Spec018](../../specs/spec018/README.md) and the
[Slack runbook](../deployment/slack_alerts.md).

Each of the five existing Dagster jobs owns a stopped `<pipeline>_slack_failure`
sensor and `config/<pipeline>/alerts.example.yml`. Users may copy it to ignored
`alerts.local.yml`, set `slack.enabled`, provide the named webhook environment
variable and deliberately start only that alert sensor. Missing/disabled config
makes no probe; explicit broken config is a visible safe sensor error. Import
loads no local file or secret. Alerts contain only job/pipeline/run IDs and an
optional Dagster link, use the shared HTTP route with redirects blocked, and
require a bounded acknowledgement. Delivery is best-effort with one POST, no
automatic retry/outbox, and documented Dagster cursor consumption/replay limits.

Verification: **1,038 regression tests passed, 80 optional skips; all 313 FOMC
checks passed with isolated PostgreSQL enabled**. Forty-seven added checks cover
config gates, routing, redaction, real failure/pre-step/success/unrelated-job
status events and cursor behavior. Root registration reports all five sensors
stopped, and all six schedules remain stopped. No real webhook was configured
or message sent; no service restart, acquisition or migration was performed.
NAAIM remains paused; the next historical FOMC batch remains 1995–1996.

## 2026-11-12 accepted checkpoint — local Dagster launcher port

PR #15 is merged. The user requested a different default port for
`scripts/run_local_dagster.sh`. The follow-up branch is
`fix/dagster-default-port` in
[PR #16](https://github.com/thatquantguy44/market-medallion/pull/16); track its
[checks](https://github.com/thatquantguy44/market-medallion/pull/16/checks) and
review threads on the current head. The launcher defaults to `127.0.0.1:3030`, with
`DAGSTER_PORT` configurable in ignored `.env` or the inherited environment.
README and the job register use the launcher consistently. Port 3001 was already
occupied during verification; 3030 had no listener. Syntax and isolated launcher
smoke checks passed for default, `.env`, inherited and empty-value fallback.
No running service was restarted or schedule activated; the default applies at
the next launch. The accepted FOMC archive/job state below remains unchanged.

## 2026-11-12 accepted checkpoint — FOMC Dagster job delivery

PR #14 merged at `3bbb0c1426f399b7ec85d6f2eea9ed4d32cb49ef`. The user first
selected a local Mac/Docker productionization target, then narrowed deployment
to **a Dagster job**. Backup and alert destinations should be configurable later.
The job delivery branch was `feat/fomc-dagster-job`, merged through
[PR #15](https://github.com/thatquantguy44/market-medallion/pull/15).
Track its [checks](https://github.com/thatquantguy44/market-medallion/pull/15/checks)
and [review threads](https://github.com/thatquantguy44/market-medallion/pull/15/files).
Acceptance head: `e73640e4df41b8cabfb1000c52e4abd041466faf`; on continuation
recheck the current head SHA, check results and unresolved threads. No merge or
schedule activation is implied. [Job acceptance](../../specs/spec017/dagster_job_acceptance.md),
[contract](../../specs/spec017/dagster_job_contract.md),
[evidence](../../specs/spec017/evidence/dagster_job.json) and
[runbook](../deployment/fomc_runbook.md#dagster) record the bounded delivery.

Reuse the root-registered `fomc_meeting_minutes_job`. It supports explicit
backfills and opt-in execution-time recent refresh, followed by no-HTTP archive
health before materialization. Metadata distinguishes an incomplete operation
from a committed operation requiring health review, retains catalog/run IDs and
coverage/gaps, and redacts unexpected exception context. Job/op automatic retries
default to zero; source retries and the PostgreSQL advisory lock remain in force.
Refresh/backfill launch examples validate and keep `live: false` by default.

Verification: **991 regression tests passed, 80 optional skips; 313 FOMC checks
passed with PostgreSQL enabled**, including 70 backend checks. Root job
registration, all six stopped schedule states, lint/format and package checks
pass. No-request operational health remains healthy at 146 captures, 29 tables
and 993 chunks, with the same last 1993–1994 operation and catalog selections.
No provider request, migration or additional historical batch was performed.
No worker service, recurrence, alert endpoint or remote backup destination was
installed. NAAIM remains paused, embeddings unselected and FINRA at SSV-T05.
Next historical batch remains 1995–1996 through the script or explicit job config.

## 2026-11-12 historical checkpoint — PR #14 covers 1992–1994 (accepted locally)

The user requested more work in the same PR. Keep `feat/fomc-1992-backfill` and
[PR #14 — 1992–1994 FOMC backfills and recovery](https://github.com/thatquantguy44/market-medallion/pull/14).
The added 1993–1994 batch is accepted. [Acceptance](../../specs/spec017/1993_1994_acceptance.md),
[evidence](../../specs/spec017/evidence/1993_1994_script_backfill.json) and
[runbook](../deployment/fomc_runbook.md) are current. Follow the PR's
[live checks](https://github.com/thatquantguy44/market-medallion/pull/14/checks)
and [review discussion](https://github.com/thatquantguy44/market-medallion/pull/14/files);
on continuation verify the current head SHA, checks and unresolved review threads.
No merge or schedule activation is implied.

The unchanged script ran explicit **1993–1994** backfill under existing finite
settings. All 16 listed HTML minutes references are archived/verified, eight per
year: **15 acquired and one reused**. Four inventories were refreshed and 29
verified pages carried with their old clocks. The run made **19 data GETs plus
two probes**, receiving **1,145,768 bytes**. Eleven not-listed claims and the
unavailable December 30, 1994 href remain explicit; no replacement was guessed.
All three pointers and the successful operation result committed together.
All **127 prior originals/receipts/clocks** and old append-only rows are intact.

The archive now has **146 captures** (51 inventories, 73 documents, 22 PNGs),
**624 PDF pages**, **673 text units**, **2,172,146 characters** and **993 chunks:
368 eligible, 625 review-flagged**. The added HTML minutes contribute 202 eligible
chunks. Native outcomes are 22 native-extracted and 51 review-required. Coverage
reconciles 2,170,946 unit characters and 1,200 separators. Current normalized
inventory is unchanged: **33 pages, 371 meeting claims, 470 references and 561
associations**. Gaps remain: 399 unacquired references, 49 not-listed claims,
one unavailable href and 51 review cases. Full history and accuracy review remain
incomplete; no OCR/model service was called and no clock was backdated.

Fresh pre-/post-run backups both restored all **29 tables**, matching exact row
fingerprints, originals, selected catalogs and operation audit. Offline replay
preserves all 146 receipt bytes, selected catalogs/chunk eligibility and the latest
1993–1994 operation's intent/events/result, with HTTP/extraction/tokenization/
chunking disabled. Full backup retains historical catalog/operation snapshots.
Health, plan and run recovery also passed with HTTP disabled. Disposable targets
were removed; other namespaces remain unchanged. Local configuration, credentials,
originals, derivatives and backups stay ignored. No runtime/config/schema or
dependency change was needed for the additional years.

Verification: **954 regression tests passed, 71 optional skips; 267 FOMC checks
passed with PostgreSQL enabled**, including 61 backend checks. Bash, Ruff, format,
build, diff, local-link and source-artifact checks pass. The local workflow pin
and all 61 adopted QuantSmith guidance objects were verified without editing the
external checkout, which still differs from its configured pin.

**Next core operation: bounded 1995–1996 through the same script**, then health/
readback and recovery gates. Preserve source-product distinctions, first-seen
clocks and review flags. Keep all schedules stopped, embeddings unselected,
NAAIM paused and FINRA at SSV-T05.

## 2026-11-12 bounded FOMC 1992 accepted checkpoint

[PR #14 — Bounded 1992 FOMC backfill and recovery](https://github.com/thatquantguy44/market-medallion/pull/14)
is open from `feat/fomc-1992-backfill` to `main`. Acceptance/evidence head at
creation: `5274279ae741e8d0527a197963821f7acac3ed22`.
Track [live checks](https://github.com/thatquantguy44/market-medallion/pull/14/checks)
and [review discussion](https://github.com/thatquantguy44/market-medallion/pull/14/files).
On continuation verify the current head SHA, CI results and unresolved review
threads before advancing. The handoff does not imply approval to merge or
activate schedules.

The selected 1992-only continuation is on `feat/fomc-1992-backfill`, from merged
PR #13 at `41e9d0c06a4669b1ef6e9aa308c93f829034176f`.
[Acceptance](../../specs/spec017/1992_acceptance.md),
[evidence](../../specs/spec017/evidence/1992_script_backfill.json) and
[runbook](../deployment/fomc_runbook.md) are current. The existing
[`scripts/run_fomc.sh`](../../scripts/run_fomc.sh) ran with unchanged finite
operation/network settings. No runtime/schema/config/dependency change was needed.

The bounded run acquired **16 primary 1992 representations** and refreshed three
inventory pages, carrying 30 verified nonselected pages with old capture clocks.
It made **19 data GETs plus two startup probes**, receiving **9,401,386 bytes**.
Four 1992 not-listed outcomes remain explicit. All three selected pointers and
the successful operation result committed together. All **108 prior original
receipts/bytes/clocks** and old append-only database rows are preserved.

The archive has **127 captures** (47 inventories, 58 documents, 22 PNGs),
**624 PDF pages**, **658 text units**, **1,579,673 characters** and **791 chunks:
166 eligible, 625 review-flagged**. Coverage reconciles 1,578,473 source-unit
characters and 1,200 separators. Fifty-one representation review cases, 414
unacquired references, 49 not-listed claims and one unavailable 1994 href remain
explicit. Full history and text/OCR accuracy are incomplete; no OCR/model service
was called. Current normalized inventory is exactly unchanged from 1991: **33
pages, 371 meeting claims, 470 references and 561 associations**. Earlier source
snapshots and capture clocks remain queryable; no publication time was inferred.

Fresh pre-/post-batch backups both restored all **29 tables**, with exact row
fingerprints, originals, selected catalogs and operation audit. Actual empty-
target replay preserves all 127 receipts, selected catalogs/chunk eligibility
and the latest 1992 operation audit with HTTP/extraction/tokenization/chunking
disabled. Full backup retains historical catalog/operation snapshots. Health,
plan and run recovery also passed with HTTP disabled. Disposable targets were
removed; other namespaces remain unchanged. Local configs, originals,
derivatives and backups remain ignored.

Verification: **954 regression tests passed, 71 optional skips; 267 FOMC checks
passed with PostgreSQL enabled**, including 61 isolated backend checks. Bash,
Ruff, format, build, diff, local-link and source-artifact checks pass. The pinned
workflow snapshot and all 61 QuantSmith guidance objects were verified; the
external checkout still differs from its pin and was left unchanged.

The added 1993–1994 batch is accepted above; the next core batch is 1995–1996.
Preserve distinct action/policy products and modern minutes through the transition. Keep all schedules stopped, embeddings optional
and unselected, NAAIM paused and FINRA at SSV-T05.

## 2026-11-12 FOMC script and 1991 accepted checkpoint (merged)

[PR #13 — Reusable FOMC runner script and 1991 backfill](https://github.com/thatquantguy44/market-medallion/pull/13)
merged into `main` at `41e9d0c06a4669b1ef6e9aa308c93f829034176f`. Acceptance/evidence head at
creation: `6fd3c5b9594eb933db48117a1c93b08e49d41b53`.
Track its [live checks](https://github.com/thatquantguy44/market-medallion/pull/13/checks)
and [review discussion](https://github.com/thatquantguy44/market-medallion/pull/13/files).
On continuation verify the latest head SHA, CI results and unresolved review
threads; the handoff does not imply approval to merge or activate schedules.

User-selected continuation is on `feat/fomc-runner-script`, based on merged
PR #12 at `1aa49549890dba51445341e304fdea83c9c2c7e8`. The executable
[`scripts/run_fomc.sh`](../../scripts/run_fomc.sh) delegates to the source CLI,
selects checkout `.venv` or explicit `FOMC_PYTHON`, and preserves caller paths,
arguments, JSON and exit codes. It does not source `.env`, install dependencies,
migrate or enable live access implicitly. Other users supply their own config
and environment-backed credentials using the [setup/runbook](../deployment/fomc_runbook.md).
The script is included in source distributions; wheel users retain the console CLI.
[Acceptance](../../specs/spec017/1991_acceptance.md),
[contract](../../specs/spec017/scripts_contract.md) and
[evidence](../../specs/spec017/evidence/1991_script_backfill.json) are current.

The same script completed the **1991** batch: 16 primary representations acquired,
three inventories refreshed, 19 data GETs plus two probes, 9,439,345 received bytes.
All three catalog pointers advanced together. The archive now has **108 captures**
(44 inventories, 42 documents, 22 PNGs), **434 PDF pages**, **468 text units**,
**1,239,281 characters** and **601 chunks: 166 eligible, 435 review-flagged**.
Coverage accounts for 1,238,429 unit characters and 852 separators separately.
Thirty-five representation review cases, 430 unacquired references, 49 not-listed
claims and one unavailable 1994 href remain explicit. Accuracy and full history
remain incomplete; no OCR/model service was invoked.

The latest captured calendar again contains eight 2027 planning rows absent from
T06's capture. Current inventory is **33 pages, 371 meeting claims, 470 references
and 561 associations**. Both earlier snapshots remain queryable with actual clocks;
this observed variation does not infer meeting creation or cancellation.
All 89 prior original receipts/bytes/clocks and old append-only rows are preserved.
No schema migration was needed. Pre-/post-batch backups both restored **29 tables**.
Offline replay preserves all 108 receipts, selected catalogs/chunk eligibility and
the latest operation's intent/events/result with HTTP/extraction/tokenization/
chunking disabled. Full backup retains old catalog/operation snapshots; replay
selects the latest generation. Disposable targets were removed; other namespaces
remain unchanged. Health/plan/run-recovery also passed with HTTP disabled.

Verification: **954 regression tests passed, 71 optional skips; 267 FOMC checks
passed with PostgreSQL enabled**, including 61 isolated backend checks. Bash
syntax, Ruff, format, build, diff and source-artifact checks pass. The two new
script checks cover other working directories, paths with spaces, interpreter
selection, no-service validation and closed access gates.

The 1992 continuation is accepted above; the current next core batch is 1995–1996.
Keep all FOMC schedules stopped, embeddings independently selected, NAAIM paused
and FINRA at SSV-T05. Local config, bytes, derivatives and backups remain ignored.
The external QuantSmith checkout still differs from its pin; all 61 adopted
pinned Git objects were hash-verified without editing that checkout.

## 2026-11-12 FOMC-T06 accepted checkpoint (merged)

[PR #12 — Complete FOMC T-06 bounded acquisition and operations](https://github.com/thatquantguy44/market-medallion/pull/12)
merged into `main` at `1aa49549890dba51445341e304fdea83c9c2c7e8`. Accepted implementation/
evidence head at creation: `b0b7b12e18d8e73c033639270e4d3a6228360afd`.
Track [live checks](https://github.com/thatquantguy44/market-medallion/pull/12/checks)
and [review discussion](https://github.com/thatquantguy44/market-medallion/pull/12/files);
on continuation re-read the latest head SHA, CI results and unresolved review
threads before advancing. Runtime/CI state is live, not an implied approval from
this handoff. Merging remains unrequested.

T01–T05 merged through [PR #11](https://github.com/thatquantguy44/market-medallion/pull/11)
at `79c499420faf9602f7ac2a50cafca0596c5b12fc`. T06 is implemented on
`feat/spec017-fomc-operations`; [acceptance](../../specs/spec017/t06_acceptance.md),
[contract](../../specs/spec017/operations_contract.md),
[evidence](../../specs/spec017/evidence/t06_operations.json) and
[runbook](../deployment/fomc_runbook.md) are current.

T06 adds finite source acquisition/retries, overlapping inventory refresh,
immutable operation audit/recovery, coherent inventory/text/chunk promotion,
operator CLI, no-request health and a manual Dagster job with a **STOPPED**
weekday schedule. Live/scheduled gates are checked before service/probe and again
at execution. No schedule was activated. NAAIM remains paused; FINRA stays at SSV-T05.

The bounded 1990 batch acquired 14 PDFs and reused two originals: 17 data GETs,
two startup probes and 7,800,834 response bytes. The archive has **89 captures**
(41 inventory, 26 documents, 22 PNGs). The selected generation has **26
representations**, **239 PDF pages**, **273 units**, **897,899 text characters**
and **406 chunks: 166 eligible, 240 review-flagged**. All 897,405 source-unit
characters are covered; 494 separators are accounted for separately. Nineteen
representation review cases, 446 unacquired references, 41 not-listed claims and
one unavailable 1994 href remain explicit. Full history and text/OCR accuracy
review remain incomplete; no OCR/model service was invoked.

The refreshed calendar removed its eight 2027 planning placeholders. Exact raw
comparison confirms the change. The current 33-page inventory has **363 meeting
claims, 470 references and 553 associations**; the prior 371/561 snapshot and all
old document claims remain queryable. This does not infer cancelled meetings.
All 72 prior original receipts/bytes/clocks and every old append-only table row
are preserved; the three current pointers intentionally changed together.

Fresh backups restored all 26 pre-migration and 29 post-operation tables exactly.
Actual empty-target replay preserves all 89 captures, selected catalogs/chunk
eligibility and the operation intent/events/result with HTTP/extraction/
tokenization/chunking disabled. Disposable databases/root were removed; other
namespaces remain unchanged. Local config, source bytes, derivatives and backups
remain ignored. QuantSmith's working checkout differs from its pin; adopted
guidance was read from hash-verified pinned Git objects (all 61 verified).

Verification: **952 tests passed, 71 optional skips; 265 FOMC checks passed with
PostgreSQL enabled**, including 61 isolated backend checks. Ruff, format, build,
diff and artifact checks pass. CLI health/plan/run-recovery also passed against
actual local state with HTTP disabled.

The 1991 continuation is accepted above; the current next core batch is 1995–1996.
Continue year batches and review separately. T07 embeddings remain optional and
independently selected. The user requested commit/
push, PR creation and tracking; inspect the current branch PR's head, checks and
review threads on continuation. Merging remains unrequested.

## 2026-11-10 FINRA continuation and AAII manual refresh

Spec011 T17/G2 merged through PR #8; AAII's refresh documentation merged through
PR #9. FINRA **SSV-T01–T04 are complete for source version 1 and the selected
three-TRF Public API profile**. Approved-use admission, strict manifest/schema/
version validation, exact facility resolution, disjoint scope selection and
explicit rolling acquisition-date guards, a pure receipt-bound JSON parser,
shared quantity validation/text readback and per-observation ratios are implemented.
Reusable acquisition, warehouse, export and job remain absent.
**Next: SSV-T05**, immutable raw/rejected-capture archiving and redacted receipts.
Start with the [Spec012 next-agent handoff](../../specs/spec012/README.md#next-agent-handoff),
which records commit `9a506d3`, planned files, scope limits and verification.
T04's numeric helpers do not complete aggregate/temporal Gold or publication.

The user confirmed Public credentials and accepted API terms for personal
noncommercial internal research. Keep the evidence reference
`USER_ATTESTED_PUBLIC_API_TERMS_2026_11_10` as user attestation, not independent
license documentation. Credentials and tokens remain excluded from Git/logs.

The [T02 aggregate evidence](../../specs/spec012/evidence/t02_source_contract.json)
reconciles six November 9 rows to NQTRF/Q, NCTRF/B and NYTRF/N. Source dataset
version 1 is active, and 252 available partition dates span 2025-11-10 through
2026-11-10. These are partial samples, not complete date/facility history. The
market D query returned HTTP 204 / Record-Total 0 with no ADF identifier. Its initial
checker rejection is retained; offline review reconciled all raw digests without
refetching or relabeling that failed check as a successful pipeline capture.

T03's first offline parse exposed an incorrect integer-only assumption: all six
retained rows contain fractional short or total quantities. The
[API amendment](../../specs/spec012/api_contract.md#ssv-t03-fractional-quantity-amendment)
and [sanitized evidence](../../specs/spec012/evidence/t03_parser_conformance.json)
record the rejection and correction. Whole/fractional quantities now remain exact
Decimal values, without rounding/truncation. All six unchanged rows and ten
fractional values reconcile; every sampled page remains partial. T03 made no
provider-data request, assigned no clocks and promoted no observations.

T04's [numeric contract](../../specs/spec012/data_contract.md#ssv-t04-arithmetic-and-quantity-text-boundary)
pins ratio method `finra-short-sale-volume-ratios/1`, unit 1, 34 significant digits
and half-even rounding. Quantities retain every digit and scale through bounded
Decimal text/JSON readback. Valid zero total yields null ratios; invalid numerator/
denominator triples reject. Caller decimal settings/flags remain unchanged.
[Offline evidence](../../specs/spec012/evidence/t04_semantics_conformance.json)
checks all 18 quantities and 12 ratios in the unchanged six-row sample. It adds
no source requests, clocks, promoted observations or coverage claims.

The [API contract](../../specs/spec012/api_contract.md) records exact schema,
version and scope behavior. `listed_trfs` is only the three reviewed TRFs;
ADF, consolidated TRF/ADF, ORF, TXT, mock and other versions remain excluded.
G0 is ready for this explicit profile; G1/G2 and full source conformance remain
open. The rolling twelve-calendar-month guard is for new acquisition, not a
current-day filter on archived local imports/replay. Contract-check receipt
`captured_at` records request start, not an assigned Silver first-seen clock.
No observations have been promoted. NAAIM stays paused; schedules stay stopped.

Verification: **748 offline tests passed, 10 optional integrations skipped**;
266 focused FINRA tests pass (71 semantics + 111 parser + 63 registry + 21 admission). Ruff
lint/format and source distribution/wheel builds pass. The six retained samples,
source metadata, version headers and unchanged raw hashes reconcile to the
implemented registry and parser. Core verification does not establish integrated HTTP,
warehouse, export or job behavior for this new pipeline.

QuantSmith's external working-tree pin still fails verification. Previously
adopted guidance was read from its pinned Git object and hash-checked without
refreshing its checkout or this repository's reference.

The user-requested AAII manual Dagster refresh succeeded for October 13 through
November 10. It added October 29 and November 5, bringing local PostgreSQL and the
committed Parquet snapshot to **2,048 reported dates through 2026-11-05**.
The no-request health check passes. The pre-run backup and the full sanitized
run/snapshot identifiers are recorded in the [AAII checkpoint](aaii_checkpoint.md#2026-11-10-manual-refresh).
Credentials and provider bytes remain ignored. This was a single manual run;
recurring acquisition permission and production operation are still separate.

## 2026-11-05 Spec011 checkpoint — accepted delivery evidence

**T17/G2 is complete for the bounded native-source internal-research delivery**
on `chore/spec011-t17-acceptance`, from merged `main` `5b092af` (PR #7).
The [acceptance record](../../specs/spec011/acceptance.md) is the current
A01–A15 evidence map, source-use decision and reproducibility guide.

The user confirmed existing Nasdaq/NYSE permission under a verbal agreement
and declined a document reference. Record this as
`USER_ATTESTED_VERBAL_PROVIDER_PERMISSION`, not independently verified provider
license documentation. The accepted scope is the ten selected October26–30,
2026 Nasdaq/NASDAQ and NYSE/NYSE files, retained local copies and internal
research. No recurring activation or public redistribution was inferred.

Both approved September SEC archives reconcile all 117,025 facts and their
source fields/raw lineage against retained facts and Gold. Original digests,
current pointer and snapshot files remain unchanged; population coverage stays
PARTIAL/NOT_CERTIFIED. All ten authentic threshold files now reconcile every
source field, Bronze digest, normalized row and coverage/audit capture clock:
404 Nasdaq plus four NYSE rows, with a valid empty NYSE October30 list.
The real ten-capture threshold history replays without network, exports 408
membership rows, ten coverage rows and 93 observed episodes, and stages typed
Parquet for Delta. Raw files and the verified ZIP bundle remain ignored under
`data/spec011-t17/thresholds/`; sanitized aggregate evidence is committed under
`specs/spec011/evidence/`. Knowledge clocks remain actual November captures.

Real conformance found and fixed a NYSE acquisition issue: its Download route
returns HEAD404 and rejects the explicit text/plain preference. The source-owned
adapter probes the published source page, uses unrestricted content negotiation,
then reuses the selected run-scoped client for the exact configured GET.
Regression fixtures prove bytes/provenance, startup rejection and manifest gates;
shared route fallback and TLS policy are unchanged. Initial failures are retained
as failed attempts, not mislabeled empty lists.

Final full verification with actual disposable PostgreSQL17.6 and local
OpenJDK17 / Spark4.0.1 / Delta4.0.1 enabled together: **492 passed, zero skips**.
Ruff lint/format, dependency checks and sdist/wheel builds pass. All test databases
were isolated and removed. agent-skills integrity verifies; QuantSmith's external
revision/tree still differs from its pin and was left untouched/unverified.

**Next source-build work: Spec012 FINRA daily short-sale volume**, after this
closeout is reviewed/merged. Begin with its existing requirements/data contract,
provider-use/schema review and selected fixture/sample plan. Spec011's optional
T14 joined projection remains explicitly deferred; its two native outputs are
independent. G3 recurring operation is not activated; G4 consumer UI/public
presentation remains deferred. Databricks workspace publication was not run.
Checked-in acquisition settings, the local sample acquisition config and all
schedules remain disabled/stopped. NAAIM remains paused.

### Safe stopping boundary

The closeout branch contains the NYSE fix, offline regression/acceptance tests,
reproducible sample-review scripts and the evidence/status updates. Review it
against merged `main`; do not treat G2 as a request to activate a service.
No production database, cloud object, Databricks write or NAAIM resume occurred.

## Presidential pipeline port and PRES plan — Spec016

The 2026-11-04 request is documented in [Spec016](../../specs/spec016/README.md),
with [data contract](../../specs/spec016/data_contract.md),
[cross-repository plan](../../specs/spec016/plan.md),
[task tracker](../../specs/spec016/todo.md) and an inspection checksum inventory.
It covers the research website donor → MarketMedallion canonical pipeline →
QuantMeridian PRES, including the five frozen datasets, reviewed-control evidence,
atomic publication, paired/inherited/cycle views and replay provenance.
All port/integration tasks remain planned. Donor baseline verification: 29 offline
tests passed. Next scoped Spec016 task is T01; no new package, source capture,
schedule, deployment or consumer change was made by this specification. The
existing securities-finance build sequence and NAAIM pause remain unchanged.

## Immediate operational priority — NAAIM paused

On **2026-11-03**, the user paused NAAIM work. The local Dagster schedule
`naaim_delayed_daily_live` has been deliberately stopped and verified as
**STOPPED**. Do not start that schedule, run a NAAIM live capture, or refresh
the downstream research artifact until the user explicitly asks to resume it.

When resuming, first review the current artifact/report need, run the local
no-request health check, and then start the schedule deliberately using the
command in the [Dagster job register](../deployment/dagster_jobs.md). Keep the
three-month delay and required NAAIM attribution intact. Configured artifact
export after a successful capture is the first NAAIM technical task only after
that explicit resume.

## Next source-build priority — securities-finance program

The user requested a comprehensive specification/plan/task/roadmap set for
five workstreams on 2026-11-03. The complete planning set is at
[docs/securities_finance/](../securities_finance/README.md). Build in this order:

1. [Spec011](../../specs/spec011/README.md): SEC outstanding FTD balances plus
   separately owned Nasdaq/NYSE Reg SHO threshold history.
2. [Spec012](../../specs/spec012/README.md): FINRA facility-scoped daily short
   volume and matching denominators.
3. [Spec013](../../specs/spec013/README.md): FINRA delayed ATS/non-ATS weekly
   venue/participant activity.
4. [Spec014](../../specs/spec014/README.md): public SEC N-PORT fund holdings
   and lending disclosures.
5. [Spec015](../../specs/spec015/README.md): NY Fed primary-dealer financing,
   positions, transactions and fails.

**Current checkpoint:** Spec011's offline SEC parser/manifest and local
inspection commands are implemented on `feat/spec011-sec-ftd-parser`. Both
approved local September2026 archives reconcile all 117,025 observations and
their count/quantity trailers. Version2 pins ASCII/LF and explicit Sep1–14 /
Sep15–30 bounds; no broader completeness or provider authentication is claimed.
**Current delivery: S11-T17/G2 accepted for the bounded internal-research scope** in
[Spec011 tasks](../../specs/spec011/todo.md). SEC T03–T07/T19/T21 and threshold
T20/T22 are complete: immutable Bronze, SQLite/PostgreSQL persistence,
revisions/withdrawals, cutoff Gold, offline replay, coherent Parquet publication
and SEC Delta publication.
T06 preserves original clocks, sequence, IDs, terminal outcomes and archived
proof, including historical rejections. New captures seal `outcome.json`;
legacy captures reconcile against the read-only original ledger. Missing or
unresolved evidence blocks replay. A private verified staging root is renamed
into a separate empty destination with a new warehouse identity.

T06 full suite: **419 passed, 2 existing opt-in PostgreSQL skips**. An isolated
real September rebuild has identical 117,025 fact versions, four coverage rows
and four audits, with cutoff counts 0/50,332/117,025. All source-file digests
remain unchanged. Ignored evidence: `data/sec_ftd/t06-verification.json`; config
`config/sec_fails_to_deliver/t06-verification.local.yml` deliberately has unusable
live paths/CA. A finalized checksummed inventory pins every capture/outcome for
database-free replay; missing inventory or capture blocks that route. Bounded
exact-URL SEC acquisition, no-request health, native research export and stopped
Dagster definitions are implemented. Checked-in acquisition settings remain
disabled and no live schedule was enabled.

T07 writes exact-schema facts, current Gold, coverage and audit into immutable
snapshots and records STAGED/COMMITTED/PUBLISHED database state. Only atomic
`parquet/current.json` selects consumers. Failure tests cover partial files,
rename, pointer and watermark transitions, including recovery before a newer
capture. The ignored real T06 root now has a verified snapshot with 117,025
facts/Gold rows and four coverage/audit rows; quantity/price are exact decimal128
and clocks are UTC. T19 uses native PostgreSQL types, environment-only password,
root/database identity and session advisory serialization. Three actual
PostgreSQL17.6 integration cases cover revision/reversion, equal clocks/cutoffs,
withdrawal, rollback/failed promotion, concurrent retry, wrong root, Parquet,
SQLite→PostgreSQL replay and identity-verified failed-replay cleanup. No retained
production database was provisioned.
Final verification with all PostgreSQL integrations enabled is **430 passed**;
lint, format, documentation links and package builds pass.
On 2026-11-03 the user required PostgreSQL and Databricks compatibility too.
SEC T19 and threshold T20 are implemented and verified on disposable
PostgreSQL17.6; SEC T21 has actual local Delta evidence. T22 now passes local
engine verification; T17/G2 is closed for the attested bounded scope. Pin exact numeric text, checked
decimal ranges and UTC/date types before storage; never coerce FTD balances
to floats/int64. See [the platform contract](../../specs/spec011/data_contract.md#9-storage-and-platform-compatibility).
T18 is complete: config foundation is implemented in
[`config/sec_fails_to_deliver/`](../../config/sec_fails_to_deliver/README.md):
strict loader, `validate-config`, config-based local `inspect` and a semantic
storage fingerprint. The user selected PostgreSQL by default and Databricks
disabled until configured. Connection settings in the example are illustrative;
do not reuse AAII credentials. Both source packages now own storage schemas and
warehouse Protocols. Exact codecs pass actual SQLite/Parquet round trips,
native PostgreSQL bindings, configurable decimal limits and Spark schema tests.
The SEC parser preserves original numeric tokens. All117,025 approved September
observations pass numeric/date preflight; ignored report:
`data/sec_ftd/storage-types-202609.json`. T04 also imports all 117,025 facts
into isolated `data/sec_fails_to_deliver/t04-verification`, with ignored config
`config/sec_fails_to_deliver/t04-verification.local.yml`. Reopen, exact trailer
totals, all three Bronze captures and an unchanged repeat (zero new facts) pass.
First-seen is actual November3 acquisition completion; population coverage
remains PARTIAL/NOT_CERTIFIED. Full suite **316 passed, 2 existing opt-in
PostgreSQL skips**; Ruff, changed-file format and sdist/wheel build pass.
Evidence: `data/sec_ftd/t04-verification.json` and
[the local runbook](../deployment/sec_ftd_runbook.md). PostgreSQL remains the
operational default and has no SQLite fallback. SEC Delta is implemented; T22
threshold parity is verified; T17/G2 is now accepted for the bounded scope. Interrupted
STARTED captures remain visible; do not recreate a missing/mismatched bound store or claim automatic replay.
T05 extends that checkpoint: **346 passed, 2 skipped**; a fourth unchanged
capture leaves 117,025 fact versions, four audits and PARTIAL real coverage.
Receipt2 archives optional reviewed completeness evidence and reads legacy
receipt1. Corrections/reversions, cutoff queries and evidence-gated withdrawals
are implemented. Ignored evidence: `data/sec_ftd/t05-verification.json`.
Preserve unknown publication/retrieval clocks and actual ingestion
first-seen. Inputs/report stay ignored in `data/sec_ftd/`; commands, hashes and
coverage limits are in the [source checkpoint](../../specs/spec011/source_review.md).
The documentary source matrix and selected first partitions are recorded.
Each numbered directory owns its
`README.md`, `data_contract.md`, `plan.md` and `todo.md`. The
[program roadmap](../securities_finance/roadmap.md) tracks delivery gates and
the [common contract](../securities_finance/contract.md) supplies lineage,
knowledge-clock, revision/removal, replay, export and manual-operation rules.
The SEC source package contains parser/config/inspection, SQLite/PostgreSQL
ingestion/Gold, replay, Parquet, research export and Delta publication. The
threshold package contains independent Nasdaq/NYSE acquisition/parsing,
SQLite/PostgreSQL history, replay, episodes, research export and stopped Dagster
definitions. The other four source packages are absent. Threshold Delta is
verified; final bounded source-evidence/use acceptance is recorded in T17. Do not claim
source access, historic coverage or consumer features from fixture tests.
CFTC, Cboe, Nasdaq breadth, OCC, OFR and other
existing candidates remain queued behind this user-selected sequence.

**Current stopping point:** AAII's local completion scope under Spec 003 is
implemented on `feature/pipeline-completion`: offline XLS/Dagster integration,
weekly bounds/retries/status, historical backfill, backups/restore and retention.
Read [the AAII checkpoint](aaii_checkpoint.md) for evidence and operating limits.
The user selected CFTC on a separate subsequent branch and its provider contract
is now recorded in Spec 006. NAAIM Exposure Index has a local delayed-public
research slice in Spec 007. Recurring AAII permission, production orchestration/alerts
and live Databricks verification remain open.

On 2026-11-01/02, the user confirmed NAAIM daily automated pulls, 365-day
retention and the attributed local research-report/display scope. A local
read-only health check and source-owned research export are implemented. The
10:00 America/New_York schedule is now **stopped** by the 2026-11-03 pause;
manual local operation remains the chosen service model. The LaunchAgent
template is documented but not installed. NAAIM must not be resumed as part of
the new securities-finance program; broader/public/current-data scope is separate.

**New-source discovery queue:** The user added three separate potential
pipelines on 2026-11-01: Cboe published daily put/call ratios (Spec 009),
Nasdaq Trader daily advances/declines/unchanged breadth counts (Spec 010), and
OCC filtered options put/call volumes (Spec 008). Their provisional discovery
order was **Cboe → Nasdaq → OCC** and is now deferred behind Specs011–015.
For each, the eventual next delivery is a reviewed
provider/access/schema contract and invented-fixture plan—not a live connector,
bulk history, schedule or product output. This queue does not displace the
NAAIM pause or remove the reviewed CFTC contract.

The user subsequently authorized pipeline-owned source folders and a master
pipeline document. AAII now lives under `src/market_data_pipeline/pipelines/aaii/`; common
file/YAML helpers are under `shared/`. Existing root CLI/Dagster entrypoints
forward to AAII. Every future pipeline must use its own subpackage under
`src/market_data_pipeline/pipelines/`. Read [the master pipeline register](../pipelines.md) and
[import migration guide](../development/pipeline_layout.md) before adding a source.
The register includes the tracked FX/web-traffic specifications. FX initial scope
is accepted; the [completed overlap/gap review](../reviews/spec004_macro_medallion/README.md)
confirms all nine ECB FX currencies already exist in MacroMedallion. Keep ingestion
owned there and prioritize temporal correctness, exact values/metadata and FX Gold
outputs. No local FX connector is implemented. Web-traffic source selection
remains draft. Spec 007 implements only NAAIM's permission-gated, delayed
public-research slice and attributed local QuantMeridian artifact; broader
subscription/API/public distribution remains separately scoped and NAAIM is paused.

The workflow library is now a complete local snapshot at `agents/agent-skills/`,
pinned by `agents/agent-skills.lock.json` to revision
`f63ec56a3cc936408d792956ae583c3c96a825bd`. It replaces the old submodule;
normal use and checksum verification require no network refresh.

The user also authorized a configurable local QuantSmith guidance reference.
`agents/README.md` is the library discovery/routing document; root `AGENTS.md`
directs agents to both libraries. `agents/quantsmith.reference.json` records
revision `41c56458f476a6c32fa922f7b8c70bb92e4fd21e` and checksums for 61
adopted guidance files. Verify with `scripts/verify_quantsmith.py`; the path
can be overridden with `MARKET_MEDALLION_QUANTSMITH_PATH`. The external checkout
has unrelated drafts; those remain untouched and outside the guidance pin.
Relevant QuantSmith roles should inform new pipeline work while preserving this
repository's source contracts and captured-first-seen/revision semantics.

The user requested a sister repository named
`additional-market-data-pipelines`, beside `fred-bronze-to-gold-pipeline`.
They selected positioning and market structure as the main spec, requested the
same general repository format, and retained disclosures/insider activity and a
broader alternative-data mix for later.

Completed: independent repository scaffold and original design, plus the first
AAII slice under Spec 002. The implementation has a strict local CSV manifest,
immutable Bronze, observed Silver revisions, Gold/as-of features, audit,
SQLite/PostgreSQL persistence, typed Parquet snapshots, replay, CLI, and Dagster
asset/job/stopped schedule. A Databricks publisher and notebook are implemented
but not live-tested in a workspace. A bounded official AAII XLS load is now
verified in persistent local PostgreSQL; no recurring download or cloud deployment is active.

The user also requested that every additional source discussed be retained in
the handoff and roadmap. The [master roadmap](../roadmap.md) is the canonical
source backlog, with official references, proposed access methods, research
uses, limitations, and stable backlog IDs for all 14 additions.

## Retained source inventory

Current sequence: AAII is implemented locally; CFTC has a provider contract;
NAAIM Exposure Index has a manual-only local delayed-research slice. The remaining
Spec 001 sources (CFTC positioning → FINRA short-sale volume → OFR Short-term
Funding Monitor) remain planned, as does SEC fails-to-deliver. See the
[source catalog](../catalog/README.md) for those original four sources.

Additional positioning and market-structure candidates:

- `nyfed-primary-dealers`: NY Fed Primary Dealer Statistics.
- `ofr-hedge-fund-monitor`: OFR Hedge Fund Monitor, distinct from STFM.
- `finra-otc-transparency`: FINRA ATS/non-ATS activity, distinct from short-sale
  volume.
- `sec-nmfp`: SEC money-market-fund portfolio holdings.
- `dtcc-public-swaps`: DTCC public swap/security-based-swap dissemination.
- `sec-midas`: SEC Market Structure Analytics / MIDAS published datasets.
- `aaii-investor-sentiment`: first implemented local CSV slice for weekly bullish,
  neutral, and bearish shares. The current official XLS layout and bounded live
  load are verified; recurring entitlement, membership requirements, and reuse
  still require review. Fixtures are synthetic; no official
  public API or free full-history entitlement has been verified.

Later company/holdings candidates:

- `sec-nport`: SEC fund portfolio holdings, derivatives, and securities lending.
- `fdic-bankfind`: FDIC bank financials, deposits, branches, and history.

Later alternative-data candidates:

- `usda-mymarketnews`: USDA agricultural reports and prices.
- `stb-rail-service`: Surface Transportation Board rail performance.
- `epa-clean-air-markets`: EPA plant emissions and operating data.
- `usace-corps-locks`: USACE vessel movements, lockage times, and delays.
- `usaspending`: Federal awards, recipients, and award transactions.

Company insider filings and filing-event metadata also remain future themes.
The other additions are a research backlog; connector access and functionality
have not been validated by live extraction. All 14 IDs remain in the roadmap.

Additional options and breadth candidates, each with its own numbered source
contract and no connector:

- `cboe-published-put-call-ratios`: [Spec 009](../../specs/spec009/README.md),
  first discovery priority; public daily labelled ratios, with terms/date/history
  contract still to verify.
- `nasdaq-daily-market-breadth`: [Spec 010](../../specs/spec010/README.md),
  second; 2026 advances/declines/unchanged fields observed, with history/universe
  contract still to verify.
- `occ-options-volume-query`: [Spec 008](../../specs/spec008/README.md), third;
  documented query parameters, with CSV schema/result completeness/terms still
  to verify.

## NAAIM delayed-feed presentation

On 2026-11-01 the user confirmed continuing with the public feed's three-month
lag. Gold latest, capture/health CLI responses and Dagster materialization
metadata now identify it as **NAAIM Exposure Index — 3-month-delayed public
data**, with `provider_delay_months: 3` and a human-readable notice. Observation
dates remain separate from capture freshness. Daily capture and 365-day
retention continue within the existing internal-research scope.

## Next work

Preserve the NAAIM pause and all disabled acquisition/schedule defaults. Spec011
T17 and Spec012 T01–T04 are merged. FOMC T01–T06 and the bounded 1990–1996
batches are accepted locally and PR #14 is merged. The current deployment slice
is the verified Dagster job on `feat/fomc-dagster-job`; see the current pickup.
The next historical operation is bounded 1997–1998 through the script or job. Read the current pickup above and Spec017 tasks.
When FINRA resumes, its next task is SSV-T05 immutable raw/rejected-capture
archiving and redacted lineage receipts. G0 and parser
Checkpoint A are ready for this scope; local publication and G1/G2 remain open.
Read Spec012's README, data contract, plan, tasks, API contract and source review
before further implementation.
Spec011's selected source conformance and A01–A15
backend/recovery evidence are complete; wider source coverage, recurring
operation, Databricks workspace activation, public distribution and the optional
joined projection remain outside this accepted delivery.

Verify the repository-local workflow library before engineering. QuantSmith's
external checkout still differs from its pin; review that drift separately and
do not silently refresh it or treat unverified guidance as checked evidence.

The T02 September sample reconciliation is complete. Older recommendations below
are historical context; Specs011→012→013→014→015 govern the requested next builds.
The documentation branch is `docs/securities-finance-program` (planning commit
`1b2e73b`); the
review branch is `feat/spec011-sec-ftd-parser`. No schedule has been enabled;
checked-in acquisition settings remain false.

Current contracts: Specs 002 and 003, with plan/tasks under `tasks/`. Run the README demo
and use `docs/deployment/aaii_runbook.md` for PostgreSQL, Dagster, Parquet, replay,
and Delta publishing. Local tests cover validation, revisions/reversion, as-of
changes, raw retention, replay, CLI, and Dagster. PostgreSQL has a real opt-in
test; use a dedicated empty test database. `origin/main` is configured for this
repository; the user requested a commit/push series at closeout. No cloud
deployment or recurring download is active.

Runtime YAML controls PostgreSQL host/port/database/login, role/schema, SSL,
timeout and environment-only passwords. Optional operations settings control
weekly overlap, age threshold, HTTP attempts and the scheduled-access gate.
The original official XLS download and four-date PostgreSQL load were preserved.
An explicit offline historical backfill now holds 2,046 valid reported dates,
1987-07-24 through 2026-10-22. Three invalid rows remain quarantined with partial
audit status. The current data/backup evidence is in ignored
`data/aaii-live/completion-verification.json`. Same-payload rerun added zero
versions; verified backup/restore and replay reproduce Silver/Gold exactly.

The persistent service is unchanged: localhost 55438, database
`additional_market_data`, schema `aaii`, effective role `aaii_writer`, Compose
project `additional-market-data-live`. Settings are ignored `config/config.yaml`
and `.env`. No new provider request or recurring schedule was enabled.

Next source: AAII merged through PR #2. CFTC TFF futures-only has a verified
provider contract in [Spec 006](../../specs/spec006/README.md), but no connector.
The user selected NAAIM's delayed public research capability on
`spec007-naaim-exposure`; [Spec 007](../../specs/spec007/README.md) records its
weekly methodology and the explicit live-permission boundary. Preserve
provider-specific grain. Its local Bronze/Silver/delayed-latest slice, one
bounded manual smoke request, health check and attributed local research export
are verified. NAAIM is paused; wider Program Partner/API/public use remains
separate. The securities-finance sequence above governs the next source build.
Next AAII operational work: establish recurring acquisition permission and reuse
terms before scheduling; deploy durable workers, external monitoring/alerts and
off-machine backups as appropriate. Live Delta requires a selected workspace.
Mage/Airflow wrappers remain optional; Dagster is the working orchestrator.

The earlier sequence, NY Fed Primary Dealer Statistics → SEC N-MFP →
FINRA ATS/non-ATS → OFR Hedge Fund Monitor, is superseded for next work by the
five-stage program. Keep DTCC
and MIDAS queued for later evaluation and retain all original source IDs.

Use the roadmap's promotion checklist before implementing each candidate:
verify access/terms, coverage and schema, publication/revision semantics, then
capture fixtures and specify acceptance criteria. Preserve provider-specific
grains and original availability timestamps. Update this handoff and the
roadmap when status or priorities change so the same inventory stays visible.
