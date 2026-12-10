# Master pipeline register

Completed December9 user-directed SSV-T20: **10 million active publication-history
rows**, with unchanged2m/1GiB per-generation limits. [Verified retention](../specs/spec012/t20_acceptance.md)
keeps current plus predecessor and archives older eligible legacy snapshots before
removing active copies. The first cleanup removed9 files/15,845,719 bytes and88,082
redundant frozen rows;1,110,271 active frozen rows remain. Historical archive reads,
raw/source/revision/audit fingerprints and current pointer are verified. No source
acquisition, daily-layout adoption or automation activation occurred.

Completed SSV-T19 immutable daily partition publication on
`feat/finra-immutable-daily-partitions`: [acceptance](../specs/spec012/t19_acceptance.md)
records source/isolated-wheel/native conformance, exact legacy/daily/archive reads,
unchanged object reuse, recovery and preserved raw/audit history. Two fresh final
reviewers completed all72 required inputs; current and affected prior evidence
bindings verify. Full2754 passes/92 optional skips and50 final Dagster-doc checks
pass. The operative root retains its selected layout; per-generation2m/1GiB and
all automation/source holds remain. **Next engineering: Spec013 OTC-T11 archived
replay after T10 acceptance.** FINRA source refresh and operative daily adoption remain separate.

Completed user-directed FINRA extension: SSV-T17/T18 on `manual_jobs_2026_12_04`,
source `5a71889`, backfilled November 10–December 3 across three TRFs. Including unchanged November 9:
18 dates /54 partitions /466,514 observations, with exact raw/native/Parquet parity.
[Acceptance and finite next boundary](../specs/spec012/backfill_acceptance.md)
records the verified publication and UNKNOWN API timing. Further full-history
publications faced a catalog-growth boundary at that checkpoint, superseded by
SSV-T20 above; per-generation limits remain. No recurring activation or
broader API profile is admitted.

Updated: 2026-12-09, America/New_York.

**Current cross-pipeline status:** [Spec019 PostgreSQL primary consolidation](../specs/spec019/acceptance.md)
is complete for all eight existing pipelines. Retained histories share
`additional_market_data`; OTC has an empty native primary and NAAIM remains paused.
The [warehouse register](deployment/postgres_warehouses.md) owns actual schemas,
roles and config paths. Spec013 OTC-T08 clock work passed full CI verification;
T09 exact scoped Gold and T10 typed snapshots are implemented offline on the
current branch; OTC-T11 archived replay is next. ICI remains gated on permission evidence.

**Additional exports:** [Spec022](../specs/spec022/README.md) adds independently
configured automatic directory copies for all eight implemented pipelines on
`feat/otc-complete-population-features`. Parquet is the default; CSV/JSONL and
multiple destinations are supported. [Setup](development/additional_exports.md)
records the exact native success boundaries and failure behavior. All examples
remain disabled; no operative source, database or automation setting is changed.

**December9 manual refresh:** [verified execution](operations/manual_jobs_2026-12-09.md)
records54 successful Nasdaq/NYSE catch-up partitions throughDec8, SEC native
facts throughOct14, a healthy FOMC2025–2026 refresh, healthy unchanged AAII and a
valid Presidential offline rebuild. Newer SEC archives are blocked by official
URL-path compatibility; FINRA was held at its then-current aggregate
publication-health limit, subsequently raised by SSV-T20 above.
One-off selections were derived dynamically; persistent SEC/Reg SHO discovery
remains future work. Source holds and automation states were preserved.

This is the master index for **pipeline ownership, implementation status and
next work**. It tracks all concrete pipelines/candidates currently recorded in
this repository. The [research roadmap](roadmap.md) retains source-selection
rationale, access reviews and the original 14-addition inventory. Numbered specs
define contracts; [handoffs](handoffs/project_bootstrap.md) record pickup details.
A draft spec or proposed package name does not mean a connector exists.
For highest priorities, current work, last verified commits/PRs and the next
bounded task, start at the [master handoff's current panel](handoffs/project_bootstrap.md#agent-start-here).
FINRA T13 merged in [PR #26](https://github.com/thatquantguy44/market-medallion/pull/26)
as `c53b1e2`; T14–T16 are implemented and locally accepted on
`feat/finra-research-orchestration` in [PR #28](https://github.com/thatquantguy44/market-medallion/pull/28).
PR #28 is merged as `eaec327`; Spec013 OTC-T01–T07 are accepted offline
on `feat/finra-otc-contract-parser`. All six invented profiles have immutable
revision/removal history, complete replacement membership and explicit v1-to-v2
migration. [T07 acceptance](../specs/spec013/t07_revisions_acceptance.md) records
424 OTC / 2,251 full passes and source/wheel equivalence at T07. OTC-T08 clock
validation and focused offline smoke checks passed full CI on 2026-12-01;
real conformance remains pending.
See [Spec012 acceptance](../specs/spec012/acceptance.md).

The [Dagster master guide](../DAGSTER.md) is the
single canonical operational inventory.

[December 4 manual job execution](operations/manual_jobs_2026-12-04.md) records
six successful final Dagster runs against explicit admitted date/capture scopes,
with retained initial SEC/FOMC failures and exact run IDs. AAII is current through
the observed December 3 reported date; other historical selections remain
explicit. NAAIM stays paused and ICI/Presidential live remain gated. This observed
manual execution does not activate recurring automation.


## Current build sequence and status

The user-selected **1997–2026 FOMC backfill is accepted locally** on the same
merged [PR #18](https://github.com/thatquantguy44/market-medallion/pull/18): all 21 bounded
Dagster batches passed original/text/chunk, health, backup/restore, offline replay
and acknowledged Slack success gates. Final annual reconciliation confirms all
390 unique selected primary URLs are archived.
The **Q01–Q03 quality workflow is implemented** on `feat/fomc-text-quality` in
[PR #19](https://github.com/thatquantguy44/market-medallion/pull/19): deterministic
offline reporting, eight-case original-page review and an evidence-bound
remediation gate. [Closeout](../specs/spec017/quality_remediation_acceptance.md)
records the bounded no-native-fix outcome, unchanged archive and remaining
source/OCR/chart flags; no new derivative publication was required.
See [acceptance](../specs/spec017/1997_2026_acceptance.md) and
[handoff](handoffs/project_bootstrap.md).

Optional [per-pipeline Slack success/failure alerts](deployment/slack_alerts.md)
use separate pipeline YAML, explicit status flags and environment-only webhook
secrets. [DAGSTER.md](../DAGSTER.md#alert-sensors) owns the complete sensor/job
inventory, definition defaults and dated runtime observations. Alert configuration
does not authorize acquisition or resume NAAIM.

FOMC listed-reference coverage extends from **1990 through released 2026 minutes**
as of November 13. The archive has 1,081 captures,
522 text representations and 9,790 chunks
(8,270 eligible, 1,520 review-flagged).
All 172 baseline receipts/clocks and append-only rows are intact. No unacquired
inventory references remain; unavailable/not-listed claims and text/OCR review
remain explicit. Next FOMC work is extraction-quality review and deliberate
recent-year refresh for new releases/corrections. All schedules stay stopped;
FINRA T01–T16 are implemented and bounded delivery is locally accepted; NAAIM remains paused.

AAII local completion and package cleanup merged through PR #2. SEC FTD and
Reg SHO thresholds now satisfy Spec011 G2 for the bounded native-source
internal-research scope, with the permission attestation and exclusions in
[the acceptance record](../specs/spec011/acceptance.md). CFTC TFF futures-only has a reviewed provider
contract but no package or connector. NAAIM's delayed public research feed has
a local operational slice and a narrow, attributed current-vintage research
artifact for the separately owned QuantMeridian local consumer. The FX,
web-traffic, OCC, Cboe and Nasdaq drafts do not silently change the backlog.

The current user-selected build program is **Spec011 SEC FTD + Reg SHO →
Spec012 FINRA short volume → Spec013 FINRA OTC transparency → Spec014 SEC
N-PORT → Spec015 NY Fed primary dealers**. Full requirements/data contracts,
plans and source tasks live in the numbered specs; the
[program roadmap](securities_finance/roadmap.md) owns delivery gates. SEC FTD
now includes bounded exact-URL acquisition, health, stopped Dagster and a native
research exchange. The threshold package now implements independent Nasdaq/NYSE
parsers, versioned SQLite/PostgreSQL state, acquisition/operator commands, episodes,
export, stopped Dagster definitions and verified local Spark/Delta publication. FINRA short volume now has admission, schema/version and facility/date registry
checks, a pure receipt-bound JSON parser, exact quantity text readback and
per-observation ratios, plus immutable API-response Bronze and sanitized rejection
outcomes, audited local SQLite, observed revisions/removals and UTC/sequence
cutoffs through a configured CLI/script. T12 adds bounded admitted API acquisition
and verified page collection. T13 adds offline release-aware health and preserve-all
retention accounting; later source packages remain absent.
The former Cboe → Nasdaq breadth → OCC discovery
queue is retained but deferred behind this program. NAAIM remains paused.

| Pipeline ID | Purpose | Status | Package under `src/market_data_pipeline/pipelines/` | Contract / evidence | Next scoped work |
| --- | --- | --- | --- | --- | --- |
| `fomc-meeting-minutes` | Official FOMC minutes and action/policy predecessors from 1990 onward | T01–T06 and listed 1990–released-2026 references accepted as of November 13; 21 Dagster batches with health, immutability, restore/replay and Slack success verified; 1,081 captures, 522 text representations, 3,200 PDF pages, 9,790 chunks (8,270 eligible, 1,520 review); unavailable/not-listed and accuracy review remain explicit | [`fomc_meeting_minutes/`](../src/market_data_pipeline/pipelines/fomc_meeting_minutes/); [`scripts/run_fomc.sh`](../scripts/run_fomc.sh) | [Spec017](../specs/spec017/README.md), [acceptance](../specs/spec017/1997_2026_acceptance.md), [evidence](../specs/spec017/evidence/1997_2026_dagster_backfill.json), [runbook](deployment/fomc_runbook.md) | Q01–Q03 offline quality workflow implemented in [PR #19](https://github.com/thatquantguy44/market-medallion/pull/19); [eight-case review/no-native-fix closeout](../specs/spec017/quality_remediation_acceptance.md). Next: additional review, source reconciliation, explicit OCR policy and deliberate recent refreshes; schedules stopped. |
| `presidential-research-data` | Reviewed political-control and public equity-return research inputs for QuantMeridian PRES | Offline captures, review, observed versions, atomic frozen and fixture bundles, local PRES views, detached replay, health and backup/restore implemented; frozen donor parity verified locally; live acquisition remains blocked | [`presidential_research/`](../src/market_data_pipeline/pipelines/presidential_research/) (local, live sources blocked) | [Spec016](../specs/spec016/README.md), [integration plan](../specs/spec016/plan.md), [tasks](../specs/spec016/todo.md) | Provider refresh and schedule operation require separate source decisions. Schedule defaults stopped; see the [dated Dagster runtime check](../DAGSTER.md#current-local-state) for the latest observed instance state. |
| `aaii-investor-sentiment` | Weekly investor sentiment shares and bull/bear spread | Implemented locally; recurring acquisition gated | [`aaii/`](../src/market_data_pipeline/pipelines/aaii/) | [Spec 002](../specs/spec002/README.md), [Spec 003](../specs/spec003/README.md), [checkpoint](handoffs/aaii_checkpoint.md), [runbook](deployment/aaii_runbook.md) | Local completion merged; December 4 programmatic Dagster refresh is healthy: 2,052 reported dates through 2026-12-03. Establish recurring access and production operations before scheduling. |
| `naaim-exposure-public-delayed` | Three-month-delayed active-manager U.S. equity-market exposure for authorized research | Local Bronze/Silver/delayed-latest slice, manual smoke, health check, stopped-by-user daily Dagster schedule and versioned research export verified; each scheduled run retains 365 days; every output explicitly labels the 3-month provider delay | [`naaim_exposure_public_delayed/`](../src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/) | [Spec 007](../specs/spec007/README.md), [job register](deployment/dagster_jobs.md) | **Paused.** Do not capture or restart the schedule until the user resumes NAAIM. On resumption, automate export after a successful capture, then retain attribution/delay labels. Local native PostgreSQL primary migrated under Spec019; no public service is added. |
| `sec-fails-to-deliver` | Security-level reported outstanding settlement failures | T03–T07 immutable Bronze, SQLite persistence, revisions/withdrawals, cutoff Gold, deterministic replay and coherent typed Parquet implemented; T19 PostgreSQL17.6 parity and T21 Spark4.0.1/Delta4.0.1 parity verified; bounded exact-URL acquisition, no-request health, stopped Dagster and `sec-ftd-research/1` export implemented; real isolated snapshot has 117,025 facts/Gold rows | [`sec_fails_to_deliver/`](../src/market_data_pipeline/pipelines/sec_fails_to_deliver/) | [Spec011](../specs/spec011/README.md), [checkpoint](../specs/spec011/source_review.md), [config](../config/sec_fails_to_deliver/README.md), [runbook](deployment/sec_ftd_runbook.md) | Keep live acquisition/schedule and Databricks target disabled until explicitly configured. T17/G2 bounded delivery is complete and merged through PR #8; Spec012 remains the next securities-finance continuation after the selected FOMC work. Broader history and G3/G4 remain separate. |
| `reg-sho-thresholds` | Nasdaq/NYSE threshold membership and observed episodes | Independent Nasdaq/NYSE manifests/parsers, SQLite/PostgreSQL revisions/withdrawals/coverage and deterministic replay, exact-URL acquisition, health/plan/CLI, gap/censoring episodes, stopped Dagster and `reg-sho-thresholds-research/1` export implemented; PostgreSQL17.6 parity verified; NYSE public route/schema sample reconciled; T22 typed history/episode staging and coherent Delta generations verified on Spark4.0.1/Delta4.0.1 | [`reg_sho_thresholds/`](../src/market_data_pipeline/pipelines/reg_sho_thresholds/) | [Spec011](../specs/spec011/README.md), [config](../config/reg_sho_thresholds/README.md), [runbook](deployment/reg_sho_thresholds_runbook.md), [contract](../specs/spec011/data_contract.md) | T17/G2 complete for ten authentic NASDAQ/NYSE October26–30 files on operator-attested verbal permission; 408 rows and complete-empty evidence reconcile. Keep broader use, Databricks and recurring schedules separately gated. |
| `finra-short-sale-volume` | Facility-scoped short-sale flow and matched denominators | T01–T16 implemented; admitted Bronze/SQLite revisions/cutoffs plus a verified native PostgreSQL primary, scoped research, typed recoverable Parquet, replay, bounded two-pass acquisition, offline health/raw preserve-all retention plus verified generated-snapshot retirement, rights-admitted export and stopped Dagster | [`finra_short_sale_volume/`](../src/market_data_pipeline/pipelines/finra_short_sale_volume/); [`run_finra_short_sale_volume.sh`](../scripts/run_finra_short_sale_volume.sh) | [Spec012](../specs/spec012/README.md), [delivery acceptance](../specs/spec012/acceptance.md), [runbook](deployment/ssv_runbook.md) | G1/G2 accepted locally for all three TRFs on 2026-11-09:25,230 observations,12,355 research rows, exact source/replay parity. Branch `feat/finra-research-orchestration` has [completed local regression/equivalence review](../specs/spec012/branch_review.md), 756 FINRA tests, and is merged in [PR #28](https://github.com/thatquantguy44/market-medallion/pull/28) as `eaec327`. The subsequent [selected historical extension](../specs/spec012/backfill_acceptance.md) is accepted for November 9–December 3:18 dates/54 partitions/466,514 observations, with319 captures and verified generation66c5611f. SSV-T19 adds verified opt-in immutable daily publication; SSV-T20 adds a10m aggregate active-history allowance and backed-up snapshot retirement; per-generation2m/1GiB limits, broader history, G3 activation and G4 integration remain separate. Job/schedule/sensors default stopped; alert YAML disabled. ADF/consolidated/ORF/TXT excluded. Spec013 OTC-T01–T10 are implemented offline, including exact fixture Gold and typed snapshots; OTC-T11 archived replay is next. |
| `finra-otc-transparency` | Delayed ATS/non-ATS weekly security/participant activity | T01–T10 offline: six invented profiles, immutable Bronze/revisions, clocks, exact scoped Gold and explicit four-table typed snapshots with C07 recovery on SQLite/native sources; actual source conformance, replay and jobs pending | [`finra_otc_transparency/`](../src/market_data_pipeline/pipelines/finra_otc_transparency/) | [Spec013](../specs/spec013/README.md), [Checkpoint A](../specs/spec013/checkpoint_a.md), [source review](../specs/spec013/source_review.md) | T10 [acceptance](../specs/spec013/t10_acceptance.md) records exact typed round-trip, frozen crash recovery and source immutability; T09 [acceptance](../specs/spec013/t09_acceptance.md) retains arithmetic/cutoff/coverage evidence. Next OTC-T11 archived replay; T08 passed 2,381 tests and 117 optional skips in PR #33 CI; [T07 acceptance](../specs/spec013/t07_revisions_acceptance.md) closes fixture revision/removal/migration behavior across all six populations. All actual source coverage remains pending; no schedule is added. |
| `ici-weekly-etf-fund-flows` | ICI weekly estimated ETF net issuance and long-term mutual fund net new cash flow | T01 documentary review and pure admission guard implemented offline; source-owner permission, artifact/schema and history unverified; no acquisition | [`ici_weekly_flows/`](../src/market_data_pipeline/pipelines/ici_weekly_flows/) contains admission only | [Spec020](../specs/spec020/README.md), [source review](../specs/spec020/source_review.md), [tasks](../specs/spec020/todo.md) | Resolve rights and named source owner for each series before T02; OTC-T11 archived replay is the next source-build priority after T10 acceptance. |
| `sec-nport` | Public fund holdings, lending and collateral disclosures | Specified; connector absent; delivery4 | Proposed `sec_nport/`; absent | [Spec014](../specs/spec014/README.md) | After013: pin archive tables, filing hierarchy and actual public disclosure regime. |
| `nyfed-primary-dealers` | Aggregate dealer positions, transactions, financing and fails | Specified; connector absent; delivery5 | Proposed `nyfed_primary_dealers/`; absent | [Spec015](../specs/spec015/README.md) | After014: inventory overlap, select series/regime and pin units/suppression definitions. |
| `cboe-published-put-call-ratios` | Cboe-labelled daily total, index and equity put/call ratios | Draft provider contract; connector absent; deferred | Proposed `cboe_put_call_ratios/`; absent | [Spec 009](../specs/spec009/README.md) | First in deferred options/breadth discovery queue: verify terms/date/history then fixtures. |
| `nasdaq-daily-market-breadth` | Nasdaq Trader daily advances, declines and unchanged counts | Draft provider contract; connector absent; deferred | Proposed `nasdaq_daily_market_breadth/`; absent | [Spec 010](../specs/spec010/README.md) | Second in deferred options/breadth queue: verify year coverage, universe, terms and file stability; then fixtures. |
| `occ-options-volume-query` | Filtered OCC options put/call volume query results | Draft provider contract; connector absent; deferred | Proposed `occ_options_volume_query/`; absent | [Spec 008](../specs/spec008/README.md) | Third in deferred options/breadth queue: verify schema/completeness, terms/history limits and selected-population semantics; then fixtures. |
| `cftc-cot` | Trader positioning, starting with TFF futures-only | Provider contract drafted; connector absent | Proposed `cftc_tff/`; absent | [Spec 006](../specs/spec006/README.md), [Spec 001](../specs/spec001/README.md), [catalog](catalog/README.md#cftc) | Retain the reviewed TFF contract; begin fixtures and a source-owned vertical slice when reprioritized. |
| `ofr-stfm` | Short-term funding and repo measures | Planned | Proposed `ofr_stfm/`; absent | [Spec 001](../specs/spec001/README.md), [catalog](catalog/README.md#ofr) | Select series from metadata and verify provenance/units before implementation. |
| `ecb-fx-reference` | Daily official FX reference rates, ECB first | Existing MacroMedallion coverage confirmed; no local connector | Proposed `fx_reference_rates/`; absent and deferred | [Spec 004](../specs/spec004/README.md), [overlap/gap review](reviews/spec004_macro_medallion/README.md): all nine currencies already stored upstream | Keep ECB ingestion in MacroMedallion; prioritize captured revisions/as-of/replay, exact values/metadata, then FX Gold outputs there. |
| `company-web-traffic` | Company/competitor website visit estimates | Draft; acquisition source unresolved | Proposed `company_web_traffic/`; absent | [Spec 005](../specs/spec005/README.md) | Verify a suitable free source first; paid Similarweb is an optional later decision. |

The [specification index](../specs/README.md) records the FX/web contracts and
user decisions. These documentation additions do not implement either connector
or change the current build priority. Provider alternatives such as Bank of
Canada, BIS, Similarweb and DNS rankings are options within those drafts, not additional implemented
pipelines or interchangeable fallbacks.

## Remaining source candidates

All entries below are **research candidates with no code package or implemented
connector**. Promote one only after the roadmap's access/schema/timing review,
numbered spec and offline-fixture acceptance steps. These entries retain the
original IDs; their research detail remains in the linked roadmap sections.

| Pipeline ID | Dataset / purpose | Reference |
| --- | --- | --- |
| `ofr-hedge-fund-monitor` | Aggregate hedge-fund leverage, liquidity and financing | [Positioning backlog](roadmap.md#additional-positioning-and-market-structure-sources) |
| `sec-nmfp` | Money-market-fund portfolio holdings | [Positioning backlog](roadmap.md#additional-positioning-and-market-structure-sources) |
| `dtcc-public-swaps` | Public swap transaction dissemination | [Positioning backlog](roadmap.md#additional-positioning-and-market-structure-sources) |
| `sec-midas` | Published market-structure metrics and datasets | [Positioning backlog](roadmap.md#additional-positioning-and-market-structure-sources) |
| `fdic-bankfind` | Bank financials, branches and deposits | [Company/holdings backlog](roadmap.md#later-theme-company-disclosures-and-insider-activity) |
| `usda-mymarketnews` | Agricultural market reports and prices | [Alternative-data backlog](roadmap.md#later-theme-broader-free-alternative-data) |
| `stb-rail-service` | Rail service and freight congestion | [Alternative-data backlog](roadmap.md#later-theme-broader-free-alternative-data) |
| `epa-clean-air-markets` | Power-plant emissions and operating data | [Alternative-data backlog](roadmap.md#later-theme-broader-free-alternative-data) |
| `usace-corps-locks` | Inland-waterway vessel movements and delays | [Alternative-data backlog](roadmap.md#later-theme-broader-free-alternative-data) |
| `usaspending` | Federal awards and recipient exposure | [Alternative-data backlog](roadmap.md#later-theme-broader-free-alternative-data) |

SEC insider filings and filing-event metadata remain broader discovery themes;
no concrete new connector contract or package has been selected for them.

## AAII delivery and operations

| Capability | Current evidence / limitation |
| --- | --- |
| CSV and bounded official XLS | Implemented; exact bytes, selection, HTTP provenance and observed revisions retained |
| SQLite and PostgreSQL | Tested against both; local PostgreSQL on port 55438 holds 2,052 reported dates through 2026-12-03 after the December 4 manual Dagster refresh |
| Historical backfill | Implemented; three invalid rows explicitly quarantined; partial audit and quality report retained |
| Parquet | Committed typed snapshots, `current.json` publication and dry-run-first retention |
| Recovery | Owned-state/Bronze backup, empty-target restore and offline replay verified |
| Dagster | Pipeline-owned asset/job, local and live schedules; both schedules stopped |
| Freshness and retries | Configurable overlapping weekly bounds, bounded HTTP attempts and local health command |
| Databricks/Delta | Publisher/notebook implemented; live workspace behavior unverified |
| Production operations | Recurring acquisition rights, daemon/workers, external alerts and off-machine backup policy remain open |

No pipeline is represented as a deployed production service. Raw provider data,
local runtime config, passwords and backup packages remain outside Git.

AAII and NAAIM HTTP entrypoints now use configurable startup proxy/direct
selection, with one selected client reused for the run. Both CLI and Dagster
forward pipeline-owned settings; see [outbound HTTP](development/outbound_http.md).
SEC FTD and threshold live entrypoints use the same run-scoped routing; their
validation, health, plan, local-run and export commands make no requests.
Provider permissions, NAAIM's pause and all stopped schedule defaults still apply.

## Package ownership and maintenance

Every implemented pipeline gets its own Python subpackage immediately beneath
`src/market_data_pipeline/pipelines/`, using a valid snake_case name. New provider
packages must not be created directly under `src/market_data_pipeline/`. Each
pipeline owns its manifest contract, parsers, transforms, acquisition, tables,
publication, recovery, CLI and scheduler assets. Only provider-independent helpers belong in `shared/`.
See the [layout and import migration guide](development/pipeline_layout.md).

Update this register whenever a pipeline is added, scoped, implemented, deployed
or retired. Record the stable pipeline ID, actual package path, spec, verification,
operational status and next task. Keep dataset grain, date basis, access policy
and revisions source-specific. An absent package stays explicitly absent; avoid
placeholder connectors that make planned sources look implemented. Future
manifests/resources/fixtures remain source-scoped in their existing directories.

Spec019 OTC storage update: the [native PG primary contract](../specs/spec013/postgres_primary_contract.md)
is accepted with 50 actual PG checks. Operative OTC observations remain zero.

Spec019 presidential storage update: the [native PG primary](../specs/spec016/postgres_primary_contract.md)
preserves all 3,903 retained facts and the frozen publication; 16 actual PG checks pass.

Spec019 NAAIM storage update: [native PG primary](../specs/spec007/postgres_primary_contract.md)
preserves 131 delayed versions and all retained evidence. NAAIM remains paused.
