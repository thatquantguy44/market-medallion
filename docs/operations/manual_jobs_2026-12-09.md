# Dynamic manual Dagster refreshes — December 9, 2026

The user requested running eligible jobs after publishing all pending branch work,
then selected refreshes through December 9 and runtime-derived date windows.
Source commit `e8cafcc0570f16aee9d38153b0a8bb74c293d806` is verified on origin at
`feat/finra-immutable-daily-partitions`. No PR was created.

Actual persistent Dagster history records **62 attempts: 59 SUCCESS / 3 FAILURE**.
Final readback found no active/queued runs. FINRA was held before acquisition
because its next comparable publication exceeds the existing aggregate limit.

| Pipeline | Runtime selection | Result |
| --- | --- | --- |
| AAII | Existing 28-day overlap, calculated from the New York clock: Nov 11–Dec 9 | SUCCESS; 4 selected rows, 0 new revisions; 2052 versions through Dec 3; source/capture/publication health passes |
| SEC FTD | Official index plus retained Sep 30 coverage selected Sep second-half overlap, Oct first/second half and Nov first half | Corrected Sep overlap and Oct first half succeeded; 51410 new versions; 168435 total facts through Oct 14; remaining two archives blocked by old-path HTTP404 |
| Reg SHO thresholds | Last retained date Oct 30 through latest published Nasdaq date Dec 8, repeated for admitted Nasdaq/NASDAQ and NYSE/NYSE scopes | All 54 runs SUCCESS; 2214 source rows, 2135 new versions; selected coverage has33 COMPLETE / 21 COMPLETE_EMPTY, no missing/rejected planned partitions |
| FOMC | Built-in `mode: refresh`, `recent_years: true` resolved 2025–2026 | SUCCESS; 30 documents acquired, 32 data requests / 2 probes /9707528 bytes; one source not listed; archive health healthy |
| Presidential offline | Existing admitted captures, review and profile; no source-date substitution | SUCCESS; snapshot/capture inventory/review VALID; captures remain stale and study ends in 2023; expected end-year coverage NOT_ASSESSED |
| FINRA short volume | Read-only capacity preflight before another acquisition/publication | NOT_RUN:1198353 frozen rows +996925 comparable generation rows =2195278, above2000000 aggregate health ceiling |

## Dynamic selection and source limitations

Dates above are resolved results, not new permanent date constants. AAII used its
existing `weekly_window` helper. FOMC used the existing recent-years job mode.
SEC and threshold operational preparation read official index pages with the
run-scoped shared HTTP client, retained their raw bytes/receipts, inspected native
warehouse coverage, then generated exact bounded run configs. The threshold
calendar excludes weekends and reviewed full-day closures; Nov 27 remains eligible.
The operational bounds were at most 8 SEC archives / 64 threshold partitions and
90 calendar days. Provider parsing, HTTP gates and resource limits were unchanged.

SEC's [official index](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data)
listed Nov2026 first half as latest. Nasdaq's
[official threshold page](https://www.nasdaqtrader.com/Trader.aspx?id=RegSHOThreshold)
listed Dec 8 at selection time. No Dec 9 threshold file or unpublished SEC period
was invented. NYSE responses validated the exact requested date/market, including
complete-empty envelopes; this says nothing about other NYSE markets.

SEC/Reg SHO schedules still require explicit partition selectors in the existing
code. This operation's dynamic preparation does **not** deliver persistent source
discovery or change those schedules. A permanent refresh selector is a separate
bounded engineering change. Manual refresh permission does not activate recurring
acquisition.

## SEC failures, retained evidence and next repair

The initial generated second-half SEC manifest incorrectly began Sep 16. The
existing source contract and retained accepted partition use Sep 15–30. Offline
replay diagnosed `date outside requested partition`; the corrected run reused
those established bounds and succeeded. The original rejected Bronze capture,
manifest, audit and Dagster failure remain retained. Local first-attempt files
were copied to `attempts/sec-half-boundary/` before the one corrected retry.
No parser rule was relaxed. The successful Oct first-half selection is Oct 1–14.

The two remaining official archive links now use
`/files/data/fails-deliver-data/cnsfails202610b.zip` and
`/files/data/fails-deliver-data/cnsfails202611a.zip`. The current adapter admits
only the older `/files/data/other/fails-deliver-data/` route. The older route still
served Sep second half and Oct first half, but returned startup HTTP404 for both
newer archives. Those failures made no fact promotion. No allowlist, startup rule
or HTTP route was bypassed. Exact official-path compatibility, offline negative
URL tests and reviewed source discovery are the next separate repair before
retrying those archives. The accepted SEC captures remain coverage PARTIAL;
success does not certify complete population or expected-date coverage.

SEC's selected immutable snapshot `53730e0dc7f144bf91bb08e8c2f04400` passes the
source-owned current-publication verifier. Typed Parquet contains 168435 facts,
168435 Gold rows, 8 coverage records and 8 audits. Native fact range is
Sep1–Oct 14. Source-time publication remains unknown; new observations keep their
actual Dec 9 capture first-seen rather than a historical release estimate.

FINRA's current generation remains
`66c5611f-8148-4e74-b06b-01182266cc17`. Daily partition layout was not adopted,
no new source request was made, and no limit was raised. Finish T19 acceptance
and the separately documented aggregate health-capacity work before further
operative publication.

## Final verification and operating holds

All 54 selected threshold date/provider pairs were independently checked against
native selected coverage, with zero missing or invalid pairs. AAII's no-request
health passes. FOMC's job completed its own post-publication archive health and
pointer verification; 1522 review-flagged chunks remain explicit and no OCR/text
accuracy certification is implied. Presidential readback preserves stale capture
warnings and the2023 study limit.

The jobs used root-composed definitions and `execute_in_process` with the existing
persistent `.dagster/` instance. No UI or daemon was started. Stored NAAIM schedule
is STOPPED; the two FOMC alert sensors remain RUNNING in stored state. Other
stored automation state was not inferred. No automation status was changed and
no separate Slack delivery was requested or performed. NAAIM stays paused;
ICI and Presidential live remain gated; OTC has no job.

This is operational evidence, not a new implementation acceptance. The source
checkpoint's 2565 passing offline tests / 215 optional skips,125 focused passes,
Ruff, Dagster inventory and packaging checks are carried-forward source validation;
no new source change or broad regression rerun was needed for these operations.
SSV-T19's final review/native conformance remains pending.

Raw indexes, private configs/contact headers, logs, immutable provider payloads,
readbacks and per-run JSON results remain ignored under
`data/operations/manual-refresh-2026-12-09/` or the pipeline-owned durable roots.
No credentials, provider rows or runtime configuration are published in this report.

## Persistent Dagster run IDs

| Selection | Status | Run ID |
| --- | --- | --- |
| AAII | SUCCESS | `75df009d-728d-404c-ac2d-41d8b4632d6e` |
| FOMC recent years | SUCCESS | `afb1a014-ed89-425a-85c6-576b5e7b7973` |
| Presidential offline | SUCCESS | `06e01a60-75da-4b83-afd1-2988bcda6395` |
| SEC Sep second half initial invalid bounds | FAILURE | `6deb88f7-10e6-4f2f-bdd9-c2505507b6bc` |
| sec_202609b | SUCCESS | `b01c08ce-409e-4ac7-8b47-41bb00c50d92` |
| sec_202610a | SUCCESS | `8c9f542a-5d4d-4f5e-ba3d-2694c8ae4301` |
| sec_202610b | FAILURE | `5fe52c00-cc5d-4c77-9876-cae0633b4c9e` |
| sec_202611a | FAILURE | `8a4bcf48-a2e8-4247-b6a2-70c2f273c5ad` |
| nasdaq_20261030 | SUCCESS | `a94fd2d4-5e56-4182-befe-5390eebef9fb` |
| nasdaq_20261102 | SUCCESS | `eec486b2-2d7e-4601-b245-7710f1cc9e2c` |
| nasdaq_20261103 | SUCCESS | `f9bf1cad-65b2-431e-9814-317f7a589067` |
| nasdaq_20261104 | SUCCESS | `22fe333d-4f73-43c9-a632-a6c421b5610f` |
| nasdaq_20261105 | SUCCESS | `c9522576-32b4-456c-a31f-dcd14a4531de` |
| nasdaq_20261106 | SUCCESS | `6c601b47-afc8-4297-8cb3-4e75083a1c75` |
| nasdaq_20261109 | SUCCESS | `fe28c749-7945-40e6-a999-1b5d8f6ed940` |
| nasdaq_20261110 | SUCCESS | `219afe98-1131-44c4-bf13-59f52f7ed772` |
| nasdaq_20261111 | SUCCESS | `8852cfb0-a454-4916-baf0-18bd5b690bf0` |
| nasdaq_20261112 | SUCCESS | `95d6f958-5bcd-4ea1-a605-26af63d5b8cd` |
| nasdaq_20261113 | SUCCESS | `bfa6856f-24a6-449b-a0e0-0fc6d7951fae` |
| nasdaq_20261116 | SUCCESS | `d0d4e5d6-19ad-4f72-856f-c81f69547ba4` |
| nasdaq_20261117 | SUCCESS | `08ca9ef6-92ce-4e42-9978-dfda94a677ec` |
| nasdaq_20261118 | SUCCESS | `262bf345-4229-4cda-b959-c7d7e12f303a` |
| nasdaq_20261119 | SUCCESS | `82de7d9d-16ae-40d6-84b6-fc1ab9d26e2c` |
| nasdaq_20261120 | SUCCESS | `98edf664-2c43-46e7-824c-ce6bb53e30c5` |
| nasdaq_20261123 | SUCCESS | `54877c86-a5d4-4dfd-8544-8962404e47c7` |
| nasdaq_20261124 | SUCCESS | `08b1767a-466c-441d-a71b-0f145a90c53b` |
| nasdaq_20261125 | SUCCESS | `9ce70afa-02fd-44d3-ab91-67c992d3fad4` |
| nasdaq_20261127 | SUCCESS | `4f2e8970-f627-42e8-a458-046ee40c67b3` |
| nasdaq_20261130 | SUCCESS | `ac6dbda7-8e4d-4fa6-87e1-52d9b0479b17` |
| nasdaq_20261201 | SUCCESS | `70c17248-e203-43af-a203-66c9e3a564cd` |
| nasdaq_20261202 | SUCCESS | `1ee54ab0-6819-4e48-a209-302ceb32507f` |
| nasdaq_20261203 | SUCCESS | `2cc5ff30-4755-4bef-b165-33310218fe1a` |
| nasdaq_20261204 | SUCCESS | `f42959ae-64ff-4f43-bc36-21ffb9a0d778` |
| nasdaq_20261207 | SUCCESS | `b935e8f0-ba8c-40c5-9015-fde9665aad54` |
| nasdaq_20261208 | SUCCESS | `00fac4cc-5e48-4bf5-9c0a-792aeca548f7` |
| nyse_20261030 | SUCCESS | `e51cef16-b392-4506-97a3-c9f8fb8f89fa` |
| nyse_20261102 | SUCCESS | `cc2a1b93-2553-4b39-9a83-d4db71594504` |
| nyse_20261103 | SUCCESS | `24269538-fe35-49ed-802e-3a2f1c0f68ca` |
| nyse_20261104 | SUCCESS | `625dc9fc-d574-473c-85ce-9e5dfacbac41` |
| nyse_20261105 | SUCCESS | `4d29eea8-6098-463a-b9ab-883dc0f48b48` |
| nyse_20261106 | SUCCESS | `837ff370-de8e-44a3-ac61-046c00a3c99b` |
| nyse_20261109 | SUCCESS | `b6f476aa-e7bb-4c3b-9fc3-a3cee37f64f1` |
| nyse_20261110 | SUCCESS | `7b67c7fa-62ca-48c4-89dc-9fa8a9d51aa5` |
| nyse_20261111 | SUCCESS | `7e79f4a8-838e-44be-8e00-181d2c3c6a18` |
| nyse_20261112 | SUCCESS | `9305a927-86ce-4cf8-a1c7-e3bb90981131` |
| nyse_20261113 | SUCCESS | `a3ffa532-239e-4566-984c-65bdd790d37c` |
| nyse_20261116 | SUCCESS | `4a9b152b-f251-47de-b9a1-ac8d26193e83` |
| nyse_20261117 | SUCCESS | `55168aff-91e7-4817-a9df-f110cc6785f1` |
| nyse_20261118 | SUCCESS | `467deacd-bd6b-42c7-a55b-f0809c42fb7f` |
| nyse_20261119 | SUCCESS | `8d191ef2-ca0d-448a-8bda-03447cbe38a9` |
| nyse_20261120 | SUCCESS | `49270f6f-ea67-4872-837f-77e88f68a921` |
| nyse_20261123 | SUCCESS | `b66a0280-cad0-4fe5-8e03-8695ed85a8d7` |
| nyse_20261124 | SUCCESS | `a2614840-4d9c-4963-9cd8-c0d8f05b1a22` |
| nyse_20261125 | SUCCESS | `8c17b52d-0638-4757-95af-dae4ef3bd2e1` |
| nyse_20261127 | SUCCESS | `2d9073d3-df87-4988-861d-747ac4600006` |
| nyse_20261130 | SUCCESS | `a71cd3ee-2059-4223-a318-214a38833d7c` |
| nyse_20261201 | SUCCESS | `c07a0c68-7cbd-4323-bd38-161da0687c20` |
| nyse_20261202 | SUCCESS | `e6c84d03-d95e-4212-b855-6c28c620b7a5` |
| nyse_20261203 | SUCCESS | `0fbcb686-9541-49e0-bc1a-b2f78971eb7f` |
| nyse_20261204 | SUCCESS | `d8d9ee6d-904f-4001-8b18-069f4a008a3a` |
| nyse_20261207 | SUCCESS | `44228454-2b9c-481d-b299-03d54b7cbce5` |
| nyse_20261208 | SUCCESS | `69659ad9-c4eb-4ba2-b417-05aa811e0d27` |
