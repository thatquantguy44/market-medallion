# Manual Dagster job runs — 2026-12-04

Observed result: **6/6 requested manual job paths succeeded** on branch
`feat/otc-complete-population-features`, source commit
`cce1888593d1dc4e52dbe7ce85759aff87fc11cc`.

The user requested programmatic execution of the six previously listed manual
job paths. These are actual runs against this project’s retained/native state.
Historical date bounds below are deliberate; they do not certify current provider
freshness outside those selections. The [Dagster master](../../DAGSTER.md) remains
the canonical job/schedule/sensor inventory.

| Pipeline | Job | Selected scope | Final result |
| --- | --- | --- | --- |
| AAII | `aaii_sentiment_job` | Reported dates 2026-11-06–2026-12-04 | **SUCCESS** — 4 rows; 4 new versions; 2052 total versions through 2026-12-03 |
| SEC fails-to-deliver | `sec_fails_to_deliver_job` | September 2026, second half | **SUCCESS** — 66693 rows; 0 new versions; coverage remains PARTIAL |
| Reg SHO thresholds | `reg_sho_threshold_list_job` | NASDAQ 2026-10-30 | **SUCCESS** — 79 rows; 0 new versions; COMPLETE coverage |
| FINRA short-sale volume | `finra_short_sale_volume_job` | 2026-11-09; all three admitted TRFs | **SUCCESS** — 3 complete partitions; 25230 Gold / 12355 research rows; PUBLISHED |
| FOMC | `fomc_meeting_minutes_job` | 2026-only backfill | **SUCCESS** — Native status completed; 4 requests; 830114 bytes; 14 selected documents; error=None |
| Presidential offline rebuild | `presidential_rebuild_job` | Existing admitted captures and reviewed controls | **SUCCESS** — Snapshot VALID; review VALID; historical coverage through 2023 |

## Persistent run records

Runs were executed with the root-composed job’s `execute_in_process`, existing
project `.env` credentials and `DagsterInstance.get()` using the existing
`.dagster/` instance. The UI was unavailable; no webserver/daemon was started.
Run IDs are retained in local Dagster history and can be viewed in **Runs** at
<http://127.0.0.1:3030> when its UI is running.

| Job | Final Dagster run ID |
| --- | --- |
| `aaii_sentiment_job` | `45013158-0120-4c2d-a683-c9db950c19b1` |
| `sec_fails_to_deliver_job` | `f6dc3f72-c41e-4a45-a60a-a6cac65544e0` |
| `reg_sho_threshold_list_job` | `75f6d48d-3283-4c59-9b33-92f91dd68776` |
| `finra_short_sale_volume_job` | `4caab39b-9ba1-4714-92d0-3cd43a5d6187` |
| `fomc_meeting_minutes_job` | `5848a114-a394-478e-ae80-f4e288ef771d` |
| `presidential_rebuild_job` | `75ffb2fd-8caf-4aaf-a129-4404eaa51172` |

## Retained attempts and operating limits

- SEC first attempt `6eb716d1-dff2-428c-9cfc-2212667e8955` failed HTTP startup
  with 403 before ingestion. A single retry used the contact address explicitly
  supplied by the user in the declared bot User-Agent and succeeded. The contact
  address is confined to ignored local run settings. The exact ZIP was checked
  against the [official SEC FTD page](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data);
  [SEC automated-download guidance](https://www.sec.gov/about/webmaster-frequently-asked-questions)
  describes declared request headers. The successful file’s PARTIAL coverage
  label is retained; job success does not turn it into complete coverage.
- FOMC first attempt `8be09270-5082-4099-b6de-d31f27adcd86`, native operation
  `5033a445-e8db-4535-b341-a957af2e9ca0`, exhausted its 600-second elapsed
  budget during local archive verification before probes/data requests. Native
  status was partial/elapsed_budget; all three catalog pointers were unchanged.
  One retry keeps the same 2026 scope and all request/byte/document/access bounds,
  with an ignored one-off operations YAML raising only elapsed time to 1,800 seconds.
  Final native operation: `4ea29a9f-ed76-4aa8-95ff-4cd7e3ebea29`; status `completed`.
- FINRA used the existing admitted API terms/config and three-TRF scope. Its
  manual live environment gate existed only in the child process; scheduled gates
  remain unchanged. Full no-HTTP readback required explicit finite aggregate
  health budgets matching the retained parser profiles and cumulative history
  (1,000,000 rows / 1 GiB total ceiling, 30,000,000 bytes per input). Current
  publication is `PUBLISHED` with no pending generation.
  Overall release-aware health is `UNKNOWN`; provider API release timing remains unknown.
- AAII no-request health passes, with preserved reported-date and capture clocks.
- Presidential rebuilt only the selected retained real-source captures/review.
  Snapshot, capture inventory and review readback are valid. Expected end-year
  coverage was not independently assessed; the retained study ends in 2023.
- NAAIM remains paused; Presidential live and ICI remain gated. OTC has no job.
  No schedule, sensor, daemon, alert delivery, recurring acquisition gate or
  permanent local access setting was activated. Existing native publications,
  failed attempt evidence and immutable histories are preserved.

## Local evidence and pickup

Safe run results/configs and readback are retained under ignored
`data/operations/manual-jobs-2026-12-04/`; earlier failed attempts are retained
in its `attempts/` directory. Provider payloads, private configs and credentials
are not part of this documentation change.

These are operational runs, with no implementation change. The previous 2,512
full / 90 additional-export test passes are carried-forward implementation
evidence, not a newly executed regression suite for this operation. The canonical
next implementation remains OTC-T10, subject to separate bounded work.

## Subsequent FINRA coverage check — December 4

A read-only primary/snapshot audit confirms that current partitions and historical
versions contain **only 2026-11-09**, with all three admitted TRFs present. Repeated
successful jobs for that date preserved its values and added captures/membership
evidence; they did not acquire later trade dates.

From the first retained date through the conservative cutoff 2026-12-03, there
are 18 eligible trading dates and 54 expected date/facility partitions. **17 dates /
51 partitions are missing locally**, spanning November 10–December 3 across all
three TRFs. Weekends and Thanksgiving November 26 are excluded using the
[official FINRA calendar](https://www.finra.org/filing-reporting/market-transparency-reporting/holiday-calendar);
November 27 remains eligible despite its early close. December 4 is also absent
and kept separate because API release timing is unknown. No provider-outage or
late-publication conclusion follows from this local absence.

Exact calculations, native table queries, calendar cross-check and complete lists
are retained locally under `data/operations/finra-gap-check-2026-12-04/`. History
before the first retained date is outside this gap count. The diagnostic made no
provider data requests and did not perform a backfill.
