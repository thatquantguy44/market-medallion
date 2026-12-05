# SSV-T17/T18 bounded backfill acceptance

## Capacity preparation

Branch `manual_jobs_2026_12_04`, operational-notes baseline
`a352fca081f24971d3d63a431b67f51bce687dff`.
The [design](backfill_2026_11_10_12_03.md) defines the user-selected range and
finite limits. Existing YAML defaults remain 250,000 rows /128MiB; explicit native
publication permits 2 million rows /1GiB, operational integrity reads 2 million rows /2GiB,
warehouse 1 million versions. Native read budgets flow through both export selections;
independent output delivery limits and source/generation gates remain enforced.

Verified: 17 new invented capacity tests; final focused FINRA/Dagster documentation
suite: 823 passed /24 optional skips; full offline: 2,529 passed /207 optional skips;
Ruff lint/format and canonical 8 jobs /8 stopped schedule code defaults /12 sensors.
The optional integration skips are not a new isolated PostgreSQL parity claim.
The real bound primary was read successfully using the explicit larger health
budgets with existing published generations; API release timing stays UNKNOWN.

The source-only FINRA backup preserves 218 files /205,437,776 bytes and a 28,730,091-byte
custom schema/data dump, SHA256
`e5cd13c73b27813c9829b292db29d66835c838d0d4652b53f4d796a2aaceaedf`.
All 10 table fingerprints matched an actual disposable-database restore, then that
database was removed. Two initial restore checks used the restricted source role
and failed on schema access; both are retained. Verification used the backup-owner
login without the source role startup option, with no primary privilege changes.
Baseline native relation storage 263,667,712 bytes; free disk 142,764,568,576 bytes.

Actual findings and fixes are retained in
[evidence](evidence/backfill_2026_11_10_12_03/resolutions.md). Final source/export review binds 47 unchanged inputs with actual retained findings;
a separate 9-input fresh documentation review verifies the corrected runbook.
Both bounded records verify, as does the 30-input Spec022 rebind. No upstream
full-loop convergence is claimed. Live acquisition status is recorded below; the original
[November 9 delivery](acceptance.md) remains separate.

## Selected historical acquisition — VERIFIED

Source commit `5a71889bb5f2403d3d88edcabd380565a9370f92`; source sessions ran
2026-12-05T04:20–04:36 UTC (December 4 New York). All 17 selected dates November 10–December 3
completed across all three admitted TRFs:51 new partitions and 441,284 new
observations. Including unchanged November 9, native coverage is 18 dates /54 partitions /
466,514 observations: 221,387 Carteret,104,525 Chicago and140602 NYSE. Independent
SQL/Python calendar checks find zero selected gaps. December 4 is outside scope.

The final existing Dagster job `480484e5-2741-4010-8cf9-19bd403c96b4` is SUCCESS;
its acquisition/publication step took 14m55s. No active/queued runs remain.
Generation `66c5611f-8148-4e74-b06b-01182266cc17`, ordinal 3, is verified PUBLISHED,
with no recovery pending. Previous generation `34017103-9b2e-43aa-be6b-3ce60a1dba9d`
and earlier files remain intact. Typed counts: 466,514 Silver,491,744 membership,
25,610 December 3 Gold,12,365 research,54 coverage and319 each captures/audit.
The generation contains 996,925 rows,863,109,616 Arrow bytes and144685009 file bytes.

All 466,514 raw observations reconcile exactly to native values; both original
passes are retained for 53 multi-page heads, plus one complete single-page head.
November 9 versions/captures/attempts/partition fingerprints and 172 immutable baseline
files are unchanged. New historical first-seen clocks are actual December 5 UTC
capture times, not historical availability; unknown provider publication stays
null. Typed readback and recomputed warehouse projection share state SHA256
`1b5417622f6bf8aaba57cd9f3760913f01282d4936bf7c1bb7bef5d7eac14e55`.

All 17 source runs are COMPLETE, with 303 charged request-budget units (including
reserved startup probes),269 HTTP attempts excluding that reservation,
193,406,721 response bytes and zero retry wait. Source-owned offline health verifies
all retained raw/native/publication evidence: 54 eligible partitions COMPLETE /
refresh SUCCESS,21 calendar-closed pairs, no stale/trailing failures or pending
publication. Overall health remains UNKNOWN solely for UNKNOWN_API_TIMING; no
provider deadline or outage is inferred.

The existing ignored FINRA manual acquisition YAML now explicitly selects 2 million rows /
1GiB publication limits, matching the tested backfill config and allowing reads/
recovery of this generation. Its prior bytes are backed up; all other fields,
including live gates, exports, HTTP limits and network settings, are unchanged.
No .env activation, schedule, sensor, daemon or Slack activation occurred. NAAIM
stays paused; ICI/Presidential live stay gated.

[Machine conformance](evidence/backfill_2026_11_10_12_03/conformance.json) records
actual run IDs, counts, hashes, backup and receipt accounting. Private scripts,
configs, logs and full receipts are in
`data/operations/finra-backfill-2026-11-10_12-03/`. No credentials/raw payloads are
committed. The original November 9 acceptance is preserved separately.

## Readback and next boundary

```bash
./scripts/run_finra_short_sale_volume.sh published \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --max-rows 2000000 --max-bytes 1073741824 --table gold
./scripts/run_finra_short_sale_volume.sh health \
  --config config/finra_short_sale_volume/pipeline.local.yml \
  --start-date 2026-11-09 --end-date 2026-12-03 --scope listed_trfs \
  --max-state-rows 2000000 --max-total-bytes 2147483648
```

Health additionally needs the local YAML's 30 MB input allowance; it returns exit2
for the explicit UNKNOWN timing policy despite complete verified source coverage.
This accepts the chosen short window, not full rolling-year history or recurring
operation. Frozen publication history now has 1,198,353 rows; another comparable
full-history generation would exceed the current 2 million aggregate health allowance.
Review snapshot/catalog growth before another publication or expanding history;
do not activate recurring runs based on this acceptance. OTC-T10 remains the next
separate engineering slice; its live source admission is independent.
