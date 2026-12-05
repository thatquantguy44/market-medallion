# OTC-T09 — Exact, coverage-safe feature read model

Status: bounded implementation on `feat/otc-complete-population-features`, from main
`29ee77f579b5beef5d67559e5ea4389c46ef7220`. Traces: OTC-REQ09 / OTC-AC09 and
Checkpoint C. User-authorized implementation; no live-source permission follows.

## Scope and authoritative inputs

Add a separate read-only Gold API/CLI. Existing inspect/history outputs, storage
schemas, captures, versions and publication clocks remain unchanged. Gold reads
one existing v2 consistent current/as-of panel via the warehouse's SQLite/native
PostgreSQL adapter. Legacy v1 Gold rejects and requests explicit migration;
legacy inspect remains available. No source calls, schema migrations or new state.

FINRA's [v6 guide](https://www.finra.org/sites/default/files/2019-11/OTC-transparency-website-user-guide-v6.pdf)
was checked on 2026-12-02: weekly security/participant share/trade fields, separate
ATS/non-ATS detail and grouped de-minimis attribution support the documentary
concept. Its 2019 examples do not establish current schemas, provider completeness
or access rights. All six existing profiles remain invented fixtures,
source_conformance NOT_CHECKED and Bronze membership UNVERIFIED.

## Data contract and mathematics

Output format `finra-otc-gold/1`, feature version `finra-otc-exact-features/1`.
Keep source panel status, knowledge_basis, origin, conformance and requested
partition/publication/latest-attempt descriptors. No new first-seen/publication
clock is assigned. Preserve original row tokens, identity, version and membership
lineage alongside each participant's derived fields.

Population grain is `(reporting_week_start, product, tier, symbol_raw)`. Never
pool weeks, tiers, products, raw symbol variants or identity bases implicitly.
A population contains canonical participant rows and an adjacent coverage block:
selected publication/capture reference; fixture completeness; row count; exact
share/trade totals; attribution row/count totals for PROVIDER_ID,
SOURCE_ROW_LABEL, AGGREGATED and UNKNOWN. Grouped buckets stay grouped. Unknown
participants remain unkeyable/refused by the existing publication boundary.

Represent every ratio as `null` for a zero denominator or an exact JSON object
`{"numerator": "1", "denominator": "3"}` using original integer quantities,
without reduction, floats or context-dependent Decimal rounding. Units/definitions
are explicit field names. Ratios use nonnegative counts; reject bools, malformed
counts, incompatible/mixed scope, duplicate row keys and contradictory coverage.

For each complete product/security population:
- participant average_trade_size = participant shares / participant trades;
- participant share_fraction = participant shares / population shares;
- participant trade_fraction = participant trades / population trades;
- population average_trade_size = total shares / total trades;
- attribution share_fraction/trade_fraction use the same population denominator.

Coverage stays next to the metrics in a population object, not as an unrelated
whole-file count. Original publication coverage remains visible separately.
Zero numerators with positive denominators remain exact zero; zeros are not null.

## Combined definition and missingness

Combined grain is `(reporting_week_start, tier, symbol_raw)`. Require explicitly
selected ATS_WEEKLY_DETAIL and NON_ATS_WEEKLY_DETAIL at that exact week/tier and
at least one explicit row for the symbol in both complete populations. Define
ats_share_fraction = ATS shares / (ATS shares + non-ATS shares),
ats_trade_fraction analogously, and combined average_trade_size from both totals.
These are fractions of the selected reported fixture detail only, never all-market
volume, short interest or unique economic executions. No cross-tier/global total.

Use the union of symbols actually reported by selected publications. If either
product was not requested, has no complete selected publication, or does not
report this symbol (including a complete-empty counterpart), all combined totals
and ratios are null with an explicit per-product coverage/reason block. Never
turn an absent symbol/participant into zero. Both empty publications produce no
invented symbols. Explicit zero-valued rows can form a zero denominator and then
ratios are null with ZERO_DENOMINATOR semantics, distinct from missing coverage.

A failed/unverified newer refresh leaves prior committed membership usable:
retain DEGRADED_FIXTURE and latest-attempt details, while deriving from the
identified prior complete snapshot. This claims retained population coverage,
not current source freshness or a synchronized provider vintage.

## Exact wire schema and validation boundary

Top-level keys are format, feature_version, origin, source_conformance,
knowledge_basis, status, partitions, populations and combined. `partitions` is the
unchanged source descriptor list. `status` retains/reconciles the source panel's
COMPLETE_FIXTURE, PARTIAL_FIXTURE, DEGRADED_FIXTURE or UNAVAILABLE_FIXTURE state;
combined availability is separate. Preserve requested partition order; sort
populations by `(week, product, tier, symbol_raw)`, participants by participant_key,
and combined entries by `(week, tier, symbol_raw)`. Attribution contains all BASES (JSON maps have no semantic key order).

A population object has exactly partition (week/product/tier dict), symbol_raw,
scope_id, schema_profile, weekly_shares, weekly_trades, average_trade_size,
ratio_status, coverage and participants. Its coverage has status (the complete
fixture partition status), row_count (this symbol), publication_capture_id,
publication_sequence, and attribution. Each of the four attribution entries has
row_count, weekly_shares, weekly_trades, share_fraction, trade_fraction and
ratio_status. Counts/sums use decimal JSON strings; row counts/sequences use ints.
Participants retain all canonical source row fields plus average_trade_size,
share_fraction, trade_fraction and ratio_status.

Every ratio-bearing object has `ratio_status`: a map from its ratio field names
to DEFINED or ZERO_DENOMINATOR. A complete combined object uses these same statuses;
a withheld combined object uses WITHHELD_COVERAGE for each of its three ratios.
Thus shares=0/trades=2 produces a defined 0/2 average and share-denominator nulls
without nulling other valid metrics. No rounded decimal or float field is emitted.

A combined object has exactly reporting_week_start, tier, symbol_raw, definition
(`ATS_PLUS_NON_ATS_REPORTED_FIXTURE_DETAIL`), status (AVAILABLE_FIXTURE or
WITHHELD_COVERAGE), coverage, weekly_shares, weekly_trades, ats_share_fraction,
ats_trade_fraction, average_trade_size and ratio_status. Coverage maps both
product names to status (COMPLETE_FIXTURE, NOT_REQUESTED, UNAVAILABLE_FIXTURE or
SYMBOL_NOT_REPORTED), source_coverage_status (original complete status or null),
publication_capture_id/sequence (or null), membership_captured_at (or null),
latest_attempt_status (or null) and symbol_row_count (int or null). A missing
selection/publication has null row count; a complete report missing the symbol
has row count 0 without inventing volume. Any unavailable product withholds
all combined totals/ratios. No combined across-tier field exists.

Example metrics inside a complete combined entry (coverage omitted here only
for brevity, never at runtime):

```json
{"status":"AVAILABLE_FIXTURE","weekly_shares":"3","weekly_trades":"7",
 "ats_share_fraction":{"numerator":"1","denominator":"3"},
 "ats_trade_fraction":{"numerator":"3","denominator":"7"},
 "average_trade_size":{"numerator":"3","denominator":"7"},
 "ratio_status":{"ats_share_fraction":"DEFINED","ats_trade_fraction":"DEFINED",
                 "average_trade_size":"DEFINED"}}
```

For a counterpart not requested, the same metric fields/totals are null, status
is WITHHELD_COVERAGE, and that product's coverage status is NOT_REQUESTED with
null publication/count fields. All ratio_status values are WITHHELD_COVERAGE.

`exact_ratio` accepts only Python int (excluding bool) >=0 and raises ValueError
otherwise. `derive_features` raises ValueError for malformed composition and
validates the exact v2 panel envelope and finite limits; explicit partition
selection/uniqueness; supported profile/scope and fixture origin; complete
publication partition/status/row count and recomputed attribution row counts;
row-to-requested partition; canonical nonnegative <=38-digit quantity strings
and original-token agreement; identity basis/key reconstructed by existing
participant_identity; duplicate `(partition,symbol,key)`; source clocks; and
membership capture/sequence/clock/receipt matching the selected publication.
Observed version capture/sequence may precede membership, but never follow it.
First-seen stays equal to original value capture. Source status is recomputed
from selected publications/latest attempt IDs and must match the envelope.
Latest attempts must match partition/origin, use canonical clocks and integer
sequences in 1..100000, and have a recognized fixture status. A latest attempt
matching the selected publication must be PUBLISHED with identical shared
context; a different latest attempt must be later in sequence, no earlier in
capture clock and nonpublished. A PUBLISHED latest attempt cannot lack a selected
publication. Recognized nonpublished states include PENDING, FAILED, UNVERIFIED,
REJECTED, PARTIAL, MISSING, OUT_OF_ORDER and retained legacy REPLACEMENT_DEFERRED.
Deferred/out-of-order cutoffs preserve prior selected coverage or unavailability;
they do not publish that attempt. These are composition checks, not caller authentication.

The warehouse reader remains the cryptographic authority for snapshot/version
seals on the selected snapshot and its referenced versions. Only the separate
history reader checks complete revision chains and historical inventory; Gold
does not claim those checks. The pure transform checks the
composition it needs and does not reopen stores, reverify the entire Bronze graph
or authenticate caller-supplied dictionaries. No arbitrary dictionary grants
fixture/provider admission. An unknown identity is rejected rather than made
into a shared participant; its zero coverage bucket remains visible.

## APIs and file actions

- Create `pipelines/finra_otc_transparency/data/gold.py` with pure
  `derive_features(panel)` and `exact_ratio(numerator, denominator)`; accept only
  the existing v2 fixture-panel contract and reject legacy/malformed inputs.
- Modify `io/warehouse.py`: `gold(root, *, partitions, max_rows=MAX_ROWS,
  as_of=None, as_of_sequence=None)` calls existing inspect once, then derives.
- Modify `pipeline.py`: `gold_panel(...)` mirrors inspect_panel and admits fixture
  use before filesystem access. No new shared/provider package.
- Modify `cli.py`: add `gold` using existing partition/max-rows/cutoff flags and
  fixture acknowledgment. Existing statuses/exit codes follow selected source
  panel status; individual combined availability remains explicit.
- Create `tests/test_otc_gold.py`, reusing invented profile helpers and optional
  isolated PostgreSQL fixtures. Update owning specs/register/handoff and evidence.

## Acceptance and tests

1. Independent integer arithmetic covers 38-digit inputs, sums exceeding one
   source token, repeating fractions, explicit zeros and changed Decimal contexts.
2. Six profiles, grouped/name-only attribution, raw symbol distinctions,
   source lineage and partition/security-specific denominators are retained.
3. Missing/not-requested products/tiers, absent symbols, complete-empty,
   nonpublished and trailing failed refreshes cannot shrink combined denominators.
4. Corrections, reversions, removals, empty/revival and equal-clock sequence
   cutoffs derive exact features from the same selected memberships as inspect.
5. Invalid/mixed/duplicate/coverage-tampered inputs fail before ratios; selected
   input limits remain 312 partitions/10,000 rows and Gold output <=64 MiB.
6. Fixture admission precedes reads; no provider requests/probes or state writes.
   Pure/SQLite paths open no sockets; native PostgreSQL uses only its selected
   storage connection in isolated parity tests. Source files
   retain hashes/mtimes. Legacy inspect is unchanged and Gold requires migration.
7. Native PostgreSQL uses the same reader/feature transform without SQLite fallback;
   focused backend parity tests run only in dedicated disposable test storage.
8. CLI source/wheel readback agrees; focused/full offline tests, Ruff, package
   and staged handoff checks pass. Preserve ICI/NAAIM holds and prior history.

## Exclusions and verification

No HHI/concentration, firm reconciliation, inter-period changes, cross-tier
aggregation, real source/profile conformance, Parquet (T10), replay (T11), health
policy, live acquisition, operative database changes or Dagster activation.

```sh
.venv/bin/python -m pytest -q tests/test_otc_gold.py
.venv/bin/python -m pytest -q tests/test_otc*.py
.venv/bin/python -m pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
python3 scripts/verify_handoff.py --staged
```

Use the repository EGM two-persona review before implementation; record actual
native JSON returns and final content bindings under `evidence/t09/`. QuantSmith's
normal verifier reports checkout drift; all 61 pinned guidance objects were
verified read-only. Project capture-time first-seen semantics override generic
library recipes. No new global hooks, plugin upgrade or third-party runtime.
