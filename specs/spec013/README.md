# Spec 013 — FINRA ATS and non-ATS transparency

**Status:** OTC-T01–T10 implemented offline. Six invented profiles, identity,
immutable Bronze, versioned membership, current/as-of Gold and explicit atomic
typed snapshots. OTC-T11 archived replay is next; actual source conformance remains open.
**Reviewed:** 2026-12-09. **Delivery order:** 3 of 5.
**Pipeline ID:** `finra-otc-transparency`.
**Package:** `src/market_data_pipeline/pipelines/finra_otc_transparency/`.

Read the [program roadmap](../../docs/securities_finance/README.md),
[common contract](../../docs/securities_finance/contract.md),
[data contract](data_contract.md), [plan](plan.md) and [tasks](todo.md).
Spec012 must reach its delivery checkpoint before implementation here. This is
a priority dependency, not a requirement to read its daily short-sale records.
Spec014 SEC N-PORT follows this delivery.

## Current implementation and pickup

[Checkpoint A](checkpoint_a.md) records the initial route/use admission and
invented ATS/T1 parser. [T04 identity](t04_identity_acceptance.md) preserves supplied
IDs and explicit name-only/grouped/unknown evidence without inferring firms.
[T05 Bronze](t05_bronze_acceptance.md) retains exact bytes and explicit negative
outcomes. [T06 local panel](t06_local_panel_acceptance.md) adds all six invented
ATS/non-ATS × T1/T2/OTCE profiles, transactional SQLite publication and the local CLI.
Catalog v2 preserves read/validation compatibility with captured v1 descriptors.
The non-ATS grammar is explicitly invented, with attribution/ID fields; it is
not an actual FINRA file/API schema. Every real profile remains NOT_CHECKED.

A separate archived synthetic assertion binds the selected partition, schema,
payload SHA and row count. It can establish COMPLETE_FIXTURE or
COMPLETE_EMPTY_FIXTURE only. Raw parsing/received-all and a header-only file alone
remain UNVERIFIED. Reads expose published population coverage and the latest
warehouse attempt separately; missing requested populations stay missing.

[T07 revisions](t07_revisions_acceptance.md) adds append-only value occurrences,
complete replacement membership, explicit v1-to-v2 warehouse migration and bounded
history/as-of readers. Repeated values keep their original first-seen; corrections,
reversions and authoritative removals append history. Incomplete attempts cannot
replace membership. Catalog/schema versions and warehouse versions are independent.

The [OTC-T08 clock work](todo.md#otc-t08--separate-reporting-and-availability-clocks)
keeps date-only provider evidence, documentary tier delay and actual capture
first-seen separate in normalized values and immutable readback. Focused offline
smoke checks and the 2026-12-01 full CI suite pass.

[T09 Gold](t09_design.md) adds exact rational average trade size and participant
share/trade fractions, weighted attribution coverage and combined ATS fractions
only for complete matching security/week/tier populations. Missing counterparts
withhold combined totals/ratios; zero denominators yield null with an explicit
reason. The read-only `gold` API/CLI uses one selected v2 membership and preserves
all value/membership lineage. See [acceptance](t09_acceptance.md).

[T10 typed snapshots](t10_acceptance.md) freeze four exact Parquet tables from
explicit complete fixture partitions on SQLite or the bound PostgreSQL primary.
The independent derivative catalog and C07 recovery retain committed frozen facts
through interruptions; source tables and raw bytes stay unchanged.
[Physical schemas](t10_schema.md) preserve decimal counts, exact fractions, IDs,
source date precision and capture clocks. OTC-T11 archived replay is next.
Real acquisition, provider vintages, replay service and Dagster jobs remain pending. Cutoffs describe observed capture knowledge under
the current transform; they do not reconstruct historical provider publication.

Run the actual offline checks:

```bash
.venv/bin/python -m pytest -q tests/test_otc_*.py
```

## Objective and research use

Provide delayed weekly security-level trading volumes and counts by reporting
ATS/firm with transparent scope, identity and availability dates. Researchers
can inspect execution concentration, changes in venue composition and average
reported trade size, then compare those features with separately admitted
securities-finance evidence. The value is a reliable historical venue panel
whose population, revisions and gaps are inspectable.

The first research questions are: which reported venues account for a security's
observed off-exchange activity; whether that distribution changes through time;
and how much attribution is unresolved or aggregated by the provider. These
records do not identify long/short intent, securities loans or beneficial owners.

## Official evidence reviewed

The current [FINRA OTC transparency landing page](https://www.finra.org/filing-reporting/otc-transparency)
states that ATS/member-firm information is delayed and derived from trades
reported to FINRA. It explains that some small non-ATS activity is published
without firm attribution and links the official data site, technical notices,
equity ATS list and documentation. Its report families must remain separate.

The linked [Version 6 user guide](https://www.finra.org/sites/default/files/2019-11/OTC-transparency-website-user-guide-v6.pdf)
documents delayed Tier 1/Tier 2/OTCE weekly views, pipe-delimited downloads and
separate ATS/non-ATS products. It also describes automation via Developer Center
instructions and continued support for older download instructions. It remains
an older published guide; actual current payloads/routes require conformance
verification rather than copying historical endpoint examples into production.

The [Developer Center documentation](https://developer.finra.org/docs) describes
query metadata, partition filters and pagination; weekly summary partitions
include reporting week and tier. The [weekly-summary explorer](https://developer.finra.org/docs/api-explorer/query_api-equity-weekly_summary)
shows a mock route, which is excluded from real observations. Free Public API
access is limited and must be verified for this use; the
[fee schedule](https://developer.finra.org/fees) distinguishes it from paid
Firm/Organization access. No credentials are provisioned by this spec.

The [general website terms](https://www.finra.org/terms-of-use) and dataset/API
terms must be reconciled before any durable bulk collection or downstream reuse.
The guide's automation description does not resolve every retention, derived
measure, publication or commercial-use permission. OTC-T01 records the route-
specific decision. No provider contact, account registration, live bulk download
or source-derived predictive model is part of this fixture implementation.

## Scope and delivery layers

Initial scope is weekly ATS and weekly non-ATS security/participant detail for
the three independently partitioned equity tiers, within an explicit date range.
Build one tier/product fixture path first, then add the other product and tiers
through the same contract. Preserve a route's exact supported coverage. Monthly
products, blocks, aggregate ranking tables and fixed-income ATS data remain
distinct optional extensions and cannot be mixed into weekly detail totals.

Delivery includes an approved-use profile, source inventory, typed local parser,
immutable Bronze, versioned SQLite Silver, scoped Gold, atomic Parquet, archived
replay, bounded refresh, health and an admitted versioned research artifact.
Only then add stopped Dagster definitions. No schedule runs during specification.

## Requirements and acceptance matrix

| Requirement | Acceptance criterion and planned evidence | Owning task |
| --- | --- | --- |
| OTC-REQ01: Admit route and permitted use. | OTC-AC01: Use/profile review resolves automation/persistence/export; denied or missing profile blocks provider I/O. | OTC-T01 |
| OTC-REQ02: Catalog distinct products/tiers. | OTC-AC02: Weekly detail, totals, monthly and blocks cannot collide; all requested week/tier/product partitions are enumerated. | OTC-T02 |
| OTC-REQ03: Parse one weekly detail profile. | OTC-AC03: Invented pipe/CSV fixtures pin header, encoding, empty outcome, integer counts and unknown schema rejection. | OTC-T03 |
| OTC-REQ04: Preserve participant identity evidence. | OTC-AC04: MPID/CRD only when supplied; name-only and aggregated buckets stay explicit, with no fabricated entity match. | OTC-T04 |
| OTC-REQ05: Retain Bronze and coverage. | OTC-AC05: Exact bytes, discovery metadata, requested week and receipt survive rejection; missing page cannot appear complete. | OTC-T05 |
| OTC-REQ06: Deliver local weekly detail. | OTC-AC06: All six selected ATS/non-ATS × Tier1/Tier2/OTCE fixture profiles persist in source-owned SQLite with transactions and consistent Gold selection; selected real-profile conformance is recorded separately. | OTC-T06, OTC-T12 |
| OTC-REQ07: Preserve updates/removals. | OTC-AC07: Repeats, revisions, reversions and complete-replacement removals preserve actual observed cutoffs. | OTC-T07 |
| OTC-REQ08: Separate period/publication/read clocks. | OTC-AC08: Tier delays and date-only publication evidence never become invented timestamps; backfill is first known at capture. | OTC-T08 |
| OTC-REQ09: Produce denominator-safe venue features. | OTC-AC09: Shares/averages use one complete matching population; identity coverage and missing tiers remain visible. | OTC-T09 |
| OTC-REQ10: Publish typed snapshots. | OTC-AC10: Single pointer selects one complete DB/file generation after each C07 failure/restart boundary, with lossless counts and schema/version metadata. | OTC-T10 |
| OTC-REQ11: Rebuild archived history. | OTC-AC11: Network-free empty-target replay reproduces value and membership revisions. | OTC-T11 |
| OTC-NFR01: Bound refresh and extraction. | OTC-AC12: Finite weeks/tiers/products/pages/bytes, stable pagination and overlap; truncation or retry exhaustion prevents promotion. | OTC-T12 |
| OTC-NFR02: Expose coverage and health. | OTC-AC13: Pending delayed releases, source gaps, partial partitions, latest failed refresh and unknown identity differ in status. | OTC-T13 |
| OTC-REQ12: Export a scoped research file. | OTC-AC14: Artifact preserves delay, population, attribution coverage and rights; no secrets/raw operational paths appear. | OTC-T14 |
| OTC-NFR03: Keep manual control and truthful handoff. | OTC-AC15: Source-owned schedule defaults stopped; evidence/runbook/registers identify actual implemented coverage. | OTC-T15, OTC-T16 |

## Implemented and planned package layout

Use the repository's Python 3.12 baseline, pure typed transforms, SQLite first
and existing Parquet support. File and optional admitted API acquisition feed
the same normalized partition contract but keep independent parser profiles and
route lineage. Do not infer compatible fields from a different summary table.

```text
pipelines/finra_otc_transparency/
  manifest.py / catalog.py      # rights, product/tier/schema/coverage
  source.py                    # bounded discovery and transfer
  data/weekly.py               # typed provider-profile parser
  data/identity.py             # scoped evidence, no name-based entity merge
  data/versions.py             # semantic content and immutable occurrences
  data/panel.py                # synthetic membership and exact local records
  data/gold.py                 # complete-population research features
  io/bronze.py / warehouse.py / history.py / history_read.py
  io/legacy.py / migration.py   # preserved v1 reader and explicit v2 migration
  data/snapshot.py / io/parquet.py  # exact four-table typed codec
  io/snapshot_catalog.py / publication.py  # derivative journal and C07 recovery
  pipeline.py / replay.py / operations.py / research_export.py
  cli.py / __main__.py / dagster_defs.py
tests/fixtures/finra_otc_transparency/  # invented data only
```

The implemented pure transform uses exact numerator/denominator strings:

```python
from market_data_pipeline.pipelines.finra_otc_transparency.data.gold import exact_ratio

assert exact_ratio(1, 3) == {"numerator": "1", "denominator": "3"}
assert exact_ratio(1, 0) is None
```

Read Gold from an existing invented v2 root (repeat explicit partitions to select
both products; an absent counterpart remains unavailable):

```bash
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency gold \
  --root /path/to/invented-otc-root --invented-fixture \
  --partition 2026-10-19:ATS_WEEKLY_DETAIL:T1 \
  --partition 2026-10-19:NON_ATS_WEEKLY_DETAIL:T1
```

Gold also accepts `--as-of`, `--as-of-sequence` and `--max-rows`. It requires
explicit v1 migration, while legacy `inspect` remains available.

## Explicit typed snapshots

Publish only selected complete invented populations from an existing v2 root:

```bash
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency publish-snapshot \
  --root /path/to/invented-otc-root --invented-fixture \
  --partition 2026-10-19:ATS_WEEKLY_DETAIL:T1 \
  --partition 2026-10-19:NON_ATS_WEEKLY_DETAIL:T1
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency snapshot \
  --root /path/to/invented-otc-root --invented-fixture
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency recover-snapshot \
  --root /path/to/invented-otc-root --invented-fixture
```

`publish-snapshot` also accepts `--as-of` / `--as-of-sequence`; `snapshot` accepts
`--generation-id` for a published historical generation without repointing current.
All three accept strict `--max-rows` (1–10,000) and `--max-bytes` (1–64MiB).
They return the full frozen Gold plus generation/manifest/coverage metadata.
Exit0 means PUBLISHED with no pending recovery; exit2 means coherent content with
pending recovery; exit1 is a sanitized storage/request error. Reads never initialize
or repair. Recover verifies frozen files and finishes a committed generation before
any new publication; keep all catalog, identity, generation files and source backups.
Do not manually edit the pointer or discard journals/guards. No automatic snapshot
is added to ingestion and no job or provider access is activated.

## Verification commands and proposed local usage

Existing verification commands remain available:

```bash
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
.venv/bin/python -m build --no-isolation
```

These local commands are implemented and use invented data only. Run once into
an empty root, then inspect or retry with `ingest-capture`:

```bash
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency validate --manifest manifests/finra-otc-transparency.yml
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency run \
  --invented-fixture --manifest manifests/finra-otc-transparency.yml \
  --input tests/fixtures/finra_otc_transparency/ats_t1_weekly.txt \
  --root data/otc-fixture-demo --week 2026-10-19 \
  --product ATS_WEEKLY_DETAIL --tier T1 --expected-rows 3
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency inspect \
  --invented-fixture --root data/otc-fixture-demo \
  --partition 2026-10-19:ATS_WEEKLY_DETAIL:T1
```

`--expected-rows` is an explicit synthetic complete-population assertion, not a
provider claim. Omit it for an UNVERIFIED nonpublished attempt. `--expected-rows 0`
can admit an explicitly invented empty fixture. Repeat `--partition` to inspect
multiple explicit populations; no implicit all/history selection exists. Exact
counts are decimal JSON text with the original count tokens beside them.
Exit 0 means VALID/PUBLISHED/COMPLETE_FIXTURE; exit 2 means an explicit
nonpublished/degraded/partial fixture outcome; exit 1 means a sanitized local
operation error. Argument errors use argparse exit 2.

For a retained **T06/v1** fixture root, run the explicit migration before any new
import. It verifies the old selected publications against their raw bytes and
preserves all legacy tables and attempts. Read-only inspection never migrates:

```bash
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency migrate-warehouse \
  --invented-fixture --root data/otc-fixture-demo
.venv/bin/python -m market_data_pipeline.pipelines.finra_otc_transparency history \
  --invented-fixture --root data/otc-fixture-demo \
  --partition 2026-10-19:ATS_WEEKLY_DETAIL:T1 --max-versions 10000
```

`inspect` and `history` accept an aware `--as-of` timestamp and optional
`--as-of-sequence` from a run's original capture metadata. Sequence breaks equal
clock ties; omitted sequence includes all captures at that timestamp. Source dates
are not valid timestamp cutoffs. An old deferred capture is processed only through
an explicit `ingest-capture`; its original v1 terminal attempt remains unchanged.
A complete capture arriving behind newer accepted membership is OUT_OF_ORDER and
cannot retroactively replace it. Full ordered archived replay remains T11.

Check, replay and fetch commands are still future targets. No existing AAII/other
pipeline command redirects to OTC. T12 will require bounded reporting weeks,
product/tier selections, admitted route/use and independently verified extraction.

## Testing and operational boundaries

Use invented fixtures with at least two venues, an un-attributed group, a symbol
suffix, a zero-trade case, a changed participant name, a source correction and
a removed row. Test multiple products/tiers with staggered publication, a
holiday week, malformed counts, duplicate keys, unexpected summary codes,
truncated page sets, retry exhaustion and a conflicting complete replacement.

A live conformance run, only after route/use admission, verifies one bounded
week/tier pair against actual payload shape and discovery metadata. Do not
generalize success to all products or historical regimes. No public redistribution
or source-derived model usage is implied by offline tests or free downloads.

Always expose reporting period, source delay, capture/first-seen clocks,
participant-identity coverage and complete population. Never relabel ATS volume
as short selling, institution accumulation, borrow demand or a dealer's lending
inventory. Review paid APIs, broader retention/use, extra products, derived
concentration methodology, production deployment and cross-source joins before
expansion. Keep NAAIM paused and other pipeline runtime configuration independent.

Native PostgreSQL primary storage is accepted under [Spec019 PG-T07](postgres_primary_contract.md):
50 native checks pass; the operative namespace is initialized with zero observations.
T09 exact Gold and T10 typed snapshots are implemented offline.
OTC-T11 archived replay is next; actual source conformance remains open.
