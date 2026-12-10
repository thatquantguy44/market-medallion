# FINRA short-sale-volume data contract

**Version:** design v1 with the 2026-11-10 SSV-T03 fractional amendment and T04 numeric policy.
**Implementation status:** pure approved-use, manifest/schema/version,
facility/date-window registry, receipt-bound Decimal JSON parser, shared quantity
validation/text codec, per-observation ratio helpers and selected API-response
Bronze implemented. The [T05 contract](bronze_contract.md) defines immutable
captures and sanitized outcomes. T06–T08 implement audited local SQLite
versions/membership/Gold, UTC/sequence cutoffs and a configurable local CLI/script.
[Storage contract](local_storage_contract.md), [local acceptance](t06_t08_acceptance.md)
and [T09 research acceptance](t09_acceptance.md) define the implemented layers.
T10 implements typed local Parquet and coherent publication/recovery. T11 implements
verified empty-target replay. T12 implements bounded admitted acquisition and
verified page collections. T14 implements admitted research interchange; T15 adds stopped orchestration. See [delivery acceptance](acceptance.md).
See [Spec012](README.md) for requirement IDs and the
[program contract](../../docs/securities_finance/contract.md) for common controls.

## Approved-use admission checkpoint

The [2026-11-10 source review](source_review.md) is the current rights/route
evidence and `approved_use` mapping contract. The user selected personal
noncommercial internal research. `manifest.require_approved_use` validates that
purpose, route, authorization kind, nonsecret permission reference, explicit
operation grants and optional Public credential metadata without I/O.

The selected route is the **Public Query API**, backed by the user's confirmed
terms acceptance under `USER_ATTESTED_PUBLIC_API_TERMS_2026_11_10`. Authentication
and production metadata retrieval succeeded. SSV-T02 subsequently obtained
six bounded TRF rows and a partition inventory; their raw field/version pairs
reconcile, but complete partitions and historical observations are not verified. The [API profile](api_contract.md)
defines the JSON schema/partition amendment, verified mapping and exact decimal quantities.
The TXT-oriented sections below remain a separate, unadmitted file profile.
T05 archive/read/parse entrypoints call the gate before filesystem I/O. T12 acquisition and T14 export adapters enforce the same gate before dependent I/O.

## Evidence register and remaining conformance

| Evidence | Documented fact | Still to verify before implementation |
| --- | --- | --- |
| [Current daily files](https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data/daily-short-sale-volume-files) | Individual facility downloads plus listed-security consolidated TRF/ADF; updated files and publication guidance. | Current link patterns, archive bounds, correction labels and each payload's market encoding. |
| [Layout PDF](https://www.finra.org/sites/default/files/2021-07/DailyShortSaleVolumeFileLayout.pdf) | Pipe-delimited fields, header/trailer and schema change in 2011. | Literal header spellings/whitespace, newline/encoding, trailer representation and consolidated market field. |
| [Source overview](https://www.finra.org/finra-data/browse-catalog/short-sale-volume) | Publicly disseminated off-exchange trades, non-commercial free use. | Dataset-specific retention, automation, transformations and consumer-display terms. |
| [API documentation](https://developer.finra.org/docs) | Credential types, metadata, filtering and pagination. | Whether a free permitted API route covers the requested real history; mock is inadmissible. |

The generic source overview inconsistently describes consolidated scope compared
with the dedicated daily-file page. Treat the latter's TRF/ADF description as
the discovery starting point and require actual scope reconciliation. Do not
silently add ORF or treat a comma-separated market list as one individual market.

## Selected API schema and retained file profile

Use [api_contract.md](api_contract.md) for the selected API's literal fields,
partition field, lossless count semantics and pagination completeness. It has
no file trailer. Source version 1, three TRF facility/market pairs and the schema are now pinned
under SSV-T02. ADF, consolidated, ORF, TXT and other versions are rejected.
Actual complete-partition/history conformance remains open. The T03 parser
accepts the six retained rows offline with exact Decimal quantities, including
ten fractional values, without refetching or promotion. The initial integer-only
assumption failed and is superseded by the [fractional-quantity amendment](api_contract.md#ssv-t03-fractional-quantity-amendment).
Whole and fractional shares retain their supplied digits and scale; no rounding,
truncation or six-decimal API cap is inferred. The following table specifies the
legacy TXT profile only and must not be used as an API field alias map or as
proof of current TXT numeric conformance.

## Legacy TXT schema proposal — not admitted or current-schema proof

| Provider field/concept | Proposed normalized field | Type and semantics |
| --- | --- | --- |
| Date | `trade_date` | Strict `YYYYMMDD` converted to an unshifted ISO date label. |
| Symbol | `symbol_raw` | String; preserve case/suffix/punctuation as supplied. |
| ShortVolume | `short_volume` | Nonnegative arbitrary-precision integer shares, including exempt shorts. |
| Short Exempt Volume | `short_exempt_volume` | Nonnegative integer subset; null only for a separately supported earlier schema. |
| TotalVolume | `total_volume` | Nonnegative integer shares in exactly the same reported scope. |
| Market | `market_raw` | Preserve literal provider field; map only through verified schema profile. |
| Download context | `file_scope`, `facility_id` | Distinguish named facility, consolidated TRF/ADF and ORF. |
| Discovery context | `schema_version`, `requested_partition` | Prevent old/new layouts or scopes from mixing. |

The exact current literal header must be pinned from a permitted source-shaped
sample; the PDF's display labels alone do not approve a tolerant alias parser.
Use explicit aliases only when verified and regression-tested. Non-integer
rejection belongs only to a separately verified integer TXT regime. For the API,
nonfinite/negative quantities, malformed dates or impossible quantity relationships
invalidate parsing; valid fractions are preserved.
Future SQLite columns must preserve fractional shares and values beyond signed
64-bit; choose canonical decimal text or a documented lossless scaled encoding.
Parquet must use an equally lossless decimal type with a schema fingerprint;
any storage precision limit must be explicit and reject, never round or truncate.

## Grain and identity

Proposed logical observation key:

```text
(provider=finra, dataset, file_scope, facility_id, trade_date, symbol_raw)
```

The manifest defines whether a dataset permits multiple rows for a symbol.
Exact duplicates within one complete input fail uniqueness rather than being
silently summed. The source symbol is an observation-time identifier, not a
permanent security ID. Crosswalking to CUSIP/ISIN requires separately dated
evidence with unresolved/ambiguous outcomes; names cannot force a match.

Rows from individual facilities and the consolidated representation are
alternate views of overlapping activity. No rollup can contain both. An
off-exchange aggregate uses an explicit admitted set of disjoint facilities and
reports its members, completeness and requested universe. ORF is never used as
a missing listed-market constituent without an approved contract change.

## Clocks and observed versions

Retain `trade_date`, nullable `provider_published_at`, nullable source update
label/date, `retrieved_at`, `first_seen_at`, `capture_id`, `run_id`, content hash,
manifest hash and parser/transform version. The 6 p.m. target is scheduling
guidance, not an actual publication timestamp. HTTP Last-Modified is retained
as HTTP evidence and not promoted to a provider publication clock automatically.

An identical normalized row creates no new value version, even if a later fetch
has a new run ID. A correction and later reversion both create new immutable
versions. The original first-seen time belongs to that observed version; each
capture still receives a distinct receipt. As-of reads select versions observed
by the cutoff, then derive ratios. Backfill first-seen is actual import time.

## Partition completeness, absence and replacement

For TXT inputs, a partition records expected files, discovered files, response outcomes,
trailer count, parsed count, accepted count and the selected source revision.
The selected API instead requires all bounded pages and consistent query counts;
see its profile for the distinct completeness evidence. TXT publication requires
the selected file to be complete. A valid zero trailer
means a verified empty file, distinct from missing file, holiday, not-yet-posted,
zero-byte response, access error, truncation and rejected schema.

Absence of a symbol from a complete short-sale file is `NO_REPORTED_ROW`; it
does not manufacture a denominator or assert zero trading. If a corrected full
replacement removes a previously reported row, append a removal version tied
to that complete replacement. A partial response cannot remove prior rows.
Observed-as-of selection must reproduce membership as well as changed values.

## Validation and Gold formulas

Required relationships: `0 <= short_exempt_volume <= short_volume <= total_volume`.
For the current regime all counts are required. TXT trailers must equal parsed
records under the verified file format; API results use the selected page/count
contract instead. Conflicting duplicates block publication.
Reject requested-date/file-date mismatches, unknown scopes and unverified market
codes. A schema drift outcome preserves Bronze and the old committed snapshot.

T04 implements pure per-observation `short_share` and `short_exempt_share`.
T06–T08 persist local per-observation Gold. T09 implements a separate read-only
research query with exact disjoint aggregation, prior complete scope dates,
calendar-day gaps and ratio changes. [Research contract](research_gold_contract.md)
defines missingness, cutoff, population and rounding behavior. T10 implements
[typed snapshots and recovery](parquet_contract.md). T14 interchange and T12 acquisition are implemented behind their own admission gates. Compute `short_volume / total_volume` and
`short_exempt_volume / total_volume` separately; denominator zero yields null.
There is no extra exempt addition. An aggregate ratio is ratio of summed counts
over admitted disjoint files, never the unweighted mean of facility ratios.

Rolling features are deferred until the window calendar, minimum coverage and
stable facility population are explicit. Do not produce a hard-to-borrow score,
days-to-cover, naked-short count or borrow-cost estimate from these values.

## Memory, files and atomic publication

Stream text records under configured byte/row bounds. Reject embedded archives,
redirects outside admitted official hosts, HTML/login bodies and incomplete
downloads. Store immutable inputs before parsing. Stage normalized results and
publish only after transaction and typed snapshots pass. A committed pointer
selects one snapshot; readers must not glob all output partitions into history.
Dry-run retention must explain every referenced capture/version before deletion.
Provider retention requirements are unresolved and never inherit NAAIM's 365 days.

## Downstream artifact

T14 implements `finra-short-sale-volume-research/1`.
It contains dataset/scope/facility, requested/observed coverage, trade date, exact decimal
share quantities, ratio unit, nullable ratio, version token, capture clocks, method version
and approved-use/source labels. It excludes credentials, local filesystem paths
and raw source payloads. Export eligibility is checked against the rights profile.
No QuantMeridian code, DB grant or cross-repository config is changed here.

## SSV-T04 arithmetic and quantity text boundary

The T04 core remains pure. `data.quantities.validate_quantities` enforces finite,
nonnegative Decimal shares and `exempt <= short <= total`, using T03's unchanged
digit/exponent budgets. Integers, floats, strings, booleans and nulls are not
implicitly coerced at this normalized boundary; JSON numbers enter via T03.

`data.gold.share_ratios(short, exempt, total)` computes short/total and
exempt/total separately for one matched observation. A valid all-zero triple
returns two null ratios; a nonzero numerator with zero total fails validation.
The method `finra-short-sale-volume-ratios/1` uses unit 1, 34 significant digits
and ROUND_HALF_EVEN in a fresh explicit decimal context. Derived ratios may be
rounded; source quantities never are. The caller's precision, rounding, traps,
exponent range, capitalization and flags do not affect results or change.
This adds no aggregation, temporal features, coverage claim or publication.

`quantity_to_text` and `quantity_from_text` provide a bounded in-memory decimal
text codec for share quantities. Text is the standard Decimal string with upper
case E, retaining the exact Decimal tuple (sign, coefficient digits, exponent),
including trailing zeros and signed zero. Readback accepts only that generated
representation, not floats, nulls, padding, underscores or nonfinite values.
Equivalent quantities with different scale can have different text; this is not
a value-version hash policy. The codec is not a provider JSON reader or an export
schema. T06–T08 store these exact text values inside canonical version documents in SQLite,
with explicit key/time columns and hashed membership. Ratio text uses the fixed
T04 method and a capital-E representation independent of ambient context.
T10 adds verified Parquet parity through the exact-decimal struct described below.
T14 implements the narrow research exchange defined below.

Python 3.12 [Decimal contexts and conversion](https://docs.python.org/3.12/library/decimal.html)
define the local arithmetic and exact text behavior. **71 SSV-AC04 tests pass**
for invented inputs, exact Fraction checks and parser-to-JSON-text round trips.
[Retained sample evidence](evidence/t04_semantics_conformance.json) additionally
reconciles 18 quantity tuples and 12 ratios offline, without changing raw bytes,
assigning clocks or promoting observations.

## SSV-T10 local typed publication

[Publication contract](parquet_contract.md) defines seven bounded tables: Silver
history/removals, requested-day per-facility Gold, scoped research, observed-date
coverage, terminal captures, membership and run attempts. All share one verified
source read transaction and the T09 date/facility/cutoff semantics. Current
partitions must be complete; valid empty is allowed. Capture/audit evidence
retains later partial/failure states without replacing committed membership.

Date32, UTC microsecond clocks, int64 counters, flags and identifiers are typed.
Quantities/ratios use `finra-exact-decimal-tuple/1`, a struct containing boolean
`negative`, string `digits` and int32 `exponent`. Decode with
`data.snapshot.decode_decimal`; generic SQL decimal casts cannot represent the
whole supported range. Shares and unit-1 ratios/method are explicit schema metadata
and fingerprint inputs. `record_json` preserves each full canonical document;
readback must match every typed column, not merely parse that JSON.

The publication catalog owns immutable generation rows and COMMITTED/PUBLISHED
journal state. Operational SQLite remains the mutable ingestion store. Published
consumers select only `parquet/current.json`, verify its manifest/files against
catalog facts and never join them to operational Gold as if they were one snapshot.
This local projection is not the T14 research interchange contract.

## SSV-T11 local replay

[Replay contract](replay_contract.md) requires original Bronze, supported parser/
transform versions and a terminal source ledger. Reparse in original sequence
order, reject clock regression, recompute exact versions/membership/results and
compare all operational tables plus Gold. Original audit attempts and source
clocks/UUIDs are preserved after their terminal links are validated; execution
failures are evidence, not newly promoted captures. Unresolved source captures
refuse replay. The empty disjoint destination receives a fresh warehouse identity
and separate replay completion metadata only after a private verified rebuild.
`replay.json` records inventory/state hashes, counts and original knowledge labels.
T10 publication remains explicit and creates new publication event identities.

## SSV-T12 acquisition and derived collection lineage

[Contract](acquisition_contract.md) defines correction overlap, finite resources,
source-owned retries, admission and the separate acquisition journal. A current
successful partition is independent of a later failed network attempt; health
must consult transport evidence as well as terminal ingestion state.

A collection binds two complete agreeing sets of original page captures. Every
page's payload/hash/request/clock/sequence remains immutable. Verification pages
are evidence-only; partial/error evidence never changes membership. The derived
collection manifest has its own capture UUID/clock/sequence and payload hash;
source rows use original offset plus local page row. Provider publication stays
unknown. Complete normalized rows enter the existing atomic membership/version
transaction once; source counts/ratios and source identifiers retain exactness.
Single-response complete partitions keep the original path. Replay must admit the
collection's original parser row/byte profile; publication remains explicit.

## SSV-T13 operations amendment

[Operations contract](operations_contract.md) implements SSV-NFR02/SSV-AC13 for
the selected API profile. The verified2026 FINRA reporting calendar is bounded;
API daily timing stays unknown by default. The daily-file18:00 target is not an
API guarantee. Configured API timing requires separate evidence and pre-release
captures do not satisfy it. ADF remains excluded, while valid admitted TRF empties
remain distinct from missing reports. The Equity-specific API terms add no
dataset-specific retention condition; preserve-all reference accounting is the
sole dry-run policy. No finite deletion/backup policy is approved here.

## SSV-T14 research interchange implementation contract

`finra-short-sale-volume-research/1` is a bounded canonical JSON file selected
from one fully verified PUBLISHED T10 generation, with no pending recovery.
`export-research --destination FILE --output-use PURPOSE --scope SCOPE` checks
the requested audience and explicit `internal_export` grant before source/output
I/O. Invented stores use `output-use=invented_fixture`, carry a distinct fixture
label and never confer provider rights. Expected scope must exactly match the
publication, including disjoint members. No mutable warehouse query is used.

The artifact contains FINRA attribution/source, restricted use labels, publication
identity/hash, the trade-date/cutoff request, coverage and current/prior capture
clocks, research rows and whitelisted version lineage. Quantities and ratios stay
canonical decimal strings, with shares/unit-1 and method labels. First-seen stays
actual local capture time; unknown provider publication time stays null. Missing
reported rows and valid empty remain explicit. Run attempts, access references,
local paths, raw payloads, credentials and runtime configuration are excluded.

The consumer validates the version, exact expected scope, units, rights labels,
decimal text, and lineage before use. A separate invented fixture pins the wire
contract. Output uses an exclusive atomic hard-link publish after private staging
and readback; an identical retry is idempotent, a conflicting existing file is
never overwritten. Destinations inside the source store or symlinked parents
refuse. Source, publication and export byte/row limits are finite and explicit.

Reviewed official [Equity API terms](https://developer.finra.org/specific-terms-equity-data)
and [production dataset documentation](https://developer.finra.org/docs#reg-sho-daily-short-sale-volume)
on 2026-11-15. The selected internal-use profile is unchanged; no redistribution
or downstream application permission is granted by this adapter.

## Branch-review consumer and generation checks

[Review](branch_review.md) tightens SSV-AC14/15 without changing the wire version.
The consumer reconstructs latest value/removal membership at each declared
capture from the exported history; it rejects dropped/invented symbols, stale
versions, contradictory empty claims and origin clock/receipt/sequence metadata.
Archive clocks remain canonical UTC, sequence/row indices fit positive int64,
and raw symbols retain their validated text. Reordered repeats may have a new
observation row index while retaining the original value-version row index.

`export-research --expected-generation-id UUID` optionally binds the read to
one expected current generation. Dagster always supplies its just-published ID.
If another publisher advances the pointer before export reads it, the command/job
refuses before writing an artifact. After the verified read, the frozen selected
rows remain coherent even if another publisher subsequently advances the pointer.


## SSV-REQ13 / SSV-AC16 — Immutable daily publication layout

The [daily partition design](t19_design.md) is implemented with
[synthetic source/wheel/native acceptance](t19_acceptance.md). Content-addressed
date/facility objects and exact generation references preserve prior snapshots,
raw captures, audit and capture-time knowledge. Combined research owns its exact
multi-facility scope. Typed codecs, logical table ordering, source semantics and
native DDL remain unchanged. Captures/membership/audit still grow on no-change
observations while unchanged Silver objects are reused.

The discriminated layout `finra-ssv-daily-partitions/1` retains the existing typed
contract and creates zero frozen snapshot rows. Its bundle references bind exact
object IDs/receipts; owner/receipt/data bytes are immutable and root/catalog bound.
Bundle/owner/receipt JSON is at most64KiB; generation manifests are at most1MiB
and4096 date/facility references. `auto` follows the selected head (legacy for a
fresh store), explicit layout changes create a generation, and explicit historical
reads never repoint current. Recovery uses committed references, not mutable
source data. Missing/corrupt/symlinked/cross-store references refuse.

Source collection and each generation retain finite2m-row/1GiB limits, regardless
of object reuse. T20's10m allowance accounts for active legacy/daily logical rows;
verified retired legacy generations use archive-backed reads. All shared daily
objects/generations remain held. Operative roots retain their current layout;
acceptance performs no live adoption or activation.


## SSV-REQ14 / SSV-AC17 — Active history capacity and snapshot retirement

The user-authorized [T20 contract](t20_retention_design.md) separates a default/
maximum10,000,000 active-publication-row allowance from unchanged per-state/
per-generation and byte limits. Older eligible legacy snapshots can be retired
only after verified durable external archives and immutable receipts. Keep current
plus predecessor and explicit pins. Retain immutable generation rows/manifests,
raw captures, operational source revisions/membership and audits. Archived reads
retain exact generation selection through the compatible reader; health streams
archive checksums and exact residual-row digests. The saved-plan hash guard applies
to every SQL/file deletion. Daily-layout generations and their shared objects are
held; no raw-data deletion or automated expiry is introduced.
