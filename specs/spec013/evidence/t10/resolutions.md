# OTC-T10 bounded design findings

Actual initial fresh reviewers /root/otc_t10_design_codebase and
/root/otc_t10_design_readiness completed before implementation.
OTC-T10-CB-01 / IR-T10-01: the normative t10_schema.md now lists every ordered
column, nested child, nullability, source path and exact metadata value.
OTC-T10-CB-02: design now labels every created/modified file and bounded increment;
no source warehouse/native adapter, ingestion, exports or shared file is changed.
IR-T10-02: independent durable identity, immutable pre-open probing, owned
transaction guards and copy-only rollback/fingerprint validation precede live
SQLite recovery; foreign catalog/journal refusal tests must prove unchanged bytes.
IR-T10-03: complete API signatures/envelopes and CLI selectors/exits distinguish
COMMITTED readable content, pending recovery, PUBLISHED and NOT_PUBLISHED.
All fixes are within the user-authorized typed-snapshot scope. No core code has
been written; fresh re-review is required before design exit/implementation.

Second fresh design round: readiness returned clean. Codebase finding
OTC-T10-CB-R2-01 correctly distinguishes proven logical recovery state from SQLite
journal provenance, which its format cannot authenticate. The design now accepts
only guarded before/after state with matching independent identity/schema, rejects
incompatible recovery without live writes, and explicitly tests the compatible
foreign-journal/equivalent-state case. No SQL/file guard or identity check is removed.
OTC-T10-CB-R2-02 is fixed by explicit CLI exit2 for PUBLISHED plus pending newer
recovery. These are within the authorized C07 contract; fresh re-review follows.

Actual final fresh /root/otc_t10_design_final_codebase and /root/otc_t10_design_final_readiness completed and returned no findings. design_review.json binds the current exact design/schema/source inputs; implementation now begins under continuing user authority.

## First final implementation review and corrections

Actual fresh /root/otc_t10_implementation_codebase and
/root/otc_t10_implementation_readiness completed their reviews. Their own native
return artifacts preserve the complete reported findings and read paths.
OTC-T10-ICB-01 / OTC-T10-IIR-001: fixed by validating both generation parents
before any directory move in _finish. The committed-stage symlink regression
first failed with a moved stage/external generation; it now requires unchanged
owned stage, external directory and source bytes on refusal.
OTC-T10-ICB-03: fixed by preflighting aggregate typed Arrow buffers before initial
catalog ownership and before a new stage. The independent body-fits/Arrow-exceeds
regression first exposed catalog artifacts and now requires no parquet directory.
OTC-T10-ICB-02 / OTC-T10-IIR-002: fixed current root/spec/register summaries and
physical package inventory to T01–T10 implemented / T11 next. Dated checkpoints
remain history. These decisions are within the user-authorized T10 scope, not
waivers. Fresh current-byte final review is required after these changes.
Design_review.json is now a historical pre-implementation binding; the final
review owns current changed CLI/contract bytes.

## Encoded file budget correction

Actual fresh /root/otc_t10_corrected_readiness returned clean. Actual fresh
/root/otc_t10_corrected_codebase reported OTC-T10-FCB-01 (Major): encoded Parquet
schema/footer overhead could exceed a budget that fits canonical/Arrow content,
with physical checks after ownership/stage writes. Fixed within authorized scope:
_render encodes all files through a bounded in-memory stream before filesystem
writes; publish preflights canonical, Arrow and actual encoded budgets before first
ownership or a new stage. The independent complete-empty regression first failed
and now requires no parquet artifacts on physical overflow. Native-author JSONs
remain unchanged. A fresh final review must cover this corrected codec/protocol.
