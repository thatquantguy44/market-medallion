# Spec022 bounded review finding decisions

Initial fresh native reviewers read the proposed contract before implementation.
All initial findings have disposition fixed, authority within_authorized_scope:

- EXP-CD1-001: Reg SHO is SUCCEEDED warehouse promotion, not a nonexistent native
  publication generation. Bind one coherent membership/coverage read to the
  triggering capture cutoff, then derive episodes.
- EXP-CD1-002: added shared/eight-adapter/config/CLI/Dagster file-action inventory
  and the exact source-owned success hooks, keeping FINRA ingest-only separate.
- EXP-IR1-001: specified native Arrow schemas for typed producers and the explicit
  row_index/record_json Arrow schema for rich JSON-native records. Each record
  remains completely recoverable, including nested coverage/exact ratios, and
  empty output has a stable schema. Presidential artifact inventory is retained
  without copying raw evidence. This deliberately avoids inferred numeric types;
  native producer publication formats and existing typed tables are unchanged.
- EXP-IR1-002: FOMC export occurs outside the inner primary failure/audit handler;
  CLI/Dagster enforce the returned export result after the completed operation.
- EXP-IR1-003: manifest is the schema sidecar; specified encoding keys, CSV null/
  escaping, JSONL numeric rules and total bytes including source/schema/manifest/
  pointer. Bounded temporary serialization precedes every destination write.
- EXP-IR1-004: every producer now has an immutable reference, cutoff/transaction
  or source-lock policy. Changed generation selection fails rather than exporting
  another run. Add injected-selection-change and failure-preserves-audit tests.

Evidence: revised README's Resolved producer contracts/file actions and Text
sidecar/budget sections. Fresh review must bind those changed bytes. No successful
upstream full-loop workflow or filesystem/host isolation is claimed here.

EXP-CD2-001 / EXP-IR2-001: fixed within_authorized_scope. Presidential table names
replace native selectionKey hyphens with underscores; metadata retains the exact
original key-to-table binding. Both baseline and full-bundle tests must assert it.
The shared naming rule is unchanged. A fresh scoped correction review reads the
complete updated target and native Presidential publication before implementation.

EXP-CD3-001 / EXP-IR3-001: fixed within_authorized_scope. Exactly one file per
producer table uses <table_name>.<file_type> (parquet/csv/jsonl), descriptors are
sorted by table name, and the filename stem is the table identity. The shared
format tests read this contract. This is a documentation clarification, with no
production implementation started and no changed source/admission semantics.

Both fresh final design reviewers completed with no findings. The design record
verified before implementation. Exit design review; begin authorized EXP-T01.
Changed source/context bytes will receive a separate final implementation review.

EXP-IIR1-001: fixed within_authorized_scope. Added 24 actual native-boundary
cases across all eight producers, with disabled/source/destination failures and
before/after committed-file hashes/mtimes plus unchanged native result assertions.
Added the remaining four Dagster failure/forwarding fixtures, six runtime-loader
fixtures, and CLI checks so all eight user entrypoints now cover automatic
settings and nonzero copy-failure reporting. The added SEC CLI regression failed
because its early SUCCEEDED return preceded export enforcement; fixed that early
branch and preserved the completed native status. Expanded export suite: 87 pass.

EXP-IIR1-002: fixed within_authorized_scope. Threshold source metadata now keeps
provider/market/source_page objects matching the native research artifact, with
an integration assertion. No provider selection, request, schema or access gate
changes. Corrective inputs receive fresh final review; prior native policy/T09
inputs are unchanged by these two fixes and retain their completed whole-branch
review evidence, with these findings explicitly resolved rather than omitted.

EXP-FCD-001 / EXP-FIR-001: fixed within_authorized_scope. FOMC skips post-run
health when the completed operation already reports failed additional exports,
so Dagster retains phase additional_exports, the safe delivery report and no
provider retry. The regression covers health configured to succeed or raise,
asserting it is never called after delivery failure and native status is intact.

EXP-FIR-002: fixed within_authorized_scope. Presidential validates the optional
export document at the beginning of live_fetch and independently at the beginning
of live_publish, before source selection/normalization. Wrong-pipeline config tests
for both entrypoints forbid fetch, ingestion and review lookup; all are untouched.

EXP-FCD-002: fixed within_authorized_scope. Added the actual Spec022 acceptance
record with observed verification and limitations. The latest corrected native
returns are retained unchanged in meaning; final fresh reviewers read the changed
source, regressions and acceptance before final record binding.
