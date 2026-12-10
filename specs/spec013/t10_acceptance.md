# OTC-T10 typed snapshot acceptance

OTC-REQ10 / OTC-AC10 and common C07 are implemented for invented fixtures on
`feat/finra-immutable-daily-partitions`, from verified base
`84117032bf86554075d021f46e6e558ad82f4cdc`. Resolve the enclosing commit from Git;
this task creates no PR and adds no real-source access or automation.

The [reviewed design](t10_design.md) and [normative schemas](t10_schema.md) define
four exact typed tables, explicit complete partition selection and immutable
frozen Gold. `publication.publish/read/recover` use an independently owned local
artifact catalog for SQLite and native PostgreSQL source roots. Source v2 and
backend identity remain mandatory; source warehouse/native DDL and ingestion code
are unchanged. Reads never initialize or repair; no automatic snapshot is added.
The three explicit [CLI commands](README.md#explicit-typed-snapshots) report
PUBLISHED/no pending as exit0, coherent pending as exit2 and sanitized errors as exit1.

## Actual evidence

- **642 OTC tests passed with disposable PostgreSQL enabled**, including all
  existing OTC regressions and66 new cases. The new suite covers all six profiles,
  exact38-digit quantities and wider aggregates, original tokens/IDs, empty typed
  schemas, full physical-column comparison and corrupt typed columns even when
  canonical row JSON is unchanged.
- Publication tests cover all seven C07 boundaries on both backends, actual
  subprocess `os._exit` at guarded catalog boundaries, verified hot rollback,
  incompatible borrowed journal refusal with unchanged live bytes, and acceptance
  of a compatible journal only when the complete guarded logical state matches.
  No journal provenance or source authentication is inferred.
- Tests also cover unchanged publication idempotency, revision/reversion/removal
  and as-of snapshots, explicit historical reads without pointer movement,
  incomplete/degraded/missing refusal, complete empty, legacy/budget/root/lock/
  symlink rejection before a committed-stage move, typed-buffer budget refusal
  before initial catalog ownership, independent physical-file overflow preflight,
  partial owned-stage cleanup and foreign artifact holds.
  Native outage tests retain SQLite but prove it cannot serve as a fallback.
- [Actual source/wheel conformance](evidence/t10/conformance.json) uses an isolated
  installed wheel (`python -I`) and six invented profiles/18 participants. Source
  and wheel agree across three generations, including native recovery of frozen50
  after newer70 ingestion, followed by wheel publication of current70 and exact
  source readback. All ten native source table hashes stay unchanged by snapshot
  operations, and41 raw files plus the original generation's6 files keep their
  hashes and modification times. The fixture schema is dropped afterward.
- Ruff lint/format, source/wheel build and50 canonical Dagster-documentation tests
  pass; inventory remains8 jobs/8 schedules/12 sensors. Full repository results
  and publication SHA are recorded in the current master handoff.

Bulk fixture roots, logs, wheel environment and the one-off conformance driver
remain ignored under `data/operations/otc-t10-2026-12-09/` or private temporary
storage. The Docker database is dedicated to this task; its schemas and test
container are disposed after validation. No operative OTC root/config was loaded.

## Review and limits

Actual fresh design reports, findings/decisions and explicit design exit precede
implementation under [evidence/t10](evidence/t10/). Design records bind their
historical bytes. Current final native reports and finding decisions are bound by
`evidence/t10/review.json`; the affected T09 input set is included before its
record is rebound, with the superseded record retained. These are bounded persona
reviews, not a claim of full upstream EGM convergence.

Counts are decimal128(38,0), aggregates/fractions decimal256(76,0), dates date32,
observed clocks UTC microseconds, IDs/tokens text. Limits remain10,000 participants,
312 partitions, independent64MiB canonical/Arrow/file budgets,1MiB metadata,
256MiB derivative catalog and100 generations. Caller budgets may lower those
ceilings. Keep source backups, catalog identity/journal/guard and generation files
together; never manually repoint current or delete an unresolved recovery artifact.
This slice preserves every published generation and adds no retention sweep.

OTC-T11 empty-target archived replay is next. Actual provider schemas/coverage,
source vintage reconstruction, live acquisition, research interchange and jobs
remain later tasks. NAAIM's pause and ICI/Presidential source holds remain in force.
QuantSmith's checkout differs from its pin; selected guidance was read from
checksum-verified pinned Git objects without repinning or copying runtime state.
