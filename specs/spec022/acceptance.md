# Spec022 acceptance — additional per-pipeline exports

Verified locally on 2026-12-03 on `feat/otc-complete-population-features`, based on
`29ee77f579b5beef5d67559e5ea4389c46ef7220`. Work is uncommitted; no PR or deployment.
The user selected automatic exports after successful runs when enabled in that
pipeline's own configuration. See the [operating guide](../../docs/development/additional_exports.md)
and disabled `config/<pipeline>/exports.example.yml` examples.

All eight implemented producers have independent disabled-by-default settings,
one to sixteen destinations, Parquet by default, and CSV/JSONL alternatives.
The shared writer prepares one bounded set of bytes and publishes independent
atomic generations. Each producer owns its coherent source selection and rights
checks. Native results/audit remain committed if a copy fails; CLI exits nonzero
and applicable Dagster entrypoints identify phase `additional_exports` without
provider retries. NAAIM's research reference and delay rules are retained. ICI
remains permission-gated, NAAIM remains paused, and no runtime config/schedule,
provider data, operational database, credential or user hook was changed.

Observed verification:

- Five export suites: **90 passed**. All eight producers cover successful output,
  disabled behavior and enabled source/destination failures at their actual
  native success boundary. File hashes/mtimes and native result fields are
  compared before/after failed copies. FOMC uses an isolated store/audit fixture.
- Full offline suite: **2,512 passed / 207 skipped**. Ruff lint and format pass.
  Earlier unchanged-native focused regression: 269 passed.
- Shared round trips cover Parquet, CSV and JSONL, exact decimal/date/time/binary
  values and nulls reconstructed from the delivered schema. Tests cover source
  and byte limits, destination independence, previous-pointer preservation,
  safe paths, run binding and source metadata. Config/CLI forwarding and
  Dagster failure/no-retry tests include the reviewed FOMC health-error ordering
  and Presidential invalid-config-before-fetch/normalization corrections.
- Source and wheel build pass. A fresh temporary venv installs the wheel with
  existing dependency site packages; its imported runtime path is checked.
  The installed wheel matches 71 OTC source read/error cases and successfully
  runs AAII/OTC automatic exports in each of three formats to two identical
  destinations (six runs; Parquet defaults when omitted). A seventh installed
  SEC run returns PARTIAL/exit 2 while native status remains SUCCEEDED and its
  immutable native snapshot remains available. [Machine evidence](evidence/verification.json)
  records the actual wheel hash and individual cases.
- Canonical Dagster inventory verifies unchanged: **8 jobs / 8 schedules /
  12 sensors**. No activation is implied by code defaults or these tests.
- Agent-skills and EGM guidance pin checks are part of closeout. QuantSmith's
  external checkout still differs from its pin; 61 pinned Git guidance objects
  were independently verified/read as appropriate, without upgrading its pin.

The native PostgreSQL parity cases are **NOT_RUN/skipped**: no dedicated disposable
server is configured. FOMC's PostgreSQL catalog path is covered with an isolated
boundary fixture rather than a live database; that is not live PostgreSQL proof.
No real-source conformance, provider permission, production run health or
power-loss durability is claimed. Pointer replacement is the export commit point;
its final directory fsync is best effort. Existing manual research exports and
native publication formats remain separate; OTC-T10 typed authoritative snapshots
are still the next bounded OTC slice.

All actual native review returns and finding decisions are retained under
[evidence](evidence/). The pre-implementation design record is historical after
source changes. Final review binds current bytes in `evidence/review.json` after
both fresh read-only personas complete. This is bounded review, with no upstream
full-loop convergence or filesystem/host-isolation claim.
