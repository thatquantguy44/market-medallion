# SSV-T17/T18 bounded backfill acceptance

## Capacity preparation

Branch `manual_jobs_2026_12_04`, operational-notes baseline
`a352fca081f24971d3d63a431b67f51bce687dff`.
The [design](backfill_2026_11_10_12_03.md) defines the user-selected range and
finite limits. Existing YAML defaults remain250000 rows /128MiB; explicit native
publication permits2m rows /1GiB, operational integrity reads2m rows /2GiB,
warehouse1m versions. Native read budgets flow through both export selections;
independent output delivery limits and source/generation gates remain enforced.

Verified:17 new invented capacity tests; final focused FINRA/Dagster documentation
suite823 passed /24 optional skips; full offline2529 passed /207 optional skips;
Ruff lint/format and canonical8 jobs /8 stopped schedule code defaults /12 sensors.
The optional integration skips are not a new isolated PostgreSQL parity claim.
The real bound primary was read successfully using the explicit larger health
budgets with existing published generations; API release timing stays UNKNOWN.

The source-only FINRA backup preserves218 files /205437776 bytes and a28730091-byte
custom schema/data dump, SHA256
`e5cd13c73b27813c9829b292db29d66835c838d0d4652b53f4d796a2aaceaedf`.
All10 table fingerprints matched an actual disposable-database restore, then that
database was removed. Two initial restore checks used the restricted source role
and failed on schema access; both are retained. Verification used the backup-owner
login without the source role startup option, with no primary privilege changes.
Baseline native relation storage263667712 bytes; free disk142764568576 bytes.

Actual findings and fixes are retained in
[evidence](evidence/backfill_2026_11_10_12_03/resolutions.md). Final source/export review binds47 unchanged inputs with actual retained findings;
a separate9-input fresh documentation review verifies the corrected runbook.
Both bounded records verify, as does the30-input Spec022 rebind. No upstream
full-loop convergence is claimed. Live acquisition status is recorded below; the original
[November9 delivery](acceptance.md) remains separate.

## Selected historical acquisition

NOT_RUN. Target Nov10–Dec3,2026, all three admitted TRFs:17 new trading dates /
51 new partitions; final expected18 dates /54 partitions including Nov9.
No schedule/sensor/daemon/Slack activation is authorized by this operation.
Private operational scripts/config/evidence are retained in
`data/operations/finra-backfill-2026-11-10_12-03/`; no credentials or raw payloads
are committed.
