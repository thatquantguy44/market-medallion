# Project Agent Guidance

Read `README.md`, `docs/pipelines.md`, `specs/spec001/README.md`, and
`docs/handoffs/project_bootstrap.md` before substantive work. Keep implemented
slices distinct from planned connectors; use the current handoff for status.

The current priority queue, active work, last verified commits/PRs and next
bounded tasks live in the [master handoff's current panel](docs/handoffs/project_bootstrap.md#agent-start-here).
Dated checkpoints below that panel are history. At implementation start, record
the bounded task and active branch/PR. When priorities, scope, work status,
commit/merge status or next actions change, update the panel before handing off;
include verified SHAs, checks/evidence, blockers and exact pickup instructions.
Update owning specs/registers too when their facts change, and preserve the dated
handoff history. Never infer current runtime health from an old checkpoint.

Handoff freshness is checked by `python3 scripts/verify_handoff.py` and in CI.
After editing the current panel, stage all intended changes, run
`python3 scripts/verify_handoff.py --refresh --summary "Describe the actual review"`,
stage `docs/handoffs/project_bootstrap.md` and `docs/handoffs/handoff_state.json`,
then run `python3 scripts/verify_handoff.py --staged` before committing. Refresh
acknowledges the index only. Meaningful source changes need a current-panel update;
a timestamp/history-only change is insufficient. See
[the freshness guide](docs/development/handoff_freshness.md). Existing user Git hooks
remain in place; do not replace a global hooks configuration to install this guard.

For the AAII slice, also read `specs/spec002/README.md`, `specs/spec003/README.md`, and
`docs/handoffs/aaii_checkpoint.md`. The checkpoint defines the next bounded scope;
do not restart from Spec 001's original CFTC-first plan.

Read `agents/README.md` for the available agent libraries and task routing:

- **agent-skills** is the repository-local snapshot at `agents/agent-skills/`,
  pinned in `agents/agent-skills.lock.json`. For non-trivial engineering work,
  first read `skills/using-agent-skills/SKILL.md` inside that snapshot, then only
  the workflow skills it routes to. Verify with
  `python3 scripts/verify_agent_skills.py`; no refresh or initialization is needed.
- **QuantSmith** is available through `agents/quantsmith.reference.json`, a
  revision/checksum pin to the existing local checkout. Resolve/verify with
  `python3 scripts/verify_quantsmith.py`; override its configured location with
  `MARKET_MEDALLION_QUANTSMITH_PATH` or `--path`. For quant/data/provider/pipeline
  work, also read its engineering principles, spec-driven workflow and agent
  catalog, then use the relevant pinned specialist instructions listed in
  `agents/README.md`. It should be leveraged where its expertise fits the task.
- **Elephant-Goldfish Model (EGM)** is the pinned, offline guidance bundle at
  `agents/elephant-goldfish-model/`, with pin
  `agents/elephant-goldfish-model.lock.json`. For non-trivial engineering,
  read `docs/development/elephant_goldfish.md` before implementation and run
  `python3 scripts/verify_elephant_goldfish.py`. Follow its bounded design review:
  delegate read-only `codebase_details` and `implementation_readiness` personas
  with fresh conversation contexts, explicit targets/standards/reading lists and
  no parent transcript. Record actual native JSON returns and finding decisions
  under the owning spec. Validate with `--review <record.json>`. Missing fresh
  delegation or incomplete reviewers are NOT_RUN; never simulate a Goldfish or
  count an unfinished review as passed. Agent-skills still owns execution and
  QuantSmith supplies domain guidance. The curated bundle itself is not plugin
  installation. Native EGM is installed and live-tested in Codex separately;
  see `docs/development/egm_native_setup.md` for the pinned setup, fresh-session
  discovery, actual test evidence and host limits. Explicit native skill requests
  use their upstream phase/approval rules under current user/root authority;
  retain canonical numbered specs and the master handoff. Installation alone
  does not establish native workflow or isolation support.

User and repository instructions/specs take precedence over library guidance.
Keep this repository's spec conventions, overlapping revision refreshes and
capture-time first-seen semantics when generic recipes differ. QuantSmith is a
read-only external guidance reference; its repo-local hooks/setup and its own
agent-skills bundle do not replace this repository's setup. The agent-skills
root `AGENTS.md` governs work inside that vendored snapshot only.

Preserve the manifest-driven medallion layout and pure-Python core. Characterize
behavior with offline fixtures before changes to data semantics. Preserve raw
payloads, identifiers, publication timing, and observed revisions. Verify
provider schemas and access policies from official documentation before coding.

Keep this project independent of sibling repositories. Never copy their secrets,
runtime config, databases, Git history, or deployment identifiers. Do not edit
vendored files; pin upgrades in a dedicated reviewed change following
`docs/development/agent_library.md`.

Every implemented pipeline MUST own a separate snake_case subpackage under
`src/market_data_pipeline/pipelines/<pipeline_name>/`. AAII lives in
`src/market_data_pipeline/pipelines/aaii/`. Create all future pipeline
implementations in this `pipelines/` namespace; do not add provider packages
directly under `src/market_data_pipeline/`. Keep provider schemas, manifests,
acquisition, warehouse adapters, operations and Dagster assets inside that pipeline. Use `shared/`
only for provider-independent helpers. Read `docs/development/pipeline_layout.md`
for import changes. Update the master register `docs/pipelines.md` whenever a
pipeline's scope, package, implementation or deployment status changes.

Outbound HTTP must use the run-scoped settings/client in `shared/http.py`.
Read `docs/development/outbound_http.md`: select/probe once after provider access
gates, reuse that client for the run, preserve source-owned retries and raw
capture, and keep local/replay/health paths free of network probes. Future HTTP
adapters must expose the same pipeline-owned `network` settings. Never install
a process-global opener or log proxy URLs/credentials.

## Dagster documentation

Read [DAGSTER.md — canonical master guide](DAGSTER.md) before changing Dagster
jobs, schedules, sensors, root composition, launch configuration or activation
controls. It is the only master inventory; the old deployment register is a
compatibility pointer. README links here rather than maintaining another list.

Update `DAGSTER.md` in the same change when adding, removing, renaming or changing
job/schedule/sensor behavior, cron/time zone, default status, config paths or
activation gates. Keep README/AGENTS navigation pointing at the master document;
update `docs/pipelines.md` and the current handoff when scope/deployment facts
change. Distinguish code defaults from dated observed instance state. Preserve
explicit user holds, including NAAIM's pause, and do not activate automation while
maintaining documentation. Run `.venv/bin/python scripts/verify_dagster_docs.py`
and its focused tests; CI compares the inventory with actual composed definitions.
