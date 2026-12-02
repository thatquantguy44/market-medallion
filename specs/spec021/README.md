# Spec 021 — Uniform Elephant-Goldfish agent guidance

Status: implemented on `feat/elephant-goldfish-agent-guidance`;
[acceptance.md](acceptance.md) records verification and remaining review/publication limits.
This is development guidance, not a market-data pipeline.

## Objective and decision

Provide the same offline EGM personas and standards to coding agents in every
checkout. Agent-skills owns engineering execution; QuantSmith supplies quant
expertise; EGM supplies independent design review. Root instructions, numbered
specs, existing user authorization and the master handoff remain authoritative.

Vendor committed guidance from official Google EGM revision
`8b1553f5c6dc84c60b7e065f0040199d72c54c54`, tree
`74d0d2ae13751b241d4830060d4fe704e50674c2`, verified against GitHub.
Include README, LICENSE, TESTING, agents/, resources/, skills/ and docs/ unchanged.
The shared bundle excludes website, adapters, hooks and upstream test runtime.
The subsequent user-authorized EGM-T03 installs the complete native plugin in
host caches; [native setup](../../docs/development/egm_native_setup.md) owns that scope.
This curated Apache-2.0 guidance bundle is portable and independently pinned;
the local source checkout is read-only and unnecessary after export.

## Acceptance criteria

- **AC01:** Offline standard-library verification rejects altered, missing or
  extra snapshot files, unsafe paths and symlinks. Pin revision/tree, individual
  file hashes/modes and complete inventory digest. No auto-refresh or Git needed.
- **AC02:** AGENTS and library discovery route substantive engineering through
  one local protocol; canonical specs/handoffs remain in place. Small text edits
  may use ordinary review. No extra approval where existing authorization applies.
- **AC03:** Independent reviewers read persona, target, standard and selected
  context with fresh conversation state. No parent transcript/private reasoning.
  Missing capabilities, unread files, failures and timeouts remain NOT_RUN.
- **AC04:** A bounded local review record binds target/context hashes, requested
  reviewers, completion, actual native return artifacts and finding dispositions.
  Offline validation rejects stale evidence, omitted/failed reviewers, missing
  reads or unresolved Blocker/Major findings. It cannot prove model quality or
  host isolation. The adapter does not claim upstream full-loop convergence.
- **AC05:** CI checks integrity/evidence and fixture-based failure tests.
  Demonstrate native fresh review in this host and state all verification limits.
  No provider, package runtime, database, schedule or hook changes.

## Plan and files

1. Create `agents/elephant-goldfish-model/` and its lock JSON from Git objects.
2. Create `docs/development/elephant_goldfish.md` and
   `scripts/verify_elephant_goldfish.py`; retain existing snapshot helper reuse.
3. Create `tests/test_elephant_goldfish.py` failure fixtures first; wire AGENTS,
   library docs, README, CI and Ruff exclusions to the new verification command.
4. Review using upstream personas with native fresh agents; resolve findings,
   preserve evidence under this spec and update the handoff.

### Exact file actions

- Create `agents/elephant-goldfish-model/` and
  `agents/elephant-goldfish-model.lock.json` (immutable selected snapshot).
- Create `docs/development/elephant_goldfish.md`,
  `scripts/verify_elephant_goldfish.py` and `tests/test_elephant_goldfish.py`.
- Create `specs/spec021/README.md`, `todo.md`, `acceptance.md` and
  `evidence/` with initial review findings and final native JSON returns/record.
- Modify `AGENTS.md`, `agents/README.md`, `docs/development/agent_library.md`,
  `README.md`, `specs/README.md`, `.github/workflows/ci.yml`, `pyproject.toml`,
  `MANIFEST.in`, `docs/handoffs/project_bootstrap.md` and
  `docs/handoffs/handoff_state.json` for routing, checks and handoff freshness.
- Create `docs/development/egm_native_setup.md`, portable `.claude/settings.json`,
  `agents/egm-native-marketplace/.claude-plugin/marketplace.json`, and sanitized
  native installation/fixture evidence under `specs/spec021/evidence/` for EGM-T03.
- Delete no files. Preserve unrelated untracked `prompts/`.

## Commands and conventions

```sh
python3 scripts/verify_elephant_goldfish.py
.venv/bin/python -m pytest -q tests/test_elephant_goldfish.py tests/test_agent_libraries.py
.venv/bin/ruff check .
.venv/bin/ruff format --check .
python3 scripts/verify_handoff.py --staged
```

Use small typed Python functions and explicit `ValueError` validation, following
existing local-reference checks. Example: `raise ValueError("reviewer incomplete")`.
Focused tests include relocation, content/mode drift, symlinks, failed/missing
reviewers, stale evidence and unresolved findings. Native JSON returns own reads
and findings; a separate ID-keyed resolution overlay cannot omit a finding.
Reviewer identities/artifacts are distinct. EGM rejects internal symlinks before
calling the shared digest helper, which otherwise permits safe symlinks. Run full offline regression.

## Boundaries

Preserve upstream bytes/licensing, source-access holds and pipeline behavior.
Native plugin installation and model-backed fixture tests are authorized under
EGM-T03. Never replace global hooks, copy sibling secrets/config/history/runtime state,
auto-upgrade pins or claim every agent host was tested. Explicit upstream skills
retain their own design/approval gates when invoked; the local adapter invokes
personas directly and exits review before implementation. User authorization
and root instructions take precedence over library recipes.

The ordered plan above and [todo.md](todo.md) govern implementation.
Acceptance evidence will be recorded in `acceptance.md`.


## EGM-T03 native acceptance

The user authorized full plugin installation and native tests. Codex is the
selected live host. EGM 0.1.1 must be enabled from the same upstream commit, its
111 shared guidance hashes must match, and real upstream isolation and
brainstorm/draft/review fixtures must complete. Record actual model/client/test
versions, reviewer completion, artifact identity and unsupported claims. Keep raw
account-bearing traces private and publish sanitized evidence only. Claude may
be structurally installed, but a signed-out host is NOT_RUN for live tests.
The user selected Codex instead of signing in to Claude; no Claude live pass or
cross-host support is implied. Existing pipeline/source-access holds persist.
