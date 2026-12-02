# Spec 021 acceptance

Branch: `feat/elephant-goldfish-agent-guidance`, based on verified main
`6cbf5595e4c3a0e3cb78f38ef1c72a81c9285405`. The user authorized commit/push on 2026-12-01. Implementation commit
`ea5d9a38dffac860c17ceee06f4c3b19d5dfaac0` is pushed to the same-named origin branch;
publication head `9da502583541b0872677086f0ccf404d622c5fe9` was merged in [PR34](https://github.com/thatquantguy44/market-medallion/pull/34)
as `6ba9b8815230a9af3fc7218259f598138ff5cf38`. The current checkout is main. This is agent development tooling only.

## Implemented

- 111 unchanged Apache-2.0 guidance files from official Google EGM revision
  `8b1553f5c6dc84c60b7e065f0040199d72c54c54`, tree
  `74d0d2ae13751b241d4830060d4fe704e50674c2`, verified through GitHub.
- Root agent routing, the library register and maintenance guide reference one
  bounded review protocol. Numbered specs and the master handoff remain canonical.
- Offline standard-library snapshot verification reuses the existing digest helper
  after rejecting every symlink/Git metadata entry. Content/mode/inventory drift fails.
- Native JSON returns own completion, reads and immutable finding IDs. The separate
  disposition overlay cannot omit native findings. Identity, report, read coverage,
  input/report hashes and explicit decision-field rules are validated.
- CI runs snapshot and native policy-record verification; source distributions
  include the guidance and verifier without adding a runtime package dependency.

## Verification performed

- Initial failing-test baseline: missing verifier import, before implementation.
- Focused EGM/reference checks: **45 passed** (40 new EGM cases and 5 existing references).
- Full offline regression: **2,332 passed / 206 optional skips** in 61.45 seconds.
- Ruff lint and format checks passed (380 files checked).
- Existing agent-skills pin: 188 entries verified; both Node skill/link validators passed.
- Canonical Dagster inventory: eight jobs, eight schedules and twelve sensors verified.
- Initial native design review: both independent reviewers completed; four Major
  findings and two duplicate symlink Nits were repaired before final review.
  See [initial review](evidence/initial_review.md).
- Initial bounded policy review: `/root/egm_final_codebase` and
  `/root/egm_final_readiness` completed with no findings, dispatched directly with
  `fork_turns: none`. Their actual JSON returns are retained for history; the
  12-input content binding passed at that checkpoint. The current 16-input
  review record for EGM-T03 is described below.
- Source/wheel build passed using the project virtual environment. Extracted source
  at `/private/tmp/market-egm-build-tfbk6qwr/source/market_medallion-0.1.0`
  independently verified the 111-file pin and both native returns. Wheel inspection
  confirms no `agents/` runtime payload. A first invocation resolved Python to its
  base interpreter, which lacked `build`; rerunning through `.venv/bin/python`
  corrected that command-environment error.
- Staged handoff freshness passed with status **FRESH**, next gate ICI-T01.
  The metadata acknowledges the staged source inventory; publication status is
  recorded separately in this acceptance and the master handoff.

## Limits

The unchanged upstream snapshot retains trailing whitespace in
`docs/designs/architecture.md:158` and a blank line at EOF in
`docs/designs/drift_report.md`. An unrestricted staged `git diff --check` flags
those upstream bytes. Repository-owned changes pass the same check excluding
`agents/elephant-goldfish-model/`; the pinned guidance was not reformatted.


Offline checks validate structure/integrity, not model quality, reviewer honesty
or the truth of authority assertions. Native agents are launched with
`fork_turns: none`, which excludes parent turns; no instruction-file/memory
isolation probe or cross-host/plugin-install test is claimed. This adapter is a
bounded persona review, not upstream multi-stage convergence. Upstream workflows
retain their own gates if explicitly invoked.

The initial bounded adapter made no market-data provider requests, data migrations,
database/job/schedule changes, Slack messages, plugin/global-hook installation or
sibling runtime/configuration changes. The authorized native follow-up is below.
Untracked `prompts/` is retained. ICI rights remain pending and NAAIM remains paused;
OTC-T09 remains the next standing source build after this tooling task.


## Authorized native follow-up: EGM-T03

Complete EGM 0.1.1 is installed and enabled in Codex CLI 0.160.0 at the same
source SHA. All 111 installed guidance hashes match and eight skills are present.
Both upstream native tests passed: **2 passed in 264.71 seconds**, Python 3.12.0,
pytest 8.4.2, default model `gpt-6.1-terra`. The isolation test has actual UNKNOWN
child evidence; the design workflow completed 17/17 native reviewers and produced
all required artifacts, with final design/draft byte identity and no Python code.
See [sanitized native evidence](evidence/native_installation.json) and
[native setup](../../docs/development/egm_native_setup.md).

Claude Code 2.1.296 has the full project-scoped plugin and matching 111 guidance
files; its native manifest validates and eight skills are visible. Ten adapter
files exist but the component inspector reports zero agents; registration is
unverified. Claude is signed out, and the user requested Codex for live testing.
Claude live workflow/isolation is NOT_RUN. No login or unsupported host pass is
claimed. The shorthand commit-ref install failed; a repo-owned SHA-pinned catalog
installed successfully. Project settings use a relative path, not personal state.

The native tests consume normal authenticated model quota in private synthetic
workspaces, with upstream fixture approvals simulated upfront. They do not prove
interactive gates, instruction-file exclusion, all reviewer semantic reads,
model quality, or every host. Raw traces remain private; nine unmodified synthetic
Markdown artifacts and their hashes are retained. The refreshed bounded policy review completed with two fresh reviewers and no
findings, binding all 16 selected policy/setup inputs. This current record is
separate from the native full-workflow test evidence.


Updated source/wheel packaging passed after EGM-T03: portable project settings,
native catalog, setup documentation and sanitized native evidence are present
in the source distribution. Its extracted verifier independently validates all
111 guidance files and the current 16-input review. The runtime wheel contains
no `agents/` or `.claude/` payload. Focused regression remains 45 passed; lint
and formatting pass. No Python implementation changed in the native follow-up,
so the earlier 2,332-pass full offline regression is not represented as a new run.


## Publication and next slice

EGM-T01–T03 are complete. Implementation `ea5d9a38dffac860c17ceee06f4c3b19d5dfaac0`
is committed and pushed; local HEAD matched the live origin ref after push.
The branch tracks `origin/feat/elephant-goldfish-agent-guidance`; publication
metadata was followed by PR34 merge `6ba9b8815230a9af3fc7218259f598138ff5cf38`.
Independent root and fresh-agent PR review found no merge blockers; both push
and PR CI checks passed at the reviewed head. The EGM branch is complete; next
source build is Spec013 OTC-T09 on a separate branch from updated main. ICI-T01's
source-owner/operation-specific permission gate remains unresolved.


Remote implementation CI observation: the push handoff-freshness workflow passed;
Python/warehouse checks were still running when the publication note was prepared.
Check the latest branch head separately. No PR, merge, or provider/runtime change
was performed by the commit/push request.


## PR34 review and merge completion

See [review closeout](evidence/pr34_review.md). GitHub recorded the owner merge
while independent review was running; that review then completed without
Critical/Required findings. The source pin, selected policy inputs/returns and
all nine fixture-copy hashes/sizes match. Fixture-copy enforcement remains a
manual evidence check rather than a claimed bounded-CI guarantee. No extra native
workflow/model call or Claude verification was represented as run during review.
Local main was synchronized; this documentation-only closeout records actual
merge status and preserves OTC-T09/ICI/NAAIM pickup and holds.
