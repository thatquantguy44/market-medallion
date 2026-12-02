# Native EGM setup and verification

## Installed and tested

Codex CLI 0.160.0 has complete EGM **0.1.1**, enabled as `egm@egm`.
The official marketplace is pinned to source commit
`8b1553f5c6dc84c60b7e065f0040199d72c54c54`, matching the repository's shared
guidance bundle. All 111 guidance hashes match the installed cache; eight skills
are present. Complete native runtime files live in the coding agents' caches;
the repository retains its curated guidance bundle and the small setup catalog.

Both upstream Codex live tests passed in 264.71 seconds with `gpt-6.1-terra`:

- Parent-turn isolation: a real fresh native child returned UNKNOWN and its
  transcript did not contain the parent-only marker.
- Brainstorm, draft and review: 17 native reviewers launched and completed;
  installed skills were actually read; the brief/draft/final and five nontrivial
  stage reports exist; the final design equals the reviewed draft byte for byte;
  no Python implementation was written.

[Sanitized evidence](../../specs/spec021/evidence/native_installation.json) records
versions, results, limits and hashes of the saved synthetic design artifacts.
Raw account-bearing session traces remain private. Reports exist in the native
stage order, but the upstream test does not independently prove every stage's
semantic quality or all required reads inside every reviewer. Interactive
approvals were simulated upfront only for the fixture. Instruction-file/memory
exclusion and other hosts remain unverified. This native test is separate from
the repository's bounded two-persona policy-review record.

## Repeatable Codex installation

From the repository root, use the real installed CLI (check `codex --version`):

```sh
codex plugin marketplace add google/elephant-goldfish-model --ref 8b1553f5c6dc84c60b7e065f0040199d72c54c54 --json
codex plugin add egm@egm --json
codex plugin list --marketplace egm --json
```

Restart the coding-agent session after installation. Select the installed EGM
skill from that session's inventory; use its resolved installed paths rather
than a guessed cache version. The native CLI tests use fresh `codex exec`
sessions, so discovery was tested after installation. Installation into this
CLI does not establish installation into every separate desktop/cloud surface.

For repeatable live testing, export/clone that exact upstream commit to a private
temporary directory, then run its test file using the project Python environment:

```sh
EGM_CODEX_LIVE=1 .venv/bin/python -m pytest -c <exact-upstream-checkout>/pyproject.toml --rootdir <exact-upstream-checkout> -v <exact-upstream-checkout>/tests/integration/test_codex.py
```

Replace the bracketed directory with the actual pinned checkout path. The suite
uses normal Codex authentication/model quota, temporary uniquely named plugin
registrations and a synthetic design-only workspace. It removes only those
temporary registrations afterward, preserving the installed `egm@egm`. The tested
runner used Python 3.12.0 and pytest 8.4.2; upstream declares pytest 9.0.3 in its
test dependency group. No account credentials are copied to the fixture.

## Native workflow in this repository

Follow [the shared protocol](elephant_goldfish.md) and root AGENTS first. For an
explicit native brainstorm/draft/review request, invoke the installed skill and
retain its upstream approval/phase rules, subject to current user/root authority.
Pass `EGM artifact directory: specs/<owning-spec>/evidence/egm` in that request,
substituting the actual owning numbered spec. Use returned paths for later
stages. Keep the approved canonical spec/plan/tasks and master handoff in their
existing locations. Do not create another priority queue or overwrite a canonical
spec without review. Leave the design workflow before authorized implementation.

Native stage Markdown reports are not bounded-review JSON. Do not label the
bounded checker as proof of full native convergence. Model execution evidence,
artifact existence, isolation, approval behavior and quality are separate claims.
The existing offline pin and policy-record checks remain the common baseline.

## Claude Code: installed, live test deferred

Complete EGM 0.1.1 is installed and enabled in this repository as
`egm@market-medallion-egm`. `.claude/settings.json` uses a relative catalog path;
`agents/egm-native-marketplace/.claude-plugin/marketplace.json` pins the official
plugin source with `sha`. No personal paths or credentials are checked in.

```sh
claude plugin marketplace add ./agents/egm-native-marketplace --scope project --json
claude plugin install egm@market-medallion-egm --scope project --json
claude plugin list --json
```

The installed 111 guidance files match, eight skills are visible, and the native
plugin manifest validates. Ten adapter files are physically present, while
`claude plugin details` reports zero agents; native registration is unverified.
Claude is signed out and the user selected Codex for live verification, so no
Claude workflow/isolation pass is claimed. A future signed-in run should test
actual registration and EGM's upstream `tests/integration/test_claude.py` probe.

The tested Claude CLI's shorthand marketplace `#<commit>` path failed because
it attempted to clone the SHA as a branch. The local catalog's plugin-source
`sha` installed successfully. Its CLI may rewrite the project catalog declaration
to an absolute path during registration; retain `./agents/egm-native-marketplace`
in committed settings. Avoid floating upgrades or replacing global hooks.
