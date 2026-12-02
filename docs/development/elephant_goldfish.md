# Elephant-Goldfish review in MarketMedallion

## Decision and scope

Use the pinned **guidance bundle**, not a personal plugin installation, as the
shared reference. Every checkout includes identical personas, standards and skill
text under `agents/elephant-goldfish-model/`. The bundle contains upstream README,
LICENSE, TESTING, agents/, resources/, skills/ and docs/, unchanged at commit
`8b1553f5c6dc84c60b7e065f0040199d72c54c54` (Apache-2.0). It excludes the website,
installers, hooks, host adapters and upstream test runtime. It is not an installed
plugin and does not make slash commands available automatically.

[AGENTS.md](../../AGENTS.md) is the canonical entry point for every coding agent.
Hosts that do not discover it must be explicitly given that file. Do not assume
all hosts automatically discover repository-local skills. Read this protocol,
then only the relevant upstream personas/standards. Agent-skills owns execution;
QuantSmith owns relevant quant expertise; EGM provides independent design review.
User and repository instructions take precedence over library recipes.

## Native installation

The user separately authorized complete native EGM installation after this
bounded adapter was built. [Native setup](egm_native_setup.md) records the
pinned Codex installation, successful upstream live fixture, repeatable commands
and the installed-but-unverified Claude state. Native runtime files live in
host caches; this repository's 111-file guidance bundle remains unchanged.
Use the installed skill inventory for explicit native workflows, preserving
upstream gates and current user/root authority. Keep its Markdown stage evidence
separate from this adapter's bounded JSON record. This shared protocol and the
numbered specs/handoff remain the cross-agent baseline.

## When to review

For non-trivial code, architecture, schema, temporal semantics, source admission,
security or workflow-policy changes, create/update the owning numbered spec and
plan, then complete independent review before implementation. A correction to an
already reviewed design needs review of the changed scope. Small text-only edits
with no changed behavior can use ordinary review; record that choice in the
handoff when it matters. Tests and code review still apply to implementation.

Use the existing `specs/specNNN/` for requirements, plan, tasks and evidence; use
`docs/handoffs/project_bootstrap.md#agent-start-here` for current state. Do not
create a competing designs directory, root draft or second priority queue.
EGM does not change user holds, authorize source access or activate automation.

## Bounded repository review

This adapter uses upstream personas directly. It is a **bounded persona review**,
not upstream `egm-review`, `egm-review-loop`, or a claim of full-loop convergence.
Invoking those complete skills separately retains their interactive gates and
convergence rules. Do not silently translate an incomplete loop into acceptance.

1. **Elephant prepares:** record bounded scope, branch/PR, requirements, acceptance
   criteria, affected files and verification commands. Select target documents,
   standards and the smallest sufficient reading list. Use file paths, not the
   parent conversation, private reasoning or answers missing from the document.
2. **Goldfish reviews:** directly dispatch the upstream `codebase_details` and
   `implementation_readiness` personas in separate fresh conversation contexts.
   Each must read its persona, all targets/context and its standard before
   findings. Persona paths are `agents/elephant-goldfish-model/agents/<name>.md`.
   Select the owning spec as a local standard, with relevant upstream standards
   where needed. Reviews are strictly read-only; no fixes or nested delegation.
3. **Isolation:** inspect the actual host API. In Codex's exposed collaboration
   tool use `fork_turns: "none"`; where `fork_context` exists use false. Other
   hosts must offer equivalent fresh delegation. Set no parent-history fork.
   Fresh conversation does not prove filesystem, project instructions or memory
   are isolated. Reviewers must not retrieve history/memory. Record those limits.
4. **Collect actual returns:** wait for each native reviewer. Require the files
   it actually read and scoped findings with severity Blocker, Major or Nit. A
   launched agent is not completed. A failure, timeout, inaccessible required
   file or absent fresh-context tool means NOT_RUN. Retry a failed reviewer once;
   a second failure remains incomplete. Do not simulate Goldfish in the parent.
5. **Resolve:** give findings stable IDs and record disposition plus rationale:
   fixed, contested, accepted_risk or open. Fix within authorized scope; ask the
   user for decisions only when missing authority/requirements are material.
   An unresolved Blocker/Major, missing reviewer or unread input blocks acceptance.
   Accepted risks/contests need an explicit rationale and user decision where
   the decision exceeds existing authority. Never invent an approval.
6. **Changed inputs:** re-review the changed target/context with fresh reviewers;
   a content change invalidates the prior record. The final record binds the
   exact bytes actually reviewed, including upstream personas/standards. Retain
   prior findings in the report. A bounded pass makes no convergence claim.
7. **Exit review:** record the outcome and leave the design phase explicitly
   before implementing. Upstream design-only instructions do not govern a later,
   user-authorized implementation phase. They cannot override root instructions.
   Run implementation tests, lint and relevant checks, reconcile owning docs and
   the master handoff, refresh/stage handoff metadata under its normal rules.

Without fresh delegation, document the incomplete review and continue only
independent preparation. Dependent implementation needs a completed review or
an explicit user exception, recorded as a waiver rather than a successful review.
Existing user authorization persists; review does not add deployment authority.

## Review record and verification

Store the review JSON and each actual native JSON return under the owning
spec's `evidence/`. The record has schema_version 1, kind `bounded_persona_review`,
nonempty targets and context path lists, an `inputs` SHA-256 map covering those
files plus personas/standards, and requested_reviewers with exactly
`codebase_details` and `implementation_readiness` once each.
Each reviewer record contains name, the matching pinned persona path, standard,
fresh_context true, native_agent_id, report, report_sha256 and resolutions.
Names, native IDs and report paths must be distinct, with exactly one record per
requested reviewer. Inputs and reports use safe, regular repository-relative files.

The **actual native JSON return** owns status (`completed` or `not_run`),
read_paths and findings. Each finding has id, severity (Blocker/Major/Nit), scope
and message. The verifier parses that saved return directly; it never trusts a
second parent-written list of reads/findings. Resolutions are a separate map
keyed by every and only native finding ID, with disposition, rationale, authority
and evidence strings. Missing/unknown IDs fail, so a Major in a native return
cannot disappear from acceptance by omission from a summary.

| Disposition | Acceptance rule | Decision evidence |
| --- | --- | --- |
| fixed | Pass after changed inputs receive fresh review | Nonempty rationale/evidence; authority `within_authorized_scope` |
| contested / accepted_risk | Pass as an explicit, settled decision, not a clean finding | Nonempty rationale/evidence; authority `existing_instructions` or `user_decision`, citing the actual instruction/decision |
| open | Only Nit may pass | Nonempty rationale/evidence; authority `within_authorized_scope`; Blocker/Major always fail |

Authority/evidence fields record the existing authorization or a newly supplied
user decision; they do not create authority. The verifier checks their structure,
not whether an asserted human decision is true. Decisions exceeding existing
authority still require the user; do not manufacture a decision to satisfy CI.
Use [Spec021's review record](../../specs/spec021/evidence/review.json) as the
concrete format after its native review completes. No fabricated clean record
is supplied as a template.

```sh
python3 scripts/verify_elephant_goldfish.py
python3 scripts/verify_elephant_goldfish.py --review specs/spec021/evidence/review.json
.venv/bin/python -m pytest -q tests/test_elephant_goldfish.py tests/test_agent_libraries.py
```

The first command checks snapshot integrity offline without Git, installs or
external paths. The second checks the record's inputs, read coverage, reports,
completion and resolutions against current bytes. It cannot prove a reviewer was
truthful, detect parent knowledge from a boolean, or establish model quality.
The native tool calls/returns are separate execution evidence; offline tests
establish structural guarantees only. No claim of all-host support is made.

CI checks the snapshot and Spec021's current policy-review record, plus failure
fixtures. Changes to reviewed policy files require fresh native review and a
new record. Ordinary pipeline files outside that input set do not invalidate
this policy review; their own reviews belong under their owning specs.

## Updating the bundle

Follow [agent-library maintenance](agent_library.md). Never edit the vendored
files during application work. Deliberately choose/review a new upstream commit,
export the same include paths from Git objects, preserve LICENSE, and update
revision/tree, file hashes/modes, inventory digest and count together. Re-run
integrity and failure tests, review changed guidance and update the handoff.
Never auto-pull, silently trust an installed personal copy or install global hooks.
