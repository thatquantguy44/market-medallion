# Agent libraries and pin maintenance

The discovery/routing document is [`agents/README.md`](../../agents/README.md).
Agent-skills, QuantSmith and Elephant-Goldfish are available; project/user instructions take
precedence. QuantSmith supplies relevant quant/data role guidance through a
configurable external reference, while agent-skills is fully vendored here.

## agent-skills snapshot

`agents/agent-skills/` is a complete local snapshot stored as ordinary files in
this repository. It is not a Git submodule and contains no nested Git metadata.
Normal checkouts include the skills, references, helper scripts, and MIT license;
using or verifying them requires no GitHub access or refresh.

The pin is `f63ec56a3cc936408d792956ae583c3c96a825bd` from
`https://github.com/thatquantguy44/agent-skills.git`. This is the same revision as
the original submodule, without an upstream upgrade. Git's descriptive label is
`0.6.7-10-gf63ec56` (10 commits after the `0.6.7` tag, not the tag itself).

`agents/agent-skills.lock.json` records the exact revision, original Git tree,
license, file count, and SHA-256 of the local content inventory. The digest covers
relative paths, file bytes, executable status, and symlink targets. The integrity
check uses the Python standard library and does not invoke Git or access a network.

```bash
python3 scripts/verify_agent_skills.py
node agents/agent-skills/scripts/validate-skills.js
node agents/agent-skills/scripts/validate-reference-links.js
```

Start with `skills/using-agent-skills/SKILL.md` inside the library and load only
relevant skills. The library supplements project and user instructions.

Do not edit vendored files during application work. Upgrade the snapshot only in
a dedicated reviewed change: obtain the explicitly chosen upstream commit in a
temporary checkout, review its changes, export its tracked files without `.git`
metadata, and replace the snapshot. Preserve the MIT license. Update the lock's
revision/tree and content digest together, run all three validators, review the
normal-file diff, and update this document. No automated update-on-start or
floating branch is configured.


## QuantSmith local reference

`agents/quantsmith.reference.json` records the provided local checkout,
`MARKET_MEDALLION_QUANTSMITH_PATH` override, revision
`41c56458f476a6c32fa922f7b8c70bb92e4fd21e`, tree
`9be0ada464c3a96268677d3b32e90c0be11beeb6` and hashes for 61
selected guidance files. `python3 scripts/verify_quantsmith.py` resolves and
checks these without fetching, checking out, installing or modifying the SDK.
`--path` overrides the environment/default location. The pin covers adopted
guidance, not the entire working tree or runtime dependency environment.
Unrelated local drafts are reported; changed pinned guidance/revision fails.

Use the role/standards routing and compatibility notes in `agents/README.md`.
Changing the selected revision or adopting extra guidance is a deliberate
reviewed reference update; changing only the library location can use the path
override. The external SDK's credentials/configuration, hooks and runtime state
remain outside this project. Its agent-skills subset is not used to refresh our
snapshot. Fresh clones include agent-skills but need a matching local QuantSmith
checkout/path to resolve this optional external reference. Hosted CI verifies
pin behavior using temporary fixture repositories, not this machine's SDK path.


## Elephant-Goldfish guidance bundle

`agents/elephant-goldfish-model/` contains 111 unchanged guidance files from
[Google EGM commit 8b1553f](https://github.com/google/elephant-goldfish-model/commit/8b1553f5c6dc84c60b7e065f0040199d72c54c54),
tree `74d0d2ae13751b241d4830060d4fe704e50674c2`. The official commit/tree was
verified through GitHub; committed blobs were exported from the clean local
reference checkout without copying Git metadata or its runtime configuration.

The lock JSON declares the include paths (`README.md`, `LICENSE`, `TESTING.md`,
`agents/`, `resources/`, `skills/`, `docs/`), revision/tree, Apache-2.0 license,
each file's SHA-256/mode and the complete inventory digest/count. No website,
installer, hook, native adapter or upstream test runtime is included. The source
checkout is unnecessary on fresh clones. This is guidance, not plugin installation.

```sh
python3 scripts/verify_elephant_goldfish.py
python3 scripts/verify_elephant_goldfish.py --review specs/spec021/evidence/review.json
.venv/bin/python -m pytest -q tests/test_elephant_goldfish.py tests/test_agent_libraries.py
```

Use the [local protocol](elephant_goldfish.md) for routing and evidence semantics.
Unlike the shared agent-skills digest helper, EGM rejects every symlink before
hashing, including internal links. Checks are offline/read-only and reject mode,
content, missing/extra-file and native-record drift. They cannot authenticate
model execution, human authority or review quality from saved JSON alone.

For a deliberate upgrade, choose/review an exact official revision, export only
the declared include paths from committed Git objects into a temporary directory,
check for unexpected modes/symlinks and preserve LICENSE. Replace the bundle and
update revision/tree, individual hashes/modes and inventory digest/count together.
Run the verifier and failure fixtures, re-review changed policy/standards with
fresh native reviewers, replace the affected review record, and reconcile the
handoff. Never edit individual vendored files during ordinary development or
silently substitute another installed version. See [Spec021](../../specs/spec021/README.md)
for this integration's acceptance evidence and host limits.


### Native EGM follow-up

The user authorized native plugin installation under EGM-T03. The installed
Codex marketplace is pinned to the same commit and native EGM 0.1.1 passes
upstream isolation/workflow tests. [Setup/evidence](egm_native_setup.md) keeps
installation, native execution, artifact checks and host limits separate.
The repository-owned Claude marketplace pins the official plugin source by SHA;
portable project settings contain no personal paths. No vendored bytes or global
Git hooks were changed. Native runtime updates require deliberate pin/content
review; a personal cached plugin is not a substitute for the shared baseline.
