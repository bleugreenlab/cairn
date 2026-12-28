---
name: project-config
bundles: [core]
description: Use when changing project configuration through settings resources or InTree `.cairn/config.yaml` (setupCommands, checks, contribution, requires, contextualPackages), onboarding a project, or when a config key seems ignored.
---

# Project config

The trap with InTree file edits: **the YAML parser ignores top-level keys it does not know.** A misspelled key (`setupCommand`, `terminals`, `checks:` nested one level too deep) can parse cleanly and do nothing. Workspace settings-resource patches instead reject unknown top-level keys. Copy key names from this skill, and after a change read `cairn://p/<P>/settings` to confirm the value landed. Inside `checks`, an unknown field or an unknown word (in `when`, `policy`, `resourceClass`, `tree`, `verdictPlatforms`, `executor`) sets aside that one check, which then never runs while the others do. Any other error there, such as a missing `command` or a refused combination, fails the whole file. An unreadable origin-backed config is reported; it does not select the checkout copy.

## Choose the selected source first

Read `cairn://p/<P>/settings` and its affordance before editing. The project's
persisted source, not the presence of checkout `.cairn/`, determines what is in force.

- **Workspace:** patch that settings resource with canonical camelCase keys and
  read back to confirm. Its affordance lists the keys it takes; `liveAt`,
  `previews`, `caches` and `search` are not among them. Each supplied field replaces the complete field; omitted
  fields are untouched, `null` removes a declaration, and maps/arrays are not
  recursively merged. Include every entry you intend to keep when replacing
  `checks`, `setupCommands`, or another collection. Use existing source-aware
  resources for project skills and definitions, never checkout `.cairn/` files or
  direct store paths. Publications are attributed to the authenticated writer.
- **InTree:** edit `.cairn/config.yaml` on your branch and commit it. A direct
  write to a versioned project's config is refused to agents; the operator's own
  Settings and project MCP-server saves are carried out, landing on the default
  branch like any merge for an origin-backed project, without moving the checkout.
  Live settings follow Cairn's recorded default; local edits, unpushed commits,
  and ignored YAML are not in force. A local-only project uses its checkout. A
  `checks` change governs the commits carrying it and reaches new work once
  merged; the settings resource refuses InTree `checks` patches.

**Untrusted InTree commands do not run.** `setupCommands`, `checks`,
`terminalCommands`, `approvedCommands`, `mcpServers`, `landing.regenerate`,
`caches` and `.cairn/services/` require operator trust (**Trust project** on the
project's own page in Settings; the same trust as library definitions). Other keys, including `defaultBranch`,
apply either way. Agents cannot grant trust. Workspace definitions are trusted by
construction; shipped checkout configuration is ignored, not waiting for trust.

A Workspace `checks` patch governs checks that start after it, never ones already queued or
running. A change to checks, setup or requirements can re-run main's checks without a merge.

Repo-root `AGENTS.md` remains ordinary codebase documentation, not selected Cairn
configuration. Workspace selection does not prohibit committing code or docs.

## The keys

```yaml
# Commands that prepare a fresh working directory before agent work runs in it.
# Runs in every new cell, so keep it idempotent and non-interactive.
setupCommands:
  - bun install

# Quick-access terminals offered in the UI and to agents as named terminals.
terminalCommands:
  - name: Dev
    command: bun dev

# The branch new job branches start from and PRs target
# (default: the branch recorded for the project, then main).
defaultBranch: main

# Machine capabilities every batch, check and session in this project needs
# beyond the toolchains its commands name. Today the only one is
# github-credential: the build fetches a private GitHub repository, so a
# machine that measured itself without a GitHub credential is refused.
# Optional: the runner also learns it from a fetch that failed for want of one.
requires: [github-credential]

# Project checks: one command per entry, run at one cadence.
checks:
  rust-tests:
    command: cargo test {changedFiles}   # a selector placeholder makes it selective
    when: review                         # write (default) | review | handoff | main
    policy: advisory                     # advisory (default) | gate

# Which bundled skills and agents this project sees.
contextualPackages:
  bundles: [core, coding]
```

`terminalCommands` entries take exactly `name` and `command`. `contextualPackages` selection (bundles, `enabled`, `disabled`) is explained in the library-definitions skill.

## Contribution policy

For registered forks, settings shows the parent repository and its default
branch from the project row. They are read-only on this surface. A top-level
YAML `upstream` key is ignored; it does not register or override a parent.

```yaml
contribution:
  body:
    source: upstream-template
    path: .github/pull_request_template.md
  humanFields:
    - name: tldr
      anchor: { heading: TLDR }
      obtain: operator
      required: true
  checkboxes: agent-fills-verified
  checks:
    - name: tests
      command: pytest -q
  commits:
    shape: squash
    signoff: false
    message: free
    branchPrefix: ""
  links:
    issue: optional
    contributorAgreement: none
    aiDisclosure: { required: false, text: "" }
  draft: false
```

Choose `upstream-template` for a path in the registered parent's tree or
`file` for a path in the selected configuration source. Both require a
portable relative path. Omit the path for `freeform`. Validation checks
path syntax without fetching files. Unknown keys are refused at every
mapping within `contribution`, including a contributor agreement object. That
object needs both keys, `{kind: cla, note: "..."}` or `{kind: dco, note: "..."}`;
use literal `none` for no agreement.
A field unknown to the running build fails the load of checks and every other
setting in the file. `setupCommands`, `materialization` and `requires` are read
by a separate parser and still apply, so working directories keep being prepared
while the checks are gone. Update every build that reads the config to support a
new field before any project uses it.
Unknown enum values, empty names, headings or check commands, and duplicate
human-field or check names are also refused.

An absent or empty block means a freeform body, no human fields or checks,
checkboxes left to the operator, preserved commits, no signoff or branch
prefix, free commit messages, no issue-link, agreement or disclosure
requirement, and not draft. Settings distinguishes a declaration from its
effective defaults and reports invalid configuration rather than falling back.

Workspace patches replace the whole `contribution` field. Use
`contribution: null` to remove the declaration or omit the field to preserve
it. For InTree, add, replace, or remove the declaration in
`.cairn/config.yaml` on a branch and commit; settings patches are refused.
`contribution.checks` records ordered pre-publish policy. It does not run
commands, register ordinary project checks, or arm main reconciliation.

## Checks

```yaml
checks:
  tests:
    command: bun run test {changedFiles}  # selective: a trailing placeholder takes the changed files
    fullCommand: bun run test:all         # the whole suite, when dropping the placeholder is not it
    when: review
    policy: gate                          # a red can hold a merge; advisory only reports it
    impact: ["src/**", "bun.lock"]        # every input: an edit outside these reuses the last verdict
    timeout: 900                          # seconds; not a limit on this check (see below)
    executor: { requiredToolchains: [bun] }
    verdictPlatforms: [linux]             # or linux/x86_64; default: the operating system Cairn runs on
    mainCadence:                          # also run fullCommand on main after merges
      platforms: [linux]
      notify: general                     # the project thread told of each result
  format:
    command: bun run format
    fixes: true                           # rewrites the tree; its changes are committed (write only)
```

Three of these fail quietly:

- **An input missing from `impact`** means a change to that file reuses an old verdict. With neither `impact` nor `scope` (`rust:<crate>`, a dependency closure), the whole tree is the input.
- **`requiredToolchains`** governs placement and reuse. Only `bun` and `rust` can be keyed; an absent, empty or other declaration means no verdict is ever reused by key.
- **A check that rewrites files without `fixes: true`** has its changes discarded. A verdict measured against the change rather than the tree alone needs `baseRelative: true`.

**`timeout` does not end a check that runs in an executor cell**, so one running past it is not a fault. On macOS and Linux, Cairn stops such a check only after its processes go silent (no output, CPU or disk activity) for 30 minutes, or 15 with `fixes: true`. Only a `tree: impact` check, which runs outside a cell, is killed at its `timeout`. In a `landing.regenerate` rule, `timeout` sets how long Cairn waits for the regeneration: twice the value plus five minutes.

Choose the cadence separately:

- **`write`**: right after each source-touching commit. For fast checks whose red the author should see mid-turn (format, lint of the changed files).
- **`review`**: at every turn end of a job that ships a PR, re-running the fuller suites.
- **`handoff`**: once per PR-artifact write, at the branch head; never at a turn end.
- **`main`**: never on a branch; only after merges, from a `mainCadence` block, or on demand through a check request.

Among the combinations the parser refuses by name, these three come up most: `when: main` without a `mainCadence` block (nothing would ever run it), `policy: gate` with `when: main`, and `policy: gate` with `when: handoff` (a gate bites only on a verdict at the branch tip, which neither cadence has).

## Other keys

The parser also reads keys most projects never set. `cairn://help?kind=project-settings` lists the ones the settings resource takes. `liveAt` and `previews` can only be set in an InTree `.cairn/config.yaml`; the settings resource does not take them.

| Key | What it is |
|---|---|
| `materialization.populate.copy` | Gitignored paths copied from the main checkout into each cell, e.g. `[".env", ".env.*"]`; anything unmatched is left to `setupCommands` |
| `references` | External repositories and directories agents may read; listed at `cairn://p/<P>/references` |
| `mcpServers` | Project MCP servers, overlaying the workspace's |
| `models` | Pools and ladder entries this project adds to the workspace's |
| `extraInputs`, `checkBudgets` | Check inputs no manifest expresses; wall-time budgets |
| `pinBumps`, `approvedCommands`, `landing` | Merge preconditions and landing rules, read from the target branch |
| `liveAt` | When a merged change counts as live for its issue's success criteria: `merge` (the default) or `runnerBoot`, read from the target branch |
| `previews.required` | Impact and exclude globs marking which merged diffs should have shown preview screenshots, for a usage count. Despite the name, it never holds a merge. Read from the committed default branch |
| `scratch.ceilingMiB` | How much node scratch travels between machines (default 512) |
