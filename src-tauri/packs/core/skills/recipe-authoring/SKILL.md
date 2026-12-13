---
name: recipe-authoring
bundles: [core]
description: Use when writing or changing a recipe, when `build` or `chore` doesn't fit, when work should end in a report instead of a PR (measurements, experiments, investigations, audits), or when making a specific reporter from the pack `report` recipe.
---

# Recipe authoring

The trap that costs the most: **a recipe's terminal node decides what the work ends in, and prose cannot override it.** An issue filed on `build` ends at a `pr` node, so its builder opens a pull request however firmly the description says not to. When the result of the work is knowledge (a measurement, an experiment, an investigation, an audit), file it on the pack recipe `report`, whose terminal is a `report` artifact node and which has no way to open a PR. If you notice the same constraint sentence recurring in your filings, the thing being worked around is a recipe you should write.

Where a recipe lives, and which definition of a name is in force, is the library-definitions skill. In short: a project recipe is `.cairn/recipes/<id>.yaml` (listed at `cairn://p/<P>/recipes`), a workspace one is `~/.cairn/recipes/<id>.yaml`, and the pack recipes are listed at `cairn://recipes`. The id is the file name: letters, digits, `-` and `_`. A project recipe runs only once the operator has trusted the project.

## Work whose result is knowledge: `report`

`report` is the pack's default for work that ends in an answer rather than a change. One `report` agent works the issue on its own branch and hands off a `report` artifact (`title`, naming the result, and a markdown `body` that leads with what was found and says where each claim comes from, in whatever shape the subject needs). The artifact's `confirmPolicy` is `user`, so the report waits to be accepted the way a plan does. The agent may run anything, write throwaway scripts and commit scripts and raw evidence to its branch so they stay reachable, but no PR opens. Read `cairn://recipes/report` for the whole file.

Choose `report` over `build` when nobody wants the branch merged: a measurement, a comparison, a question about how the system behaves, an audit or a survey. Choose `build` when the work should land code: a planner reads the code and the filer confirms its plan before a builder implements it. Its exception is `chore`, for mechanical work whose method is already given by what prompted it (a version pin bump, a lint finding that names its fix, a mechanical rename); it skips the planner and the reviewer. When an investigation is expected to end in a fix, file the investigation on `report` and the fix as its own issue once the report says what to change; one issue does not need to do both.

## Making a specific reporter

When `report` is nearly right, copy it into a project recipe and change only what differs. Recipes have no inheritance, so the copy is the whole file, but keep the delta small so the copy stays recognisably `report`: change the agent or its models, the artifact's schema, or the confirm policy, and leave the graph alone. Keep `artifactType: report`, so the agent still writes `cairn:~/report` and anything that treats a confirmed report as the issue's result keeps working.

A measurement reporter, for example, copies `report` to `.cairn/recipes/measure.yaml` and changes three things: the name and description, the agent node's models, and a `measurements` table in the artifact schema. Everything not shown is `report` unchanged:

```yaml
name: Measure
description: One agent measures a quantity on named machines and reports a table, never a PR
# ... trigger node unchanged ...
- id: reporter-1
  type: agent
  name: Reporter
  position: 240@260
  config:
    agent: report
    models: [lg]
- id: report-1
  type: artifact
  name: Report
  position: 240@420
  config:
    artifactType: report
    schema:
      properties:
        title:
          type: string
        body:
          description: 'Report (markdown): what the measurements show, and how they were taken'
          type: string
        measurements:
          description: One row per measurement
          type: array
          items:
            type: object
            properties:
              metric: {type: string}
              value: {type: number}
              unit: {type: string}
              machine: {type: string}
              command: {type: string}
              at: {type: string, description: When it was measured (ISO 8601)}
            required: [metric, value, unit, machine]
      required: [title, body, measurements]
      type: object
    confirmPolicy: user
# ... edges unchanged ...
```

The other deltas follow the same pattern. A different role prompt is `agent: <your agent>` on the agent node, pointing at a project agent (the agent-authoring skill); keep its prose free of PR instructions, since the output section is generated from the artifact node. A recurring report nobody needs to review, such as a scheduled sweep, can set `confirmPolicy: auto`. The pack `report` agent runs under the default fence; a reporter that must work unfenced is a deliberate choice, either a project agent copied from it with `fence: allow` or a one-execution `snapshot:{fence:"allow"}` patch.

Create it by committing the file on your branch, or in one write: `write({changes:[{target:"cairn://p/<P>/recipes", mode:"create", payload:{id:"measure", content:"<the YAML>"}}]})`. The write validates it through the loader and commits on your job’s own branch, reporting its branch and commit. It does not install the recipe into the live checkout before review. Inspect the draft with `read file:.cairn/recipes/<id>.yaml`; `cairn://p/<P>/recipes/<id>` still reads the live checkout until the change lands. Threads and branchless jobs must create a child issue with a branch or choose the workspace layer.

For validation alone, pass top-level `preview:true` on that same write. The preview parses and validates without saving a definition or advancing any branch. A successful preview is not an installation. Direct Settings saves to versioned project recipes are refused: project recipes arrive by reviewed branch.

## The shape

Top level: `cairnVersion: 1`, `name`, `trigger` (`manual` for issue work), `nodes`, `edges`, and optionally `description`, `bundles`, `system: true` (hidden from the issue-create picker) and `branchTargets` (see below).

Each node has an `id` (used only by the edges in this file; runtime ids differ, so anything outside the file names a node by its `name`), a `type`, a `name`, a `position` written `x@y`, and a `config`:

- **`trigger`**: exactly one. `triggerType: manual`, `scope: issue`.
- **`agent`**: `agent: <agent id>`, plus optionally `models` and `constraints` (below).
- **`artifact`**: `artifactType: <name>` and a JSON Schema in `schema`. The name is the artifact's address, so the agent writes `cairn:~/report`. `confirmPolicy: user` makes the node wait for the operator to confirm the artifact; the default `auto` does not. Which way it waits follows from the edge that reaches it. As a node's `context-out` target it is a terminal gate: the node ends, and confirmation completes it and advances the DAG. As a `context-self` target it is a resume gate: each version the node writes waits for the issue's gate owner, the node's `write` call parks until they confirm it (or answer with a message), and the same session continues, so use it for a mid-work proposal a long-lived node needs approved before acting on it. One artifact node cannot be both, and a resume gate needs a `schema` (`docs/artifacts.md`, "Resume gates").
- **`pr`**: the one way a recipe opens a pull request. Copy it from `src-tauri/packs/core/recipes/chore.yaml`; its `inputSchema` is named `create-pr`.

Edges join `<node id>@<handle>`: `control-out` to `control-in` is "run after", `context-out` to `context-in` is "receives the output of". An agent's terminal output is whatever its `context-out` edge points at, so each producing agent has one. A checkpoint (a command gate) and decision or condition nodes also exist; `docs/recipe-execution.md` documents them.

## Choosing the terminal

- **`report` artifact node**: work whose result is knowledge, or a branch that must not merge. The agent still gets its own branch, so anything it commits (raw evidence that must outlive the node's scratch, say) stays reachable there, but no PR is opened. Start from the pack `report` recipe rather than writing one. Its confirmation resolves the issue `done` (at handoff under `confirmPolicy: auto`, at the gate owner's confirmation under `user`), so nobody has to close it by hand.
- **`pr` node**: work that should land. The PR waits on its merge or close; nothing in the recipe can authorise a merge.
- **`branchTargets: [new, base]`**: lets a launch choose `base`, which works on the base branch with every `pr` node pruned. Only a recipe whose `pr` nodes are control-terminal may declare it. Absent means `[new]`.

The agent you choose should agree with the terminal. Its role prompt receives an output section generated from the node it feeds, but a role whose own prose says "write the create-pr artifact" will fight a report node. The `report` agent assumes no PR and no code change; `investigate` also reports, but its prose forbids leaving changes behind, so it suits a delegated task more than an issue that should keep its evidence on a branch.

## Pinning models

An agent node's `models` replaces its agent's allotment for that node: pools (`sm`, `md`, `lg`) or `provider/model` pairs, the same grammar as agent files. `constraints` relates a node to an upstream agent node: `sameBandAs: <node id>` and `differentMakerFrom: <node id>`, which is how a review runs in the builder's band on a different maker's model. Pinning in the recipe is better than overriding every filing.

## Starting work on a recipe

Name it when filing: `write({changes:[{target:"cairn://p/<P>/issues", mode:"append", payload:{title:"...", description:"...", execution:{recipe:"report"}}}]})`. A named recipe runs exactly; with none named the workspace `defaultRecipe` setting decides. The filing reply says what the recipe ends in, so check it says `ends in the report artifact` when you meant no PR. An existing issue takes a new execution with an append of `{recipe}` to `cairn://p/<P>/<N>/executions`. For a one-off change to a single launch rather than the recipe everyone runs, `overrides` (for example `{without:["review"]}` or `{agents:{builder:{models:["lg"]}}}`) is documented on that collection's affordance.
