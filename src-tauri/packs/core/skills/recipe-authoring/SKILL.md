---
name: recipe-authoring
bundles: [core]
description: Use this skill when writing or changing a recipe, the YAML workflow an execution runs (trigger, agent nodes, artifact or PR node, edges), or when the shape of the shipped `build` or `planbuild` recipe does not fit the work. It covers where recipes live, the YAML shape, ending on a report instead of a pull request so work that must never merge cannot open one, pinning a node's models, and starting an issue on a named recipe with `execution:{recipe}`. Also use it when you find yourself writing "do not open a PR" or "this branch never merges" into an issue, filing experiments or investigations, or needing a different terminal artifact, review step or model per step.
---

# Recipe authoring

The trap that costs the most: **a recipe's terminal node decides what the work ends in, and prose cannot override it.** An issue filed on `build` ends at a `pr` node, so its builder opens a pull request however firmly the description says not to. When work must not merge (an experiment, an investigation, an audit), file it on a recipe whose terminal is a `report` artifact node, which has no way to open one. If you notice the same constraint sentence recurring in your filings, the thing being worked around is a recipe you should write.

Where a recipe lives, and which definition of a name is in force, is the library-definitions skill. In short: a project recipe is `.cairn/recipes/<id>.yaml` (listed at `cairn://p/<P>/recipes`), a workspace one is `~/.cairn/recipes/<id>.yaml`, and the pack recipes are listed at `cairn://recipes`. The id is the file name: letters, digits, `-` and `_`. A project recipe runs only once the operator has trusted the project.

## A report-ending recipe

This is a complete, working project recipe. One agent works on its own branch and hands off a report; there is no `pr` node, so nothing can open a pull request:

```yaml
cairnVersion: 1
name: Experiment
description: One experiment on its own branch, ending in a report (title, body), never a PR
bundles: [coding]
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 240@90
  config:
    triggerType: manual
    scope: issue
- id: investigator-1
  type: agent
  name: Investigator
  position: 240@260
  config:
    agent: investigate
    models: [lg]
- id: report-1
  type: artifact
  name: Report
  position: 240@420
  config:
    artifactType: report
    schema:
      type: object
      properties:
        title:
          type: string
          description: Report title
        body:
          type: string
          description: 'Report (markdown): what was measured, the evidence, the result, what remains open'
      required: [title, body]
edges:
- from: trigger-1@control-out
  to: investigator-1@control-in
  type: control
- from: trigger-1@context-out
  to: investigator-1@context-in
  type: context
- from: investigator-1@control-out
  to: report-1@control-in
  type: control
- from: investigator-1@context-out
  to: report-1@context-in
  type: context
```

Create it by committing the file on your branch, or in one write: `write({changes:[{target:"cairn://p/<P>/recipes", mode:"create", payload:{content:"<the YAML>"}}]})`. The write validates it like the loader does and refuses what the loader would.

## The shape

Top level: `cairnVersion: 1`, `name`, `trigger` (`manual` for issue work), `nodes`, `edges`, and optionally `description`, `bundles`, `system: true` (hidden from the issue-create picker) and `branchTargets` (see below).

Each node has an `id` (used only by the edges in this file; runtime ids differ, so anything outside the file names a node by its `name`), a `type`, a `name`, a `position` written `x@y`, and a `config`:

- **`trigger`**: exactly one. `triggerType: manual`, `scope: issue`.
- **`agent`**: `agent: <agent id>`, plus optionally `models` and `constraints` (below).
- **`artifact`**: `artifactType: <name>` and a JSON Schema in `schema`. The name is the artifact's address, so the agent writes `cairn:~/report`. `confirmPolicy: user` makes the node wait for the operator to confirm the artifact; the default `auto` does not.
- **`pr`**: the one way a recipe opens a pull request. Copy it from `src-tauri/packs/core/recipes/build.yaml`; its `inputSchema` is named `create-pr`.

Edges join `<node id>@<handle>`: `control-out` to `control-in` is "run after", `context-out` to `context-in` is "receives the output of". An agent's terminal output is whatever its `context-out` edge points at, so each producing agent has one. A checkpoint (a command gate) and decision or condition nodes also exist; `docs/recipe-execution.md` documents them.

## Choosing the terminal

- **`report` artifact node**: work whose result is knowledge, or a branch that must not merge. The agent still gets its own branch, so anything it commits (raw evidence that must outlive the node's scratch, say) stays reachable there, but no PR is opened.
- **`pr` node**: work that should land. The PR waits on its merge or close; nothing in the recipe can authorise a merge.
- **`branchTargets: [new, base]`**: lets a launch choose `base`, which works on the base branch with every `pr` node pruned. Only a recipe whose `pr` nodes are control-terminal may declare it. Absent means `[new]`.

The agent you choose should agree with the terminal. Its role prompt receives an output section generated from the node it feeds, but a role whose own prose says "write the create-pr artifact" will fight a report node; `investigate` reports by design.

## Pinning models

An agent node's `models` replaces its agent's allotment for that node: pools (`sm`, `md`, `lg`) or `provider/model` pairs, the same grammar as agent files. `constraints` relates a node to an upstream agent node: `sameBandAs: <node id>` and `differentMakerFrom: <node id>`, which is how a review runs in the builder's band on a different maker's model. Pinning in the recipe is better than overriding every filing.

## Starting work on a recipe

Name it when filing: `write({changes:[{target:"cairn://p/<P>/issues", mode:"append", payload:{title:"...", description:"...", execution:{recipe:"experiment"}}}]})`. A named recipe runs exactly; with none named the workspace `defaultRecipe` setting decides. An existing issue takes a new execution with an append of `{recipe}` to `cairn://p/<P>/<N>/executions`. For a one-off change to a single launch rather than the recipe everyone runs, `overrides` (for example `{without:["review"]}` or `{agents:{builder:{models:["lg"]}}}`) is documented on that collection's affordance.
