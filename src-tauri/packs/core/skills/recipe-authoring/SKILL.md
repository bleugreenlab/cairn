---
name: recipe-authoring
bundles: [core]
description: Use when filing with declarative execution settings or authoring a recipe preset or workflow graph.
---

# Recipe authoring

Choose delivery at filing. Prose does not change what the graph delivers. Use
`execution: {deliver: report}` for work whose result is knowledge and
`execution: {recipe: build}` for work that should land as reviewed code. Use
`chore` when the work is mechanical and its method is given. On an existing
issue, append the same keys directly to its `executions` collection.

## Presets

Put project presets in `.cairn/recipes/<id>.yaml` and workspace presets in
`~/.cairn/recipes/<id>.yaml`. The project must be trusted. The file name
determines the recipe id. Use library-definitions to check which layer wins.

```yaml
cairnVersion: 1
name: Measure
description: Measure the system and return a report without opening a PR
execution:
  deliver: report
  addons: []
  review: false
  models: [claude/sonnet]
```

Omit `addons` when filing to keep the preset's choice. Set `addons: auto` to
use policy instead, `addons: []` for no addons, or name the addons explicitly
(for example, `addons: [plan, team]`).

Choose `deliver: pr`, `report`, or `none`, or supply a structured delivery as
`{artifact, schema, confirm}`. To deliver a PR and a structured artifact
together, use `{pr: true, artifact: {artifact, schema, confirm}}`. A report
requires `title` and `body` and waits for confirmation. If review is enabled,
submit the payload before asking for acceptance. Replacing it requires review
of the new revision. For dual delivery, submit the payload at the same commit
as the PR.

For an evidence-only report, attach `skills: [investigate]`. Keep incidental
work in scratch; commit only the scripts, data, or tables a reader needs to
reproduce the findings, and cite their paths and revision in the report. Bound
expensive queries against a live database; use a copy for a full scan.

`review: {rounds: 1}` enables independent review with a one-round bound.
`rounds` is 1 to 6, and `review: true` means 6. Set
`skills` to bare skill names. Filing captures those packages under the
project's trust policy.

Use a DAG recipe when a workflow needs its own nodes and edges. An
`execution` mapping and a DAG body are mutually exclusive. The same holds when
filing: execution settings apply to presets only, so naming a DAG recipe beside
one is refused. Change the graph instead. Use `agent`, `explore`, or `review`
as the stable role id for a graph's agent node, or use an active custom agent.
For a finite mission on an integration branch use `addons: [coordinate]`;
include `plan` when the approach needs confirmation before child issues start.
