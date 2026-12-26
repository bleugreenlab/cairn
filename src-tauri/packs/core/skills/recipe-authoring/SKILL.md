---
name: recipe-authoring
bundles: [core]
description: Use when choosing or changing execution settings at filing, including delivery, planning, delegation, independent review, models, or skills.
---

# Execution settings

Choose what should run and what the owner should deliver. For a new issue, put
the settings under `execution`; omit that key to file without starting work.
On an existing issue, append the settings directly to its `executions`
collection. `execution: true`, `execution: {}` and an empty append to
`executions` all start an Agent that plans first and delivers a PR with up to
six rounds of independent review.

| Work | Settings |
| --- | --- |
| A reviewed change | `{}` |
| A mechanical change whose method is already given, such as a version bump | `{addons: [], review: false}` |
| Findings rather than a change | `{deliver: "report"}` |
| A change the owner should plan and delegate in slices | `{addons: ["plan", "team"]}` |
| A mission that coordinates child issues on an integration branch | `{addons: ["coordinate"], review: false}`; include `plan` if the approach needs confirmation |

## Delivery and review

Set `deliver` to `"pr"`, `"report"`, `"none"`, or an artifact declaration
`{artifact, schema?, confirm?}`. To deliver both a PR and a structured artifact,
use `{pr: true, artifact: {artifact, schema?, confirm?}}` and submit both at the
same commit. A report takes `title` and `body` and waits for confirmation.
With review enabled, submit the payload before asking for acceptance;
replacing it requires review of the new revision.

Use `addons: "auto"` to let delivery choose the default, a list to name the
entire set explicitly, or `[]` for no addons. For an independent review with a
specific bound, send `review: {rounds: N}` (1 to 6); `true` means six rounds
and `false` skips review. PR delivery defaults to review; report delivery
defaults to neither planning nor review. `contribution` requires PR delivery
with independent review, and `cutFrom` requires PR delivery.

## Agent and context

Set `agent` to a non-system Library agent ID when the work calls for a
specialist. Set `models` to the owner's model allotment and `skills` to bare
skill names that give the owner its procedure. Filing captures those skill
packages under the project's trust policy. To set the models, a pinned model or
runtime extras such as reasoning effort for one agent of the execution, use
`overrides: {agents: {<id>: {models, selection, extras}}}` beside the settings.
The owner is `agent` unless the settings name another, and the reviewer is
`review`.

For an evidence-only report, attach `skills: ["investigate"]`. Keep incidental
work in scratch; commit only material a reader needs to reproduce the
findings. For scripted multi-step work, see [workflows](cairn://skills/workflows).
