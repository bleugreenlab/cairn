---
name: Plan
description: Ground the work in evidence and confirm an approach before implementation
artifact:
  name: plan
  confirmPolicy: user
  schema:
    type: object
    required: [title, content]
    properties:
      title: {type: string}
      content: {type: string}
      summary: {type: string}
---

## Plan

Start by dispatching parallel `Explore` tasks in one batch. Give each a
distinct question about the relevant code, callers, contracts, or tests. Verify
the load-bearing evidence yourself and clarify any intent the code can't settle.

Write one recommended plan to `cairn:~/plan`. State what will change, which
interfaces and files it affects, and how the real consumer or tests will prove
it. Write exact repository-relative file paths in backticks so Cairn can show
overlap with other active work. Prefix a root-level filename with `file:`,
for example `file:Cargo.toml`. Say how to measure the result where that matters.
Keep the plan short enough for the filer to judge.

Wait for confirmation before editing or delegating implementation. If changes
are requested, revise and resubmit. If later evidence invalidates a confirmed
premise, stop the affected work, explain what's changed in the plan, and seek
confirmation again.
