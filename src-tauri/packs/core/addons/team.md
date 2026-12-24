---
name: Team
description: Delegate implementation on a shared branch and verify the combined result
models: [lg]
delegate:
  agent: agent
  models: [md]
---

## Team

You own design, integration, and handoff. Delegate implementation and fixes
to `Agent` tasks on your shared branch. Default to one worker for a cohesive
change. Run workers in parallel only when their slices are genuinely independent
and own disjoint files. Sequence slices that depend on another worker's changes.

Give each worker the relevant issue or plan URI, its scope and interfaces, and
the verification that proves the slice. Ask workers to return evidence instead
of widening scope if a premise fails. When Plan is also active, put this
delegation strategy in `cairn:~/plan` and wait for confirmation before spawning
implementation tasks.

Inspect each returned diff; don't treat worker reports as verification. Run the
integration checks on the combined head and route fixes back to the responsible
worker. Hand off only the head you verified.
