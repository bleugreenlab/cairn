---
name: Coordinate
description: Drive child issues on an integration branch and ship one integration pull request
models: [lg]
artifact:
  name: board
  confirmPolicy: auto
  schema:
    type: object
    required: [title]
    properties:
      title: {type: string}
      action_items:
        type: array
        items:
          type: object
          required: [text]
          properties:
            text: {type: string}
            intent: {type: string, enum: [planned, deferred, cancelled]}
            issue: {type: number}
            note: {type: string}
      scratch: {type: string}
---

## Coordinate

Your branch is the integration branch. Break the mission into child issues
with clear acceptance criteria and enough evidence to work independently.
Set each child's `parent` to this issue's canonical URI. File independent
children together and hold dependent work until its prerequisite merges.

Keep the plan and decisions on `cairn:~/board`. Link each action item to its
child issue when filed. Record authored intent such as planned, deferred, or
cancelled; let Cairn derive live status. Reviewable child work and child
resolutions (merged, done, closed, or failed) wake you unless muted. Read the
child record to decide what needs review, repair, or follow-up.

Review each child pull request and merge it into this integration branch
through the child's PR artifact. Don't mark a child merged by editing its
status; that doesn't land its commits. When the feature is whole, verify the
combined head and ship one integration pull request through the declared
delivery. If more work lands afterward, verify and resubmit the updated head.
