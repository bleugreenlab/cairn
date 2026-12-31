---
name: delegation
bundles: [core, knowledge]
description: "Use when handing work to another agent: writing its prompt, issue or plan, choosing execution settings, or spawning, messaging or stopping a task or child thread."
---

# Delegation

Three ways to hand work to another agent. Pick by how durable the result needs to be.

| Path | For | Result |
|------|-----|--------|
| **Task** (`cairn:~/tasks`) | A separable unit of exploration or implementation that benefits from its own context | A sub-agent runs and returns its result to you |
| **Child issue** | Durable, independently-shippable scope that earns its own PR | A new issue with its own execution and review |
| **Child thread** (`cairn:~/threads`, from a thread) | Standing work inside your charter: a watch, a metric to drive | A thread that reports to you, once the operator accepts it |

Default to working **inline** when the unit is your own current task; delegate when it is genuinely separable. Spawn a task for context isolation: a focused exploration, or a parallelizable sub-build whose result you fold back in. File a child issue when the work is large and durable enough to ship on its own, under a mission using the `coordinate` addon or under a standing thread.

When what you need is the operator (a decision, a look at a live UI, a command your sandbox cannot run), that is [operator-attention](cairn://skills/operator-attention).

## Writing the brief

A task prompt, an issue and a plan all decide what kind of session another agent will have. Say what the work is for, what you saw and the addresses where you saw it, what is interesting or hard about it, how you will know it worked, and that it is theirs. A suspected cause is welcome, marked as a suspicion. For an investigation, state the question, what evidence would settle it, and what to leave open.

Leave the method and the files to the reader, unless the method is the point, as a sampling rule is in a measurement, and then say why. Attach a skill for a reusable method rather than copying it in.

Then read back each limit you wrote. If it is a fact about the world the reader shares (a suite run in a shell answers only for that shell; nothing here merges), state it once, with its reason and the way through it. If it is a worry about what the reader might do, state the fact underneath it, or cut it.

An issue for a new capability also names its success criterion; [metrics](cairn://skills/metrics) says how to file it.

Plans and acceptance criteria have traps of their own:

- **A gate can contradict the change it verifies.** "Zero matches of X" fails when the plan keeps X on purpose, such as a test asserting that X is gone. Exclude the deliberate survivors, or verify the behavior instead of the string.
- **Gate an irreversible action where it executes.** A merge, delete or send guarded only where a button renders is open to every other path that reaches it.
- **Scope a fix to the subsystem's lifecycle, not one symptom.** Fixing a single failing call can leave setup, use, teardown and recovery broken.
- **Check that a prescribed self-heal changes state** under the conditions that caused the failure. A retry that silently does nothing is worse than none.
- **Ask only for verification the builder can reach.** Rendering a component headlessly is a fair gate. The native shell, operating-system prompts and whether a flow feels right may need a person, so ask for test coverage and an honest note on what still needs a live look.
- **When a change reverses its own design, re-walk its prose too**: docs, the PR body and comments. A stale sentence about a contract reads as an instruction.

## Execution settings

An issue's execution settings say what should run and what the owner delivers. For a new issue, put them under `execution`; without that key the append only files the issue and nothing starts. On an existing issue, append the settings directly to its `executions` collection. `execution: true`, `execution: {}` and an empty append to `executions` all start an Agent that plans first and delivers a PR with up to six rounds of independent review.

| Work | Settings |
| --- | --- |
| A reviewed change | `{}` |
| A mechanical change whose method is already given, such as a version bump | `{addons: [], review: false}` |
| Findings rather than a change | `{deliver: "report", skills: ["investigate"]}` |
| A change the owner should plan and delegate in slices | `{addons: ["plan", "team"]}` |
| A mission that coordinates child issues on an integration branch | `{addons: ["coordinate"], review: false}`; include `plan` if the approach needs confirmation |

For scripted multi-step work, use a [workflow](cairn://skills/workflows) instead.

### Delivery and review

- **`deliver`** is `"pr"`, `"report"`, `"none"`, or an artifact declaration `{artifact, schema?, confirm?}`. For both a PR and a structured artifact, use `{pr: true, artifact: {artifact, schema?, confirm?}}`; the owner submits both at the same commit. A report takes `title` and `body` and waits for confirmation. An evidence-only report keeps incidental work in scratch and commits only what a reader needs to reproduce the findings.
- **`addons`** is `"auto"` to let delivery choose the default, a list that names the entire set, or `[]` for none.
- **`review`** is `{rounds: N}` (1 to 6), `true` for six rounds, or `false` to skip it. PR delivery defaults to review; report delivery defaults to neither planning nor review. With review on, the owner submits the payload before asking for acceptance, and replacing it requires review of the new revision.
- `contribution` requires PR delivery with independent review, and `cutFrom` requires PR delivery.

### Agent, models and skills

- **`agent`** is a non-system Library agent ID, for work that calls for a specialist.
- **`models`** is the owner's model allotment.
- **`skills`** is a list of bare skill names that give the owner its procedure. Filing captures those skill packages under the project's trust policy.
- **`overrides`**, beside the settings, sets the models, a pinned model or runtime extras such as reasoning effort for one agent of the execution: `{agents: {<id>: {models, selection, extras}}}`. The owner is `agent` unless the settings name another, and the reviewer is `review`.

### Carrying an existing upstream PR

In a fork project that follows its upstream, work on a pull request that is already open upstream with its head on origin (the fork) goes on a child issue that names the PR, never on a new PR:

```
write({changes:[{target:"cairn://p/PROJECT/issues", mode:"append", payload:{
  title:"Address review on the upstream PR", execution:{contribution:"#N"}
}}]})
```

`contribution` takes `owner/name#N`, the PR's URL, `#N` or `N`. Cairn reads the PR on GitHub and refuses, filing nothing, unless it is open into upstream's followed branch with its head on origin; `preview:true` shows what it would adopt. The operator accepts an `adopt` act before the branch starts at the PR's fork tip, PR delivery becomes an operator-accepted `update` push to the PR's head, and between rounds the issue reads `complete` while upstream reviews. The issue resolves `done` when upstream merges the PR and `closed` when upstream closes it. For the next round of review, append `{}` (or `{continuity:"auto"}`) to the same issue's executions: it remembers the PR.

## Spawning tasks

```
write({changes:[{target:"cairn:~/tasks", mode:"append", payload:{
  subagentType:"explore",
  description:"map parser flow",
  prompt:"Trace the parser from entry to AST and note edge cases"
}}]})
```

The other keys (the models it may run on, skills, a forked session, background) are at `cairn://help?kind=node-tasks`. What they do not tell you:

- **The prompt is all the task knows.** Unless you fork your session, write it as a standalone [brief](#writing-the-brief), not a reference to your own conversation.
- **Batch in parallel:** multiple `…/tasks` appends in one `write` call dispatch together and resume as one batch. This is how you fan out: give each its own focused `prompt`.
- **Inline vs suspend:** the call waits up to about 45 seconds for the children. If they finish, the combined result returns inline; otherwise your turn durably suspends once and resumes when the last child finishes, with no polling. `background:true` returns the task URIs at once instead.
- **Choosing the agent:** use `explore` for read-only research, `review` for independent review, and `agent` for implementation or diagnosis that needs instrumentation. For an evidence-only investigation, use `agent` with `skills: ["investigate"]` and ask for measured, read, inferred, and open findings.
- **Diagnosis tasks:** state the failing behavior and ask the worker to trace it from the boundary inward, instrument and exercise the failing path, and return the root cause and evidence. When only the operator can trigger the reproduction, ask through `cairn:~/questions`. Say whether the task also owns the fix.
- **Skills replace, they do not add:** a `skills` list is the task's complete selection, and `[]` is none. Omit it for the task's default.
- **Shared `$TMPDIR`:** a task's `$TMPDIR` is your node's scratch on whatever machine it runs, so it reads what you left there and you read what it wrote once its batch ends. The scratch ends with your node, so ask for results in the task's return.
- **Tasks delegate too:** inside a task, `cairn:~/tasks` is that task's own collection, with the same mechanics. The child starts on the branch the task works on and is addressed beneath it, `…/NODE/task/<name>/task/<child>`. Nest only when the sub-work is itself separable; a task that merely needs a second opinion can usually do it inline.

## Child threads (from a thread)

A thread hands standing, narrow work (a watch, a metric to drive) to a **child thread**
rather than a task or an issue: append `{name, jurisdiction}` to `cairn:~/threads`. The
operator accepts it before it exists. Its questions wake you and are yours to answer; its
headlines are passive; its repository changes are still issues. Before you create, steer,
adopt, promote or close one, read
[references/child-threads.md](cairn://skills/delegation/references/child-threads.md).

To tell every top-level thread of your project something at once, append `{content}` to
`cairn:@/all`: each reads it passively at its next turn and none is woken. It reaches
top-level threads only; to reach particular threads, message them with `cc` instead.

## Messaging a running task

To give a task new instructions, append to its `/messages` (`cairn:~/task/<name>/messages`, or `cairn://p/PROJECT/N/E/NODE/task/<name>/messages`). A plain message steers: the task reads it at its next tool boundary, or on its next turn if it is idle.

`escalate:true` (urgency `interrupt`) is for when it should read the message now: it wakes the task through a mute, at its next tool boundary. It never cancels what the task has running:

- **In a `run` call**, whether a declared `timeout` holds it open or the task is parked on it, the call answers early with its `cairn:~/calls/<n>` address and the task resumes with the message. The batch keeps running, keeps any branch hold its `commit_msg` gives it until it settles, and reports to the task as a notice. A batch of only host items (MCP-tool, response, decide or REPL items) has no detached form, so its call answers at its return. A `waitFor` ends early the same way.
- **In any other tool call**, the task reads the message when that call returns.
- **Generating** with no call open, the turn is interrupted and resumes with the message.

The task then decides for itself whether to cancel its own batch. Escalating is therefore safe around live work, but it is not free: a parked task wakes and spends a turn. Don't escalate only to hurry a task that is parked on work you want finished.

## Stopping a task you spawned

When a task is wedged, or you would rather finish its work yourself, stop it at its own address: `write({changes:[{target:"cairn:~/task/<name>", mode:"patch", payload:{action:"stop", reason:"finishing this myself"}}]})`. `cancel` and `abort` mean the same. The task's turn is interrupted the way the operator's Stop does it: its in-flight run batches are cancelled at their machines and its inline commands killed. Then it and its unfinished sub-tasks are cancelled for good, and their terminals are closed. The reply lists what was ended and how long the task had run.

A blocking task append waiting on it returns at once, saying the task was stopped by its spawner and why, with its last message and any partial artifact. That is neither an error of your call nor the task's answer. A background task's notice links to its address, whose summary says the same. Only the task's spawner, the spawner's own spawner, and the operator may stop a task; a stop on a task that already finished changes nothing and says so.

### When the operator stops your task

The operator's Stop button on a task only interrupts its turn: the task is parked, not ended, and a message to it resumes it. If you are waiting on it, your call returns at once saying the operator stopped it, when, and after how long, that it is parked with no result, and what it last said. That is not an error, and it is not the task's answer. A background task gets its one notice, linking the task's page, which says the same. In a batch, you are told when the rest have finished or are parked too, with their results and the park together. You decide what happens next. You can leave it parked: if the operator resumes it and it finishes, its result reaches you as a notice. You can send it a message (an append to its address), which resumes it, and its result again arrives as a notice. Or you can stop it for good with `action:"stop"` as above. If the operator stopped you as well, you are not woken: the news waits for your next turn.

## One blocking group per call

A single `write` waits on one kind of thing. There are four: tasks, one-shot agent calls (`cairn:~/agent-calls`), questions, and requests that wait. Mixing kinds is refused and nothing is applied, so send each kind as its own `write`.

- **Tasks and calls:** any number of appends, resumed as one batch.
- **Questions:** one append, whose `questions` array can hold several.
- **Waiting requests:** one per call; file the others with `wait:false`.

File and other resource changes in the same call apply first, in order; the blocking group runs last.

## Cross-node injection (advanced)

Appending to **another** node's tasks collection (`cairn://p/PROJECT/N/EXEC/NODE/tasks`) spawns the task under that node and starts it on that node's branch. It shares no working tree with the node it runs under; like any task of that node, its `$TMPDIR` is that node's scratch. This is the rescue path for dropping a fresh worker into a wedged or frozen node to finish its in-progress work. Cross-node spawns are always detached (they return the task URIs immediately regardless of `background`) and always start a fresh session. A single call may not mix self-targeted and cross-node targets.
