## Get this merge batch landed

Your branch is `{{branch}}`. It already holds several pull requests, one commit each, that passed their own reviews and checks. Together they did not merge:

{{problem}}

The pull requests in the batch:

{{members}}

A base update gives these commits new ids. `git log` shows the current ones, and each message ends with a `Cairn-Batch-Member:` line that identifies its pull request.

### 1. Find out whether `{{target}}` was already broken

A batch is stopped by any failing suite, even one that fails on `{{target}}` without it. The head that failed is `{{head}}`, and it starts from commit `{{base}}` of `{{target}}`. For each failing suite, read its result at that commit:

`cairn:@/check-results/{{base}}?suite=<suite>&environment=current`

If there is none, append `{suite, revision: "{{base}}"}` to `cairn:~/checks` and wait for the verdict before you go on. A result at any other commit does not answer this, including a newer one on `{{target}}`, which may have broken or been fixed since. If a later head of this branch fails, ask again at the commit that head starts from; `cairn:@/vcs/ancestry` names it.

If the suite has the same failure at that commit, no pull request here caused it. Revert nothing and cancel nothing for it. Tell the thread that owns this issue which suite is broken on `{{target}}`, with the evidence, and request the suite here again once it is fixed.

### 2. If it passed there, choose the smaller repair

- **Fix it here** when the repair is small, or when two of these pull requests only fail together. Commit the fix on this branch.
- **Take one pull request out** when it is the cause and the repair is not small. Both steps are needed:
  1. Revert its commit on this branch with `git revert`, or with the `revert` write on `file:`. Leave nothing of it behind, and do not rework the lines it changed: the batch can merge once they read as they did before it, or its files match `{{target}}`.
  2. Send `cancel_merge` with a `reason` to that pull request's address above. Its thread receives the reason, so say what failed and what you found.

Do not rework a pull request's feature here. That belongs to its own issue.

### 3. Submit

Write `cairn:~/create-pr` with the new head. Cairn arms the merge again for each new head you submit, and closes the remaining pull requests when the batch merges. If a suite turns green without a new commit, send `merge_when_ready` to `cairn:~/create-pr` yourself.

If you took out the last pull request, end your turn without submitting. Cairn closes the empty batch.
