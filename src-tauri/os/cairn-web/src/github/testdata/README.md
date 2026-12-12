# GitHub API fixtures

Unauthenticated answers from `api.github.com`, recorded 2026-12-12 and pruned to
the fields a reader could render: API `*_url` fields, node IDs, emails, reactions
and full user and repository objects are dropped, and bodies are verbatim.
`releases.json` keeps two assets and 300 characters of notes per release (the
live page of 30 is 9.9 MB). `rate_limited.json` is GitHub's documented answer,
not a recording.

| File | Request |
|---|---|
| `pull_5777.json` | `/repos/jundot/omlx/pulls/5777` |
| `timeline_5777.json` | `/repos/jundot/omlx/issues/5777/timeline?per_page=100` |
| `pull_15310.json` | `/repos/cli/cli/pulls/15310` |
| `timeline_15310.json` | `/repos/cli/cli/issues/15310/timeline?per_page=100` |
| `review_comments_15310.json` | `/repos/cli/cli/pulls/15310/comments?per_page=100` |
| `search_bleugreen_omlx.json` | `/search/issues?q=author:bleugreen repo:jundot/omlx is:pr&sort=created&order=desc&per_page=100` |
| `release_tag.json` | `/repos/openai/codex/releases/tags/rust-v0.172.0` |
| `releases.json` | `/repos/openai/codex/releases?per_page=30` |
| `not_found.json` | `/repos/jundot/omlx-does-not-exist/pulls/5777` |
