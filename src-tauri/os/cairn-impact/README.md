# cairn-impact

`cairn-impact` builds a per-repository graph from commit co-changes and
source imports. A query ranks likely affected files and gives reasons for
the ranking. The library owns graph construction, persistence, and
ranking, including an in-memory overlay for branch changes; callers
choose the repository and revisions to analyze.

## Interfaces

- [`ImpactGraph`](src/graph.rs) builds or updates a graph at a commit and
  saves or loads it.
- [`ImpactRequest`, `BranchChange`, and `Impact`](src/query.rs) describe
  the query, branch overlay, and ranked result of `ImpactGraph::query`.
- [`RelevantRequest` and `Relevant`](src/relevant.rs) rank files and documents
  from text, active files and the graph together, through
  `ImpactGraph::relevant`. [`Corpus`](src/lexical.rs) is its word index, which
  callers can fill with other passages.
- [`preflight`](src/preflight.rs) checks a commit range for findings
  involving changed declarations. [`lib.rs`](src/lib.rs) lists the public
  entry points.

## Boundaries

The workspace dependencies are `cairn-codec` for Git object and diff access,
`cairn-common` for process helpers, and `cairn-config` for configuration
used by context matching. The crate owns its tree-sitter extraction code.
`cairn-core` and `cairn-resources` consume the library; the resource layer
owns the user-facing impact response.

Read [`history.rs`](src/history.rs) for the history input and
[`graph.rs`](src/graph.rs) for how it becomes a graph. See `docs/impact.md`
and `docs/relevant.md` in the private repository for the design.

## Testing

From the public mirror root, with Git on PATH for the disposable repository
fixtures:

```sh
cargo test --manifest-path src-tauri/Cargo.toml -p cairn-impact
```

The graph and query tests start in [`src/tests.rs`](src/tests.rs). The
dev-dependency on `cairn-codec` enables its `test-utils` feature for fixtures.

Private source repository only: `bun run test:rust suite -p cairn-impact`.
