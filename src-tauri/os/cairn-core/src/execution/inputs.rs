//! What a check's inputs actually ARE.
//!
//! A project check declares its inputs one of two ways. `impact:` names them
//! with globs — right for a lane whose inputs genuinely are a path shape (the
//! migrations lane reads `turso_migrations/**`). `scope:` names a node of the
//! project's own dependency graph — right for a code lane, whose inputs are
//! "this crate and everything it compiles against", a set no hand-maintained
//! glob list stays correct about (CAIRN-3090: `packages/ui` was missing from the
//! typecheck lane's globs, so main went red silently).
//!
//! A lane whose command both compiles a crate and runs a script declares both,
//! and its inputs are their union: the closure, plus the path-shaped files the
//! graph cannot see (cairn/5268: codex-pin compiles `rust:cairn-models` and runs
//! `scripts/codex-pin.ts`; glob-only, its key omitted the closure, so a compile
//! red was reused on trees that never had the break). A union can only widen
//! the input set, never narrow it, so the two never disagree about a path.
//!
//! Both resolve here, to one [`InputSelector`] per check, and that single object
//! answers both questions the checks engine asks about inputs:
//!
//! - **Applicability.** A check applies iff a changed path is one of its inputs.
//! - **Keying.** A check's cached verdict is keyed by the content of exactly its
//!   inputs, so a change outside them reuses the verdict and a change inside
//!   them cannot.
//!
//! Those are the same question asked in opposite directions, so they must not be
//! two mechanisms that can disagree. `selection::plan_one` and
//! `checks::check_command_identity` both consult the selector resolved here.
//!
//! ## The graph comes from the tree, not from a filesystem
//!
//! Planning runs between a sealed commit and the agent's tool result, and agents
//! are virtual: there may be no checkout of the sealed tree anywhere. `cargo
//! metadata` needs a filesystem, and the one filesystem planning *can* reach —
//! the jj store's working copy — sits at whatever revision jj last checked out
//! there, which is not the tree being keyed. Deriving from that would key a
//! verdict by one tree's content under another tree's graph.
//!
//! So the graph is parsed from the sealed tree's own manifest blobs: the
//! workspace `Cargo.toml` member list, each member manifest's dependency tables,
//! the root `package.json` workspaces, each workspace's dependencies, and the
//! `tsconfig.json` path aliases through which TypeScript imports actually cross
//! package boundaries. One `git cat-file --batch` read, no checkout, and a graph
//! that by construction describes the tree it is keying.
//!
//! ## Cost
//!
//! Derivation is memoized on a fingerprint of the manifest blobs alone, so cost
//! scales with the number of distinct manifest STATES — not with history, not
//! with the number of checks, and not with the number of commits. Manifests
//! change rarely; nearly every commit is a memo hit and issues zero subprocesses.
//! That is the CAIRN-3108 planning-latency invariant.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

use crate::config::project_settings::{CheckCommand, CheckScopeSelector};
use crate::execution::selection::build_glob_set;

/// How many distinct manifest states to keep derived graphs for. A branch
/// touching manifests plus its base is two; the rest is headroom.
const GRAPH_MEMO_CAPACITY: usize = 8;

// ---------------------------------------------------------------------------
// Tree access
// ---------------------------------------------------------------------------

/// Reads blob CONTENT out of the sealed tree by object id. Abstracted so graph
/// derivation is a pure function of `(entries, blobs)` and unit-testable without
/// a repository.
/// `Send + Sync` because a resolved snapshot is held inside async check
/// planning, and a `&dyn` reference is only `Send` when its referent is `Sync`.
pub(crate) trait BlobReader: Send + Sync {
    fn read(&self, ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String>;
}

/// A reader that has nothing to read. Every derivation degrades to the
/// conservative whole-tree selector against it, which is the same fallback an
/// unreadable tree takes. Only the treeless test path needs it: every
/// production caller has a real store behind it.
#[cfg(test)]
pub(crate) struct NoBlobs;

#[cfg(test)]
impl BlobReader for NoBlobs {
    fn read(&self, _ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
        Ok(HashMap::new())
    }
}

#[cfg(test)]
static NO_BLOBS: NoBlobs = NoBlobs;

/// Reads blobs out of the jj store's git object database. This is the real
/// reader: it needs no checkout, so derivation works for a virtual agent whose
/// sealed tree is materialized nowhere.
pub(crate) struct TreeBlobs<'a> {
    pub(crate) jj: &'a cairn_core_base::jj::JjEnv,
    pub(crate) repository: &'a std::path::Path,
}

impl BlobReader for TreeBlobs<'_> {
    fn read(&self, ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
        cairn_core_base::jj::read_blobs(self.jj, self.repository, ids)
    }
}

/// A [`BlobReader`] that remembers whether any read through it failed, either
/// outright or by answering without an object it was asked for (the batch
/// reader skips a missing object rather than failing the batch).
///
/// Input resolution degrades an unreadable blob to whole-tree keying instead
/// of failing, which is the right answer for one evaluation and the wrong
/// thing to remember: a caller memoizing what it derived asks
/// [`Self::any_failed`] before it does.
pub(crate) struct WitnessedBlobs<'a> {
    inner: &'a dyn BlobReader,
    failed: std::sync::atomic::AtomicBool,
}

impl<'a> WitnessedBlobs<'a> {
    pub(crate) fn new(inner: &'a dyn BlobReader) -> Self {
        Self {
            inner,
            failed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(crate) fn any_failed(&self) -> bool {
        self.failed.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl BlobReader for WitnessedBlobs<'_> {
    fn read(&self, ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
        let read = self.inner.read(ids);
        let complete = read
            .as_ref()
            .is_ok_and(|blobs| ids.iter().all(|id| blobs.contains_key(*id)));
        if !complete {
            self.failed
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        read
    }
}

#[cfg(test)]
mod witnessed_blobs_tests {
    use super::*;

    struct Partial;

    impl BlobReader for Partial {
        fn read(&self, ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
            if ids.contains(&"broken") {
                return Err("unreadable".to_string());
            }
            Ok(ids
                .iter()
                .filter(|id| **id != "absent")
                .map(|id| (id.to_string(), Vec::new()))
                .collect())
        }
    }

    /// A successful batch that leaves out an object it was asked for is a
    /// failed read too, and the answer passes through unchanged.
    #[test]
    fn a_batch_missing_an_object_is_a_failed_read() {
        let complete = WitnessedBlobs::new(&Partial);
        assert_eq!(complete.read(&["a", "b"]).unwrap().len(), 2);
        assert!(!complete.any_failed());

        let partial = WitnessedBlobs::new(&Partial);
        assert_eq!(partial.read(&["a", "absent"]).unwrap().len(), 1);
        assert!(partial.any_failed());

        let failed = WitnessedBlobs::new(&Partial);
        assert!(failed.read(&["broken"]).is_err());
        assert!(failed.any_failed());
    }
}

/// The sealed tree as graph derivation needs it: the flat `(path, blob_id)`
/// listing (already fetched by the check runners for cache keying) plus a way to
/// read the manifest blobs those entries point at.
pub(crate) struct TreeSnapshot<'a> {
    entries: Option<&'a [(String, String)]>,
    blobs: &'a dyn BlobReader,
}

impl<'a> TreeSnapshot<'a> {
    pub(crate) fn new(entries: Option<&'a [(String, String)]>, blobs: &'a dyn BlobReader) -> Self {
        Self { entries, blobs }
    }

    /// A snapshot of nothing — no entries, no blobs. Every declared selector
    /// degrades to whole-tree keying against it.
    #[cfg(test)]
    pub(crate) fn empty() -> TreeSnapshot<'static> {
        TreeSnapshot {
            entries: None,
            blobs: &NO_BLOBS,
        }
    }
}

/// Validate support in the evaluated code, never in a live checkout or config
/// view. Arbitrary shell commands and package aliases prevent reliable consumer
/// detection, so a tree carrying our shared helper must support the protocol for
/// every Workspace check. External projects without that helper remain valid.
pub(crate) fn workspace_runner_support(tree: &TreeSnapshot<'_>) -> Result<(), String> {
    let entries = tree.entries.ok_or_else(|| {
        "Cannot verify Workspace runner support without the evaluated code tree".to_string()
    })?;
    let Some((_, blob)) = entries
        .iter()
        .find(|(path, _)| path == "scripts/lib/extra-inputs.ts")
    else {
        return Ok(());
    };
    let blobs = tree.blobs.read(&[blob.as_str()])?;
    let bytes = blobs.get(blob).ok_or_else(|| {
        "Cannot read evaluated scripts/lib/extra-inputs.ts to verify Workspace runner support"
            .to_string()
    })?;
    let text = std::str::from_utf8(bytes)
        .map_err(|error| format!("Invalid evaluated Workspace runner helper: {error}"))?;
    if !text
        .lines()
        .any(|line| line.trim() == "export const CHECK_RUNNER_INPUTS_VERSION = 1;")
    {
        return Err(
            "Evaluated scripts/lib/extra-inputs.ts does not declare sealed runner-input protocol v1; Workspace checks cannot use checkout configuration as a substitute".to_string(),
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The selector
// ---------------------------------------------------------------------------

enum SelectorKind {
    /// No selector declared: every path is an input and the key is the whole
    /// sealed tree hash.
    Everything,
    /// A selector WAS declared but could not be resolved — an uncompilable glob,
    /// an unreadable tree, an unknown scope token. Matches every path and keys on
    /// the whole tree: over-invalidate, never falsely reuse.
    Unresolved,
    Globs(globset::GlobSet),
    Closure(ClosureMatcher),
}

/// One check's resolved input set: a path predicate plus the definition text
/// that enters its cache key.
///
/// The key is the trigger (`impact`, `scope`) plus `mainImpact`; a branch lane
/// starts only for the trigger ([`Self::triggers`]), main's cadence for the key
/// ([`Self::matches`]).
pub(crate) struct InputSelector {
    kind: SelectorKind,
    /// `mainImpact`, when the trigger narrows: inputs a branch change to which
    /// starts no branch lane.
    main_only: Option<globset::GlobSet>,
    definition: Vec<String>,
    config_error: Option<String>,
}

impl InputSelector {
    /// The selector for a check that declares no inputs.
    pub(crate) fn everything() -> Self {
        Self {
            kind: SelectorKind::Everything,
            main_only: None,
            definition: Vec::new(),
            config_error: None,
        }
    }

    /// A glob selector, for tests and for callers holding raw globs.
    pub(crate) fn from_globs(globs: &[String]) -> Self {
        let mut definition = globs.to_vec();
        definition.sort();
        match build_glob_set(globs) {
            Ok(set) => Self {
                kind: SelectorKind::Globs(set),
                main_only: None,
                definition,
                config_error: None,
            },
            Err(_) => Self::unresolved(definition),
        }
    }

    fn unresolved(definition: Vec<String>) -> Self {
        Self {
            kind: SelectorKind::Unresolved,
            main_only: None,
            definition,
            config_error: None,
        }
    }

    /// Add a check's `mainImpact` to its key. Each glob enters the definition
    /// as `mainImpact:<glob>`. Over a selector that matches every path already
    /// it adds only that definition; a glob that will not compile leaves the
    /// selector unresolved, over-invalidating rather than under-keying.
    fn with_main_impact(mut self, globs: &[String]) -> Self {
        if globs.is_empty() || self.keys_on_whole_tree() {
            return self;
        }
        self.definition
            .extend(globs.iter().map(|glob| format!("mainImpact:{glob}")));
        self.definition.sort();
        if !self.narrows() {
            return self;
        }
        match build_glob_set(globs) {
            Ok(set) => self.main_only = Some(set),
            Err(error) => {
                log::warn!("check mainImpact {globs:?} would not compile: {error}");
                self.kind = SelectorKind::Unresolved;
            }
        }
        self
    }

    /// Whether `path` is one of this check's inputs: in its key, `mainImpact`
    /// included. The cache key, the impact slice and main's cadence read this.
    pub(crate) fn matches(&self, path: &str) -> bool {
        self.triggers(path)
            || self
                .main_only
                .as_ref()
                .is_some_and(|set| set.is_match(path))
    }

    /// Whether a change to `path` starts a branch lane of this check: an input
    /// less its `mainImpact`, which keys the verdict but owes no branch one.
    pub(crate) fn triggers(&self, path: &str) -> bool {
        match &self.kind {
            SelectorKind::Everything | SelectorKind::Unresolved => true,
            SelectorKind::Globs(set) => set.is_match(path),
            SelectorKind::Closure(matcher) => matcher.matches(path),
        }
    }

    /// The sorted strings hashed into the result key alongside the filtered tree
    /// content. For a glob selector these are the globs; for a closure selector
    /// they are the scope tokens PLUS the resolved node names PLUS the applicable
    /// extra-input globs, so a closure that widens (a graph-parser fix, a new
    /// dependency edge) cannot reuse a verdict computed under the narrower one.
    pub(crate) fn definition(&self) -> &[String] {
        &self.definition
    }

    /// Whether this check's key is the whole sealed tree hash. True only when
    /// nothing was declared; a declared-but-unresolved selector hashes the whole
    /// entry list instead, which is the same conservative answer by a route that
    /// keeps the selector's definition in the key.
    pub(crate) fn keys_on_whole_tree(&self) -> bool {
        matches!(self.kind, SelectorKind::Everything)
    }

    /// Whether the check declared inputs at all — true even when the declaration
    /// would not resolve, which is what makes an unresolvable selector apply
    /// conservatively instead of reading as "no inputs declared".
    pub(crate) fn is_declared(&self) -> bool {
        !matches!(self.kind, SelectorKind::Everything)
    }

    /// Whether the selector genuinely narrows, so the planner may hand a
    /// `{changedFiles}`/`{targets}` placeholder the matched subset. An
    /// unresolved selector does not: it degrades to the whole-suite command.
    pub(crate) fn narrows(&self) -> bool {
        matches!(self.kind, SelectorKind::Globs(_) | SelectorKind::Closure(_))
    }

    /// Set when the DECLARATION itself is invalid, which makes the check
    /// unrunnable rather than merely un-narrowed.
    pub(crate) fn config_error(&self) -> Option<&str> {
        self.config_error.as_deref()
    }
}

impl std::fmt::Debug for InputSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.kind {
            SelectorKind::Everything => "everything",
            SelectorKind::Unresolved => "unresolved",
            SelectorKind::Globs(_) => "globs",
            SelectorKind::Closure(_) => "closure",
        };
        f.debug_struct("InputSelector")
            .field("kind", &kind)
            .field("main_only", &self.main_only.is_some())
            .field("definition", &self.definition)
            .field("config_error", &self.config_error)
            .finish()
    }
}

/// Every check's selector, resolved once per planning pass against one tree.
pub(crate) struct ResolvedInputs {
    selectors: HashMap<String, InputSelector>,
    extra_inputs: HashMap<String, Vec<String>>,
    /// The tree's Rust graph, derived only when a check declares
    /// `narrowMemoryClass`, which asks it what a run's test build compiles, or
    /// selects `{targets}`, which asks it which members a change affects.
    rust_graph: Option<Arc<DomainGraph>>,
}

static EVERYTHING: OnceLock<InputSelector> = OnceLock::new();

impl ResolvedInputs {
    pub(super) fn rust_for_tree(tree: &TreeSnapshot<'_>) -> Self {
        Self {
            selectors: HashMap::new(),
            extra_inputs: HashMap::new(),
            rust_graph: project_graph(tree)
                .as_ref()
                .and_then(|graph| graph.domain(Domain::Rust))
                .cloned(),
        }
    }

    /// Resolve every check's selector against `tree`. The project graph is
    /// derived at most once for the whole pass, and only when some check needs it.
    pub(crate) fn resolve(
        checks: &HashMap<String, CheckCommand>,
        extra_inputs: &HashMap<String, Vec<String>>,
        tree: &TreeSnapshot<'_>,
    ) -> Self {
        let graph = if checks.values().any(|check| {
            check.scope.is_some()
                || crate::execution::selection::can_prove_rust_compile(&check.command)
                || check.narrow_memory_class.is_some()
                || check
                    .command
                    .contains(crate::execution::selection::TARGETS_PLACEHOLDER)
        }) {
            project_graph(tree)
        } else {
            None
        };
        let rust_graph = graph
            .as_ref()
            .and_then(|graph| graph.domain(Domain::Rust))
            .cloned();
        let selectors = checks
            .iter()
            .map(|(name, check)| {
                (
                    name.clone(),
                    resolve_selector(check, extra_inputs, graph.as_ref()),
                )
            })
            .collect();
        Self {
            selectors,
            extra_inputs: extra_inputs.clone(),
            rust_graph,
        }
    }

    /// The memory class of a related run of `check` over `matched`.
    ///
    /// Narrow only when it is provable from this tree alone: the check declares
    /// `narrowMemoryClass`, its every excluded crate is a workspace member, each
    /// matched path is a `.rs` file under a member's `src/` or `tests/` that no
    /// crate declares as an extra input, no such member is excluded as
    /// selected, and the test build of those members reaches no excluded
    /// crate. Every other run is heavy, which only ever costs a small machine a
    /// lane it could have held.
    ///
    /// The runner plans from the same paths with more knowledge (reverse
    /// references, source scans, a widened pass), and states the class it
    /// actually compiled in its result. scripts/lib/rust-related.test.ts holds
    /// that a path this calls narrow is planned narrow there too.
    pub(crate) fn memory_class(
        &self,
        check: &CheckCommand,
        matched: &[String],
    ) -> cairn_fleet::check_declaration::MemoryClass {
        use cairn_fleet::check_declaration::MemoryClass;
        let Some(declaration) = check.narrow_memory_class.as_ref() else {
            return MemoryClass::Heavy;
        };
        let Some(graph) = self.rust_graph.as_ref() else {
            return MemoryClass::Heavy;
        };
        if matched.is_empty() {
            return MemoryClass::Heavy;
        }
        let extra_globs: Vec<String> = self.extra_inputs.values().flatten().cloned().collect();
        let extra = if extra_globs.is_empty() {
            None
        } else {
            match build_glob_set(&extra_globs) {
                Ok(set) => Some(set),
                Err(_) => return MemoryClass::Heavy,
            }
        };
        let mut owners = BTreeSet::new();
        for path in matched {
            if graph.globals.contains(path) || extra.as_ref().is_some_and(|set| set.is_match(path))
            {
                return MemoryClass::Heavy;
            }
            let Some(owner) = graph.owner(path) else {
                return MemoryClass::Heavy;
            };
            let node = &graph.nodes[owner];
            let within = node
                .roots
                .iter()
                .filter_map(|root| path.strip_prefix(root.as_str()))
                .max_by_key(|rest| std::cmp::Reverse(rest.len()));
            let crate_source = within.is_some_and(|rel| {
                rel.ends_with(".rs") && (rel.starts_with("src/") || rel.starts_with("tests/"))
            });
            if node.roots_unknown || !crate_source {
                return MemoryClass::Heavy;
            }
            owners.insert(owner.to_string());
        }
        graph.selection_closure(declaration, &owners).memory_class()
    }

    /// The Rust workspace members a change to `changed` affects, for a
    /// `{targets}` selection ([`DomainGraph::affected_members`]). `None` when
    /// the tree's Rust graph did not derive or cannot answer exactly, which
    /// runs the whole suite.
    pub(crate) fn affected_rust_members(&self, changed: &[String]) -> Option<Vec<String>> {
        self.rust_graph.as_ref()?.affected_members(changed)
    }

    pub(super) fn rust_members(&self) -> Option<BTreeSet<String>> {
        let graph = self.rust_graph.as_ref()?;
        graph
            .unmodeled
            .is_none()
            .then(|| graph.nodes.keys().cloned().collect())
    }

    pub(super) fn known_related_rust_runner(&self, tree: &TreeSnapshot<'_>) -> bool {
        self.rust_graph
            .as_ref()
            .is_some_and(|graph| graph.related_rust_runner)
            && tree.entries.is_some_and(|entries| {
                entries
                    .iter()
                    .any(|(path, _)| path == "scripts/test-rust-nextest.ts")
            })
    }

    pub(super) fn direct_rust_source_owners(
        &self,
        paths: &[String],
        tree: &TreeSnapshot<'_>,
    ) -> Option<BTreeSet<String>> {
        let graph = self.rust_graph.as_ref()?;
        let entries = tree.entries?;
        paths
            .iter()
            .map(|path| {
                let name = graph.owner(path)?;
                let root = graph.nodes.get(name)?.roots.first()?;
                let rel = path.strip_prefix(root.as_str())?;
                (root != "src-tauri/"
                    && rel.starts_with("src/")
                    && rel.ends_with(".rs")
                    && entries.iter().any(|(entry, _)| entry == path))
                .then(|| name.to_string())
            })
            .collect()
    }

    /// The members `scripts/check-rust.ts` compiles: it runs clippy with
    /// `--workspace --all-targets` whatever the diff, so a passing run of it
    /// compiled whatever its own configuration enables in every member.
    /// `None` when the script is absent or the graph is unmodeled.
    pub(crate) fn rust_lint_workspace_members(
        &self,
        tree: &TreeSnapshot<'_>,
    ) -> Option<BTreeSet<String>> {
        let graph = self.rust_graph.as_ref()?;
        let entries = tree.entries?;
        (graph.unmodeled.is_none()
            && entries
                .iter()
                .any(|(path, _)| path == "scripts/check-rust.ts"))
        .then(|| graph.nodes.keys().cloned().collect())
    }

    /// The roots of every workspace crate the named crates build against,
    /// transitively, through any declared edge, optional and dev ones
    /// included. A repair of a break can live in any of them without the
    /// diagnostic naming it: a removed export restored, say.
    pub(super) fn rust_dependency_roots<'a>(
        &self,
        crates: impl IntoIterator<Item = &'a str>,
    ) -> Option<BTreeSet<String>> {
        let graph = self.rust_graph.as_ref()?;
        if graph.unmodeled.is_some() {
            return None;
        }
        let mut stack = crates.into_iter().collect::<Vec<_>>();
        let mut seen = BTreeSet::new();
        let mut roots = BTreeSet::new();
        while let Some(name) = stack.pop() {
            if !seen.insert(name) {
                continue;
            }
            let node = graph.nodes.get(name)?;
            if node.roots_unknown {
                return None;
            }
            roots.extend(node.roots.iter().cloned());
            let edges = &node.rust_compile;
            stack.extend(
                node.deps
                    .iter()
                    .chain(&edges.normal)
                    .chain(&edges.dev)
                    .chain(&edges.build)
                    .map(String::as_str),
            );
        }
        Some(roots)
    }

    /// A lower bound on what an invocation compiles when it is already proven
    /// to build the given roots' libraries, and their library tests when
    /// `test_roots`. Reverse edges never enter this proof. Dev edges apply
    /// only to roots whose tests are built. No cargo invocation is proven to
    /// build every target: a target with `required-features` the invocation
    /// does not enable is skipped.
    pub(crate) fn guaranteed_rust_compile(
        &self,
        roots: &BTreeSet<String>,
        test_roots: bool,
        tree: &TreeSnapshot<'_>,
    ) -> Option<RustCompileProof> {
        let graph = self.rust_graph.as_ref()?;
        if graph.unmodeled.is_some() || roots.is_empty() {
            return None;
        }
        let entries = tree.entries?;
        let exists = |path: &str| entries.iter().any(|(entry, _)| entry == path);
        let mut stack = roots.iter().map(String::as_str).collect::<Vec<_>>();
        let mut compiled = BTreeSet::new();
        while let Some(name) = stack.pop() {
            let edges = &graph.nodes.get(name)?.rust_compile;
            if (test_roots && roots.contains(name) && !edges.library_test)
                || !edges.library.as_deref().is_some_and(exists)
            {
                if roots.contains(name) {
                    return None;
                }
                continue;
            }
            if !compiled.insert(name.to_string()) {
                continue;
            }
            stack.extend(edges.normal.iter().map(String::as_str));
            if test_roots && roots.contains(name) {
                stack.extend(edges.dev.iter().map(String::as_str));
            }
            if edges.build_script.as_deref().is_some_and(exists) {
                stack.extend(edges.build.iter().map(String::as_str));
            }
        }
        Some(RustCompileProof {
            crates: compiled,
            lib_tests: if test_roots {
                roots.clone()
            } else {
                BTreeSet::new()
            },
            ..RustCompileProof::default()
        })
    }

    pub(super) fn rust_crate_root(&self, name: &str) -> Option<&str> {
        let graph = self.rust_graph.as_ref()?;
        if graph.unmodeled.is_some() {
            return None;
        }
        graph.nodes.get(name)?.roots.first().map(String::as_str)
    }

    /// Resolve the trees the diagnostic names and the ones its source spans
    /// implicate. A note can implicate a second crate without naming it in
    /// Cargo's failure footer.
    pub(super) fn diagnostic_crate_roots<'a>(
        &self,
        named: impl IntoIterator<Item = &'a str>,
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Option<BTreeSet<String>> {
        let graph = self.rust_graph.as_ref()?;
        if graph.unmodeled.is_some() {
            return None;
        }
        let roots = |krate: &str| {
            graph
                .nodes
                .get(krate)
                .map(|node| node.roots.iter().cloned())
        };
        let mut implicated = BTreeSet::new();
        for name in named {
            implicated.extend(roots(name)?);
        }
        for path in paths {
            implicated.extend(roots(graph.owner(path)?)?);
        }
        (!implicated.is_empty()).then_some(implicated)
    }

    pub(crate) fn for_check(&self, name: &str) -> &InputSelector {
        self.selectors
            .get(name)
            .unwrap_or_else(|| EVERYTHING.get_or_init(InputSelector::everything))
    }

    /// Re-resolve ONE check's selector against a different tree.
    ///
    /// The narrowing baseline compares a cached green tree with the current one,
    /// and the honest comparison uses each tree's OWN graph — the closure is a
    /// pure function of the tree, so a baseline whose manifests differ has a
    /// different closure and must be judged under it.
    pub(crate) fn resolve_for_tree(
        &self,
        check: &CheckCommand,
        tree: &TreeSnapshot<'_>,
    ) -> InputSelector {
        resolve_one(check, &self.extra_inputs, tree)
    }
}

/// What a resolved Rust invocation is certain to compile, by target kind.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RustCompileProof {
    /// Libraries, the roots' and their certain forward dependencies'.
    #[serde(default)]
    pub(crate) crates: BTreeSet<String>,
    /// Crates whose library test target is compiled.
    #[serde(default)]
    pub(crate) lib_tests: BTreeSet<String>,
    /// Crates every one of whose targets is compiled. Only a lane that
    /// reported failures in them proves this.
    #[serde(default)]
    pub(crate) all_targets: BTreeSet<String>,
    /// A command whose selection and configuration do not depend on the
    /// change: the invocation reruns it, so a failure that same command
    /// recorded on the same platform recurs whatever its target kind.
    #[serde(default)]
    pub(crate) replays: Option<String>,
}

impl RustCompileProof {
    /// Every crate the invocation compiles some target of.
    pub(crate) fn touched(&self) -> BTreeSet<String> {
        let mut crates = self.crates.clone();
        crates.extend(self.lib_tests.iter().cloned());
        crates.extend(self.all_targets.iter().cloned());
        crates
    }
}

/// Resolve ONE check's selector against a tree, with no pass-wide map. The
/// graph is derived only when the check actually names a node in it.
pub(crate) fn resolve_one(
    check: &CheckCommand,
    extra_inputs: &HashMap<String, Vec<String>>,
    tree: &TreeSnapshot<'_>,
) -> InputSelector {
    let graph = if check.scope.is_some() {
        project_graph(tree)
    } else {
        None
    };
    resolve_selector(check, extra_inputs, graph.as_ref())
}

/// What the sealed tree proves about an ad-hoc Rust compile's selection.
pub(crate) fn selection_closure(
    snapshot: &TreeSnapshot<'_>,
    declaration: &crate::config::project_settings::NarrowMemoryClass,
    packages: Option<&BTreeSet<String>>,
) -> cairn_fleet::check_declaration::CompileClosure {
    let Some(graph) = project_graph(snapshot) else {
        return cairn_fleet::check_declaration::CompileClosure::Unprovable;
    };
    let Some(rust) = graph.domain(Domain::Rust) else {
        return cairn_fleet::check_declaration::CompileClosure::Unprovable;
    };
    match packages {
        Some(packages) => rust.selection_closure(declaration, packages),
        None => rust.selection_closure(declaration, &rust.nodes.keys().cloned().collect()),
    }
}

/// Whether any configured check declares inputs at all. The check runners fetch
/// the sealed tree's entry listing only when this holds — with no declared
/// selector anywhere, every key is the whole-tree hash and the listing is dead
/// weight.
pub(crate) fn any_check_declares_inputs<'a>(
    checks: impl IntoIterator<Item = &'a CheckCommand>,
) -> bool {
    checks
        .into_iter()
        .any(|check| check.impact.is_some() || check.scope.is_some())
}

/// Why a `tree: impact` declaration cannot run, when it cannot.
///
/// An impact-slice check sees only the files its `impact` globs select, so it
/// needs globs to select with; a `scope` closure keys on manifests the slice
/// would have to carry wholesale; and a fixer has no tree to write its fix back
/// to. Each is a declaration error, reported on the one check like any other
/// config error rather than failing the project's whole contract.
pub(crate) fn impact_tree_config_error(check: &CheckCommand) -> Option<String> {
    if check.tree != crate::config::project_settings::CheckTree::Impact {
        return None;
    }
    let problem = if check.impact.as_ref().is_none_or(|globs| globs.is_empty()) {
        "declares no `impact` globs, and an impact-slice check sees exactly the files they select"
    } else if check.scope.is_some() {
        "declares `scope`, whose closure keys on the whole tree's manifests rather than a bounded slice"
    } else if check.fixes {
        "declares `fixes: true`, and a slice has no tree to write a fix back to"
    } else {
        return None;
    };
    Some(format!(
        "check declares `tree: impact` but {problem}. Use `tree: full` (the default) or fix \
         the declaration. Nothing was run."
    ))
}

fn resolve_selector(
    check: &CheckCommand,
    extra_inputs: &HashMap<String, Vec<String>>,
    graph: Option<&Arc<ProjectGraph>>,
) -> InputSelector {
    if let Some(error) = impact_tree_config_error(check) {
        let mut definition = check.impact.clone().unwrap_or_default();
        definition.push("tree:impact".to_string());
        definition.sort();
        return InputSelector {
            config_error: Some(error),
            ..InputSelector::unresolved(definition)
        };
    }
    let trigger = match (check.impact.as_ref(), check.scope.as_ref()) {
        (impact, Some(scope)) => resolve_scope(
            scope,
            impact.map_or(&[][..], Vec::as_slice),
            extra_inputs,
            graph,
        ),
        (Some(globs), None) => InputSelector::from_globs(globs),
        (None, None) => InputSelector::everything(),
    };
    trigger.with_main_impact(&check.main_impact)
}

/// A `scope` closure, unioned with the check's own `impact` globs when it
/// declares both. The globs enter the definition as `impact:<glob>`, so adding
/// or removing one re-keys the check like any other definition change.
fn resolve_scope(
    scope: &CheckScopeSelector,
    impact: &[String],
    extra_inputs: &HashMap<String, Vec<String>>,
    graph: Option<&Arc<ProjectGraph>>,
) -> InputSelector {
    let tokens = scope.tokens();
    let mut definition: Vec<String> = tokens
        .iter()
        .map(|token| format!("scope:{token}"))
        .chain(impact.iter().map(|glob| format!("impact:{glob}")))
        .collect();
    definition.sort();

    let Some(graph) = graph else {
        return InputSelector::unresolved(definition);
    };

    // Every token must name a real node in one domain. A scope list spanning two
    // domains has no single ownership rule, and an unknown node name means the
    // graph and the config disagree — both resolve conservatively rather than
    // silently selecting a smaller input set than declared.
    let mut resolved: Option<(Domain, Arc<DomainGraph>)> = None;
    let mut seeds: BTreeSet<String> = BTreeSet::new();
    for token in &tokens {
        let Some((token_domain, node)) = parse_scope_token(token) else {
            log::warn!("check scope token {token:?} is not `rust:<crate>` or `ts:<package>`");
            return InputSelector::unresolved(definition);
        };
        let nodes = match &resolved {
            Some((domain, nodes)) if *domain == token_domain => Arc::clone(nodes),
            Some(_) => {
                log::warn!("check scope {tokens:?} spans more than one domain");
                return InputSelector::unresolved(definition);
            }
            None => {
                // A domain whose derivation hit anything it could not read is
                // absent entirely rather than partial, so its scopes land here.
                let Some(nodes) = graph.domain(token_domain) else {
                    log::warn!(
                        "check scope token {token:?} names a domain whose graph could not be derived"
                    );
                    return InputSelector::unresolved(definition);
                };
                resolved = Some((token_domain, Arc::clone(nodes)));
                Arc::clone(nodes)
            }
        };
        if !nodes.nodes.contains_key(node) {
            log::warn!("check scope token {token:?} names no node in the derived project graph");
            return InputSelector::unresolved(definition);
        }
        seeds.insert(node.to_string());
    }
    let Some((domain, nodes)) = resolved else {
        return InputSelector::unresolved(definition);
    };

    let closure = nodes.forward_closure(&seeds);
    // A node whose file roots could not be derived makes ownership — and so the
    // whole closure's input set — unknowable.
    if closure.iter().any(|name| nodes.nodes[name].roots_unknown) {
        log::warn!("check scope {tokens:?} reaches a node with underivable file roots");
        return InputSelector::unresolved(definition);
    }

    // Extra inputs attach to a NODE, not to a check, so they compose transitively
    // to every check whose closure reaches that node: declaring the migration SQL
    // as an input of `rust:cairn-db` puts it in `rust:cairn-core`'s closure too,
    // because cairn-core's tests compile those migrations in.
    let mut extra: Vec<String> = Vec::new();
    for name in &closure {
        if let Some(globs) = extra_inputs.get(&format!("{}:{name}", domain.prefix())) {
            extra.extend(globs.iter().cloned());
        }
    }
    extra.sort();
    extra.dedup();

    definition.extend(closure.iter().map(|name| format!("closure:{name}")));
    definition.extend(extra.iter().map(|glob| format!("extra:{glob}")));
    definition.sort();

    // The node extras and the check's own globs match the same way, so they
    // share one set; the definition above keeps them apart.
    let globs: Vec<String> = extra.iter().chain(impact).cloned().collect();
    let extra_set = if globs.is_empty() {
        None
    } else {
        match build_glob_set(&globs) {
            Ok(set) => Some(set),
            Err(error) => {
                log::warn!("check scope extra inputs {globs:?} would not compile: {error}");
                return InputSelector::unresolved(definition);
            }
        }
    };

    InputSelector {
        kind: SelectorKind::Closure(ClosureMatcher {
            nodes,
            closure,
            extra: extra_set,
        }),
        main_only: None,
        definition,
        config_error: None,
    }
}

fn parse_scope_token(token: &str) -> Option<(Domain, &str)> {
    let (prefix, node) = token.split_once(':')?;
    let domain = match prefix.trim() {
        "rust" => Domain::Rust,
        "ts" => Domain::Ts,
        _ => return None,
    };
    let node = node.trim();
    (!node.is_empty()).then_some((domain, node))
}

// ---------------------------------------------------------------------------
// Closure matching
// ---------------------------------------------------------------------------

/// The path predicate of a resolved `scope`. It holds the domain graph directly:
/// a matcher exists only for a domain that derived completely, so there is no
/// partial-graph state for matching to reach.
struct ClosureMatcher {
    nodes: Arc<DomainGraph>,
    closure: BTreeSet<String>,
    extra: Option<globset::GlobSet>,
}

impl ClosureMatcher {
    fn matches(&self, path: &str) -> bool {
        if self.nodes.globals.contains(path) {
            return true;
        }
        if self.extra.as_ref().is_some_and(|set| set.is_match(path)) {
            return true;
        }
        // Ownership is longest-prefix-wins across EVERY node in the domain, not
        // just the closure's. The Rust workspace root member's directory
        // (`src-tauri/`) contains every other member, so a shorter-prefix match
        // would attribute all of them to the app crate.
        self.nodes
            .owner(path)
            .is_some_and(|owner| self.closure.contains(owner))
    }
}

// ---------------------------------------------------------------------------
// The graph
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Domain {
    Rust,
    Ts,
}

impl Domain {
    fn prefix(self) -> &'static str {
        match self {
            Domain::Rust => "rust",
            Domain::Ts => "ts",
        }
    }
}

#[derive(Debug, Default)]
struct DomainNode {
    /// Path prefixes this node owns, each ending in `/`.
    roots: Vec<String>,
    /// True when the node exists but its file roots could not be derived.
    roots_unknown: bool,
    /// Names of nodes in the same domain this one depends on, directly.
    deps: BTreeSet<String>,
    /// The subset of `deps` a dependent's build compiles too: a Rust node's
    /// normal and build dependencies, without the ones only its own tests use.
    built_deps: BTreeSet<String>,
    rust_compile: RustCompileEdges,
}

/// Unlike the impact graph, these edges prove which local package Cargo
/// actually resolves. Optional and target-conditional edges are not included.
#[derive(Debug, Default)]
struct RustCompileEdges {
    normal: BTreeSet<String>,
    dev: BTreeSet<String>,
    build: BTreeSet<String>,
    build_script: Option<String>,
    library: Option<String>,
    library_test: bool,
}

#[derive(Debug, Default)]
struct DomainGraph {
    nodes: BTreeMap<String, DomainNode>,
    related_rust_runner: bool,
    /// Exact paths whose change invalidates every node in the domain.
    globals: BTreeSet<String>,
    /// Rust only. Directories (each ending in `/`) of crates the workspace
    /// compiles from a local path without making them members: `[patch]` and
    /// `[replace]` targets and non-member `path` dependencies. A change under
    /// one reaches members through an edge `deps` does not hold.
    conduits: Vec<String>,
    /// Rust only. Why this tree's manifests declare something the graph does
    /// not model, which bars [`DomainGraph::affected_members`] from answering.
    unmodeled: Option<String>,
}

impl DomainGraph {
    fn owner(&self, path: &str) -> Option<&str> {
        let mut best: Option<(&str, usize)> = None;
        for (name, node) in &self.nodes {
            for root in &node.roots {
                if path.starts_with(root.as_str())
                    && best.is_none_or(|(_, length)| root.len() > length)
                {
                    best = Some((name.as_str(), root.len()));
                }
            }
        }
        best.map(|(name, _)| name)
    }

    fn forward_closure(&self, seeds: &BTreeSet<String>) -> BTreeSet<String> {
        let mut out: BTreeSet<String> = BTreeSet::new();
        let mut stack: Vec<String> = seeds.iter().cloned().collect();
        while let Some(name) = stack.pop() {
            if !out.insert(name.clone()) {
                continue;
            }
            if let Some(node) = self.nodes.get(&name) {
                for dep in &node.deps {
                    if !out.contains(dep) {
                        stack.push(dep.clone());
                    }
                }
            }
        }
        out
    }

    /// The workspace members a change to `changed` can affect: each path's
    /// owning member and every member that transitively depends on one over
    /// `deps` (all three dependency tables), sorted by name.
    ///
    /// This is `cache_distance::affected_crates` over `cargo metadata
    /// --no-deps`, answered from the sealed tree. Under-selection is the
    /// failure nobody sees, so wherever the graph is not an exact model the
    /// answer is `None` and the check runs its whole suite: a manifest the
    /// graph does not model ([`DomainGraph::unmodeled`]), a global invalidator
    /// such as the lockfile, a path under a non-member local crate
    /// ([`DomainGraph::conduits`]), or a path no member owns.
    fn affected_members(&self, changed: &[String]) -> Option<Vec<String>> {
        if let Some(reason) = &self.unmodeled {
            log::debug!("{{targets}} selection widens to the whole suite: {reason}");
            return None;
        }
        let mut seeds: Vec<String> = Vec::new();
        for path in changed {
            if self.globals.contains(path)
                || self
                    .conduits
                    .iter()
                    .any(|root| path.starts_with(root.as_str()))
            {
                return None;
            }
            seeds.push(self.owner(path)?.to_string());
        }
        let mut dependents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (name, node) in &self.nodes {
            for dep in &node.deps {
                dependents
                    .entry(dep.as_str())
                    .or_default()
                    .push(name.as_str());
            }
        }
        let mut affected: BTreeSet<String> = BTreeSet::new();
        while let Some(name) = seeds.pop() {
            if !affected.insert(name.clone()) {
                continue;
            }
            for dependent in dependents.get(name.as_str()).into_iter().flatten() {
                if !affected.contains(*dependent) {
                    seeds.push((*dependent).to_string());
                }
            }
        }
        Some(affected.into_iter().collect())
    }

    /// The nodes a test build of `roots` compiles: the roots, every dependency
    /// of theirs (their tests are what is built, so dev-dependencies count),
    /// and the normal and build dependencies of everything reached. A
    /// dependency's own dev-dependencies are never built for a dependent.
    /// `testBuildClosure` in scripts/lib/rust-related.ts is the runner's
    /// answer to the same question, over `cargo metadata`.
    fn test_build_closure(&self, roots: &BTreeSet<String>) -> BTreeSet<String> {
        let mut out: BTreeSet<String> = roots.clone();
        let mut stack: Vec<String> = roots
            .iter()
            .filter_map(|root| self.nodes.get(root))
            .flat_map(|node| node.deps.iter().cloned())
            .collect();
        while let Some(name) = stack.pop() {
            if !out.insert(name.clone()) {
                continue;
            }
            if let Some(node) = self.nodes.get(&name) {
                stack.extend(node.built_deps.iter().cloned());
            }
        }
        out
    }

    /// The test-build closure is an upper bound for proving narrow. Only
    /// the selected roots and unconditional normal edges prove a heavy
    /// compile: optional, target-specific, build and dev edges can be absent
    /// from an ad-hoc invocation even when the test-build graph includes them.
    fn selection_closure(
        &self,
        declaration: &crate::config::project_settings::NarrowMemoryClass,
        selected: &BTreeSet<String>,
    ) -> cairn_fleet::check_declaration::CompileClosure {
        use cairn_fleet::check_declaration::CompileClosure;
        if selected.is_empty()
            || declaration.excludes_crates.is_empty()
            || declaration
                .excludes_crates
                .iter()
                .chain(selected)
                .any(|name| !self.nodes.contains_key(name))
        {
            return CompileClosure::Unprovable;
        }
        let built = self.test_build_closure(selected);
        if declaration
            .excludes_crates
            .iter()
            .any(|name| built.contains(name))
        {
            let mut required = BTreeSet::new();
            let mut stack: Vec<_> = selected.iter().collect();
            while let Some(name) = stack.pop() {
                if required.insert(name.as_str()) {
                    stack.extend(&self.nodes[name].rust_compile.normal);
                }
            }
            if let Some(name) = declaration
                .excludes_crates
                .iter()
                .find(|name| required.contains(name.as_str()))
            {
                return CompileClosure::Reaches(name.clone());
            }
            return CompileClosure::Unprovable;
        }
        if declaration
            .excludes_selected
            .iter()
            .any(|name| !self.nodes.contains_key(name))
            || selected.iter().any(|name| {
                name == RUST_WORKSPACE_HACK || declaration.excludes_selected.contains(name)
            })
        {
            CompileClosure::Unprovable
        } else {
            CompileClosure::Narrow
        }
    }
}

/// The project's dependency graph as derived from one tree's manifests.
///
/// A domain is `None` when anything its derivation treats as authoritative could
/// not be read or parsed. That distinction is the whole point: a domain graph
/// built from the manifests that happened to parse is not a smaller description
/// of the project, it is a WRONG one. A member whose manifest is unreadable
/// vanishes from the member set, so every edge into it is filtered away as
/// external and its directory falls to whichever member's prefix is next
/// longest — and a check scoped to one of its dependents then reuses a verdict
/// that never examined those files. Absent means every scope in the domain keys
/// on the whole tree; partial would mean silently under-invalidating. Domains
/// fail independently, so a malformed `Cargo.toml` costs `ts:` checks nothing.
#[derive(Debug, Default)]
pub(crate) struct ProjectGraph {
    rust: Option<Arc<DomainGraph>>,
    ts: Option<Arc<DomainGraph>>,
}

impl ProjectGraph {
    fn domain(&self, domain: Domain) -> Option<&Arc<DomainGraph>> {
        match domain {
            Domain::Rust => self.rust.as_ref(),
            Domain::Ts => self.ts.as_ref(),
        }
    }
}

// ---------------------------------------------------------------------------
// Derivation
// ---------------------------------------------------------------------------

/// Paths whose content defines the graph. Everything else in the tree can change
/// without moving a single edge, which is exactly what makes the memo below
/// scale with manifest states rather than with commits.
fn is_manifest(path: &str) -> bool {
    if path.starts_with("node_modules/") || path.contains("/node_modules/") {
        return false;
    }
    let base = path.rsplit('/').next().unwrap_or(path);
    base == "Cargo.toml"
        || base == "package.json"
        || (base.starts_with("tsconfig") && base.ends_with(".json"))
}

fn manifest_fingerprint(manifests: &[(&str, &str)]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for (path, blob) in manifests {
        hasher.update(path.as_bytes());
        hasher.update([0u8]);
        hasher.update(blob.as_bytes());
        hasher.update([0u8]);
    }
    format!("{:x}", hasher.finalize())
}

type GraphMemo = Mutex<Vec<(String, Arc<ProjectGraph>)>>;
static GRAPH_MEMO: OnceLock<GraphMemo> = OnceLock::new();

fn memo() -> &'static GraphMemo {
    GRAPH_MEMO.get_or_init(|| Mutex::new(Vec::new()))
}

/// The dependency graph of the tree in `snapshot`, derived from its manifest
/// blobs and memoized on their fingerprint. `None` when the tree cannot be read
/// at all, which degrades every scope selector to whole-tree keying.
fn project_graph(snapshot: &TreeSnapshot<'_>) -> Option<Arc<ProjectGraph>> {
    project_graph_memoized(snapshot, memo())
}

/// The memo is a parameter so a test can supply its own. The shared one is
/// process-global and bounded, so a test asserting reuse through it would be
/// measuring what the rest of the suite derived in parallel rather than what
/// this function does.
fn project_graph_memoized(
    snapshot: &TreeSnapshot<'_>,
    memo: &GraphMemo,
) -> Option<Arc<ProjectGraph>> {
    let entries = snapshot.entries?;
    let manifests: Vec<(&str, &str)> = entries
        .iter()
        .filter(|(path, _)| is_manifest(path))
        .map(|(path, blob)| (path.as_str(), blob.as_str()))
        .collect();
    if manifests.is_empty() {
        return None;
    }
    let fingerprint = manifest_fingerprint(&manifests);

    if let Ok(cache) = memo.lock() {
        if let Some((_, graph)) = cache.iter().find(|(key, _)| key == &fingerprint) {
            return Some(Arc::clone(graph));
        }
    }

    let ids: Vec<&str> = {
        let mut ids: Vec<&str> = manifests.iter().map(|(_, blob)| *blob).collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    };
    let blobs = match snapshot.blobs.read(&ids) {
        Ok(blobs) => blobs,
        Err(error) => {
            log::warn!("check input derivation: could not read manifest blobs: {error}");
            return None;
        }
    };
    // Every manifest must materialize. Dropping the ones that fail would hand
    // derivation a tree that is missing exactly the files that define the graph.
    let mut sources: BTreeMap<&str, &str> = BTreeMap::new();
    for (path, blob) in &manifests {
        let Some(bytes) = blobs.get(*blob) else {
            log::warn!(
                "check input derivation: manifest {path} is absent from the object database"
            );
            return None;
        };
        let Ok(text) = std::str::from_utf8(bytes) else {
            log::warn!("check input derivation: manifest {path} is not valid UTF-8");
            return None;
        };
        sources.insert(*path, text);
    }

    let graph = Arc::new(ProjectGraph {
        rust: derive_rust_graph(&sources).map(Arc::new),
        ts: derive_ts_graph(&sources).map(Arc::new),
    });

    if let Ok(mut cache) = memo.lock() {
        cache.retain(|(key, _)| key != &fingerprint);
        cache.push((fingerprint, Arc::clone(&graph)));
        let overflow = cache.len().saturating_sub(GRAPH_MEMO_CAPACITY);
        cache.drain(..overflow);
    }
    Some(graph)
}

/// Global invalidators of the Rust domain: the workspace manifest (which defines
/// the member list and shared profiles), the lockfile, the cargo config, and a
/// pinned toolchain at either the repo root or the workspace root.
const RUST_GLOBALS: &[&str] = &[
    "src-tauri/Cargo.toml",
    "src-tauri/Cargo.lock",
    "src-tauri/.cargo/config.toml",
    "src-tauri/rust-toolchain",
    "src-tauri/rust-toolchain.toml",
    "rust-toolchain",
    "rust-toolchain.toml",
];

const RUST_WORKSPACE_MANIFEST: &str = "src-tauri/Cargo.toml";
/// The generated crate that sets every scoped build's features (tenet 1503).
/// An edit to it changes what every related build compiles.
const RUST_WORKSPACE_HACK: &str = "cairn-workspace-hack";
const RUST_WORKSPACE_ROOT: &str = "src-tauri";

/// The Rust domain, or `None` if any part of the member list could not be read.
///
/// Every declared member is authoritative: the member set decides which
/// dependency names count as internal edges and which directories are owned, so
/// one member that does not resolve corrupts the graph for members that did.
/// A member path containing a glob (which Cargo permits) also lands here, since
/// this resolves member paths literally.
fn derive_rust_graph(sources: &BTreeMap<&str, &str>) -> Option<DomainGraph> {
    let mut graph = DomainGraph {
        globals: RUST_GLOBALS.iter().map(|path| path.to_string()).collect(),
        related_rust_runner: sources
            .get("package.json")
            .and_then(|source| serde_json::from_str::<serde_json::Value>(source).ok())
            .is_some_and(|package| {
                package["scripts"]["test:rust"].as_str()
                    == Some("bun run scripts/test-rust-nextest.ts related")
            }),
        ..Default::default()
    };
    let workspace_text = sources.get(RUST_WORKSPACE_MANIFEST)?;
    let Ok(workspace) = workspace_text.parse::<toml::Value>() else {
        log::warn!("check input derivation: {RUST_WORKSPACE_MANIFEST} would not parse");
        return None;
    };
    // The explicit member list is authoritative. Globbing for `Cargo.toml` under
    // the workspace root would pick up manifests that are NOT members, such as
    // the patched crates under `src-tauri/vendor/`.
    let members = workspace
        .get("workspace")
        .and_then(|ws| ws.get("members"))
        .and_then(|members| members.as_array())?;

    // Pass one: every member's name and manifest directory.
    let mut parsed: Vec<(String, String, toml::Value)> = Vec::new();
    for member in members {
        let Some(member) = member.as_str() else {
            log::warn!("check input derivation: a workspace member entry is not a string");
            return None;
        };
        let dir = if member == "." {
            RUST_WORKSPACE_ROOT.to_string()
        } else {
            format!("{RUST_WORKSPACE_ROOT}/{}", member.trim_end_matches('/'))
        };
        let manifest_path = format!("{dir}/Cargo.toml");
        let Some(text) = sources.get(manifest_path.as_str()) else {
            log::warn!(
                "check input derivation: workspace member manifest {manifest_path} \
                 is absent from the tree"
            );
            return None;
        };
        let Ok(doc) = text.parse::<toml::Value>() else {
            log::warn!("check input derivation: {manifest_path} would not parse");
            return None;
        };
        let Some(name) = doc
            .get("package")
            .and_then(|package| package.get("name"))
            .and_then(|name| name.as_str())
        else {
            log::warn!("check input derivation: {manifest_path} declares no package name");
            return None;
        };
        parsed.push((name.to_string(), dir, doc));
    }

    let member_names: BTreeSet<&str> = parsed.iter().map(|(name, _, _)| name.as_str()).collect();
    let inherited = workspace
        .get("workspace")
        .and_then(|ws| ws.get("dependencies"))
        .and_then(|deps| deps.as_table());

    let mut locality = RustLocality {
        member_dirs: parsed.iter().map(|(_, dir, _)| dir.clone()).collect(),
        ..Default::default()
    };
    locality.workspace(&workspace, inherited);
    for (_, dir, doc) in &parsed {
        locality.member(dir, doc, inherited);
    }
    locality.check_conduits(sources);
    graph.conduits = locality
        .conduits
        .iter()
        .map(|dir| format!("{dir}/"))
        .collect();
    graph.unmodeled = locality.unmodeled;

    let member_by_dir = parsed
        .iter()
        .map(|(name, dir, _)| (dir.as_str(), name.as_str()))
        .collect();
    // Pass two: internal edges, now that every member name is known.
    for (name, dir, doc) in &parsed {
        let internal = |tables: &[&str]| -> BTreeSet<String> {
            let mut declared = BTreeSet::new();
            collect_cargo_deps(doc, tables, inherited, &mut declared);
            declared
                .into_iter()
                .filter(|dep| dep != name && member_names.contains(dep.as_str()))
                .collect()
        };
        graph.nodes.insert(
            name.clone(),
            DomainNode {
                roots: vec![format!("{dir}/")],
                roots_unknown: false,
                deps: internal(CARGO_DEPENDENCY_TABLES),
                built_deps: internal(CARGO_BUILT_DEPENDENCY_TABLES),
                rust_compile: rust_compile_edges(doc, dir, inherited, &member_by_dir),
            },
        );
    }
    Some(graph)
}

fn rust_compile_edges(
    doc: &toml::Value,
    dir: &str,
    inherited: Option<&toml::Table>,
    member_by_dir: &BTreeMap<&str, &str>,
) -> RustCompileEdges {
    let dependencies = |table: &str| -> BTreeSet<String> {
        doc.get(table)
            .and_then(toml::Value::as_table)
            .into_iter()
            .flatten()
            .filter_map(|(key, value)| {
                let local = value.as_table()?;
                let (detail, parent) =
                    if local.get("workspace").and_then(toml::Value::as_bool) == Some(true) {
                        (inherited?.get(key)?.as_table()?, RUST_WORKSPACE_ROOT)
                    } else {
                        (local, dir)
                    };
                if [local, detail].iter().any(|table| {
                    table
                        .get("optional")
                        .is_some_and(|v| v.as_bool() != Some(false))
                        || table.contains_key("artifact")
                }) {
                    return None;
                }
                let resolved = join_manifest_path(parent, detail.get("path")?.as_str()?)?;
                let package = detail
                    .get("package")
                    .map_or(Some(key.as_str()), toml::Value::as_str)?;
                (member_by_dir.get(resolved.as_str()).copied() == Some(package))
                    .then(|| package.to_string())
            })
            .collect()
    };

    let build_script = match doc.get("package").and_then(|p| p.get("build")) {
        None | Some(toml::Value::Boolean(true)) => join_manifest_path(dir, "build.rs"),
        Some(toml::Value::String(path)) => join_manifest_path(dir, path),
        _ => None,
    };
    let library = match doc.get("lib") {
        Some(lib) if lib.get("required-features").is_some() => None,
        Some(lib) => match lib.get("path") {
            Some(toml::Value::String(path)) => join_manifest_path(dir, path),
            None => join_manifest_path(dir, "src/lib.rs"),
            _ => None,
        },
        None if doc
            .get("package")
            .and_then(|p| p.get("autolib"))
            .and_then(toml::Value::as_bool)
            == Some(false) =>
        {
            None
        }
        None => join_manifest_path(dir, "src/lib.rs"),
    };
    RustCompileEdges {
        normal: dependencies("dependencies"),
        dev: dependencies("dev-dependencies"),
        build: dependencies("build-dependencies"),
        build_script,
        library,
        library_test: doc
            .get("lib")
            .and_then(|lib| lib.get("test"))
            .and_then(toml::Value::as_bool)
            != Some(false),
    }
}

/// Every workspace-internal edge in a Cargo manifest is a name in a dependency
/// table, whichever table it sits in: a `[dev-dependencies]` edge is real (the
/// crate's own tests compile against it), a `[build-dependencies]` edge is real
/// (its build script does), and a `[target.'cfg(unix)'.dependencies]` edge is
/// real on the platforms the check runs on.
const CARGO_DEPENDENCY_TABLES: &[&str] =
    &["dependencies", "dev-dependencies", "build-dependencies"];

/// The tables whose edges a dependent's build compiles as well.
const CARGO_BUILT_DEPENDENCY_TABLES: &[&str] = &["dependencies", "build-dependencies"];

/// Every name in `tables`, at the top level and under each `[target.*]`.
/// `inherited` is the workspace's `[workspace.dependencies]`.
fn collect_cargo_deps(
    doc: &toml::Value,
    tables: &[&str],
    inherited: Option<&toml::Table>,
    out: &mut BTreeSet<String>,
) {
    for table in tables {
        if let Some(table) = doc.get(table).and_then(|value| value.as_table()) {
            push_cargo_deps(table, inherited, out);
        }
    }
    if let Some(targets) = doc.get("target").and_then(|value| value.as_table()) {
        for cfg in targets.values() {
            for table in tables {
                if let Some(table) = cfg.get(table).and_then(|value| value.as_table()) {
                    push_cargo_deps(table, inherited, out);
                }
            }
        }
    }
}

fn push_cargo_deps(
    table: &toml::Table,
    inherited: Option<&toml::Table>,
    out: &mut BTreeSet<String>,
) {
    let package = |value: &toml::Value| {
        value
            .as_table()
            .and_then(|detail| detail.get("package"))
            .and_then(|package| package.as_str())
            .map(str::to_owned)
    };
    for (key, value) in table {
        // `renamed = { package = "real-name", ... }` depends on `real-name`,
        // and `renamed = { workspace = true }` on whatever package the
        // workspace's own `renamed` entry names. Dropping the rename would
        // read an edge into a member as one to an outside crate, and lose it.
        let inherits = value
            .as_table()
            .and_then(|detail| detail.get("workspace"))
            .and_then(|flag| flag.as_bool())
            == Some(true);
        let name = package(value)
            .or_else(|| {
                inherits
                    .then(|| inherited.and_then(|deps| deps.get(key)).and_then(package))
                    .flatten()
            })
            .unwrap_or_else(|| key.clone());
        out.insert(name);
    }
}

/// Every key Cargo documents for a detailed dependency entry. Anything else (a
/// path `base`, a key a newer Cargo adds) changes resolution in a way the graph
/// does not model.
const CARGO_DEPENDENCY_KEYS: &[&str] = &[
    "version",
    "path",
    "git",
    "branch",
    "tag",
    "rev",
    "features",
    "optional",
    "default-features",
    "default_features",
    "package",
    "workspace",
    "registry",
    "registry-index",
    "public",
    "artifact",
    "lib",
    "target",
];

/// Spellings Cargo accepts for dependency tables that [`collect_cargo_deps`]
/// does not read, so an edge declared under one would be missed.
const CARGO_LEGACY_DEPENDENCY_TABLES: &[&str] = &["dev_dependencies", "build_dependencies"];

/// What a Rust workspace's manifests say beyond member-to-member edges, as far
/// as `{targets}` selection is concerned: which non-member crates are compiled
/// from local paths ([`DomainGraph::conduits`]), and whether anything is
/// declared that the graph cannot model ([`DomainGraph::unmodeled`]).
#[derive(Default)]
struct RustLocality {
    /// Every member's directory, without a trailing `/`.
    member_dirs: BTreeSet<String>,
    conduits: BTreeSet<String>,
    unmodeled: Option<String>,
}

impl RustLocality {
    fn widen(&mut self, reason: String) {
        self.unmodeled.get_or_insert(reason);
    }

    /// The workspace manifest's `[patch]`, `[replace]` and
    /// `[workspace.dependencies]`, every path in them relative to the
    /// workspace root.
    fn workspace(&mut self, workspace: &toml::Value, inherited: Option<&toml::Table>) {
        let origin = RUST_WORKSPACE_MANIFEST;
        // Cargo makes the root package a member whether or not `members`
        // lists it, and the graph holds only the listed ones.
        if workspace.get("package").is_some() && !self.member_dirs.contains(RUST_WORKSPACE_ROOT) {
            return self.widen(format!(
                "{origin}: its root package is a member `members` does not list"
            ));
        }
        if let Some(entries) = inherited {
            for (key, value) in entries {
                self.dependency(origin, key, value, RUST_WORKSPACE_ROOT, None);
            }
        }
        match workspace.get("patch") {
            None => {}
            Some(toml::Value::Table(registries)) => {
                for registry in registries.values() {
                    let Some(entries) = registry.as_table() else {
                        return self.widen(format!("{origin}: a [patch] source is not a table"));
                    };
                    for (key, value) in entries {
                        self.replacement(origin, key, value);
                    }
                }
            }
            Some(_) => return self.widen(format!("{origin}: [patch] is not a table")),
        }
        match workspace.get("replace") {
            None => {}
            Some(toml::Value::Table(entries)) => {
                for (key, value) in entries {
                    self.replacement(origin, key, value);
                }
            }
            Some(_) => self.widen(format!("{origin}: [replace] is not a table")),
        }
    }

    /// A `[patch]` or `[replace]` entry. One that points at a member's
    /// directory adds a member-to-member edge under an outside crate's name.
    fn replacement(&mut self, origin: &str, key: &str, value: &toml::Value) {
        let target = value
            .as_table()
            .and_then(|detail| detail.get("path"))
            .and_then(|path| path.as_str())
            .and_then(|path| join_manifest_path(RUST_WORKSPACE_ROOT, path));
        if target.is_some_and(|dir| self.member_dirs.contains(&dir)) {
            return self.widen(format!(
                "{origin}: `{key}` is replaced by a workspace member"
            ));
        }
        self.dependency(origin, key, value, RUST_WORKSPACE_ROOT, None);
    }

    /// A member manifest: its dependency tables at the top level and under
    /// every `[target.*]`, and any build target that reads sources from
    /// outside the member's own directory.
    fn member(&mut self, dir: &str, doc: &toml::Value, inherited: Option<&toml::Table>) {
        let origin = format!("{dir}/Cargo.toml");
        // The root package shares its manifest with the workspace, whose
        // `[patch]` and `[replace]` are classified by `workspace`.
        for section in ["patch", "replace"] {
            if dir != RUST_WORKSPACE_ROOT && doc.get(section).is_some() {
                return self.widen(format!(
                    "{origin}: declares [{section}] outside the workspace root"
                ));
            }
        }
        let mut scopes: Vec<(String, &toml::Value)> = vec![(origin.clone(), doc)];
        match doc.get("target") {
            None => {}
            Some(toml::Value::Table(targets)) => {
                for (cfg, table) in targets {
                    scopes.push((format!("{origin} [target.{cfg}]"), table));
                }
            }
            Some(_) => return self.widen(format!("{origin}: [target] is not a table")),
        }
        for (scope_origin, scope) in scopes {
            if !scope.is_table() {
                return self.widen(format!("{scope_origin}: is not a table"));
            }
            if let Some(legacy) = CARGO_LEGACY_DEPENDENCY_TABLES
                .iter()
                .find(|table| scope.get(**table).is_some())
            {
                return self.widen(format!("{scope_origin}: declares `{legacy}`"));
            }
            for table in CARGO_DEPENDENCY_TABLES {
                match scope.get(*table) {
                    None => {}
                    Some(toml::Value::Table(entries)) => {
                        for (key, value) in entries {
                            self.dependency(&scope_origin, key, value, dir, inherited);
                        }
                    }
                    Some(_) => {
                        return self.widen(format!("{scope_origin}: [{table}] is not a table"))
                    }
                }
            }
        }
        if let Some(path) = target_outside(dir, doc) {
            self.widen(format!(
                "{origin}: a build target reads `{path}` from outside the member"
            ));
        }
    }

    /// One dependency entry, declared by the manifest in `dir`. `inherited` is
    /// the workspace's `[workspace.dependencies]`, absent when classifying
    /// those entries themselves.
    fn dependency(
        &mut self,
        origin: &str,
        key: &str,
        value: &toml::Value,
        dir: &str,
        inherited: Option<&toml::Table>,
    ) {
        let detail = match value {
            toml::Value::String(_) => return,
            toml::Value::Table(detail) => detail,
            _ => {
                return self.widen(format!(
                    "{origin}: dependency `{key}` is neither a version nor a table"
                ))
            }
        };
        if let Some(unknown) = detail
            .keys()
            .find(|name| !CARGO_DEPENDENCY_KEYS.contains(&name.as_str()))
        {
            return self.widen(format!("{origin}: dependency `{key}` declares `{unknown}`"));
        }
        if let Some(flag) = detail.get("workspace") {
            let resolves = flag.as_bool() == Some(true)
                && !detail.contains_key("path")
                && inherited.is_some_and(|entries| entries.contains_key(key));
            if !resolves {
                return self.widen(format!(
                    "{origin}: dependency `{key}` inherits nothing the workspace declares"
                ));
            }
            // The workspace entry it names was classified against the
            // workspace root, where its `path` is relative to.
            return;
        }
        let Some(path) = detail.get("path") else {
            return;
        };
        let Some(target) = path.as_str().and_then(|path| join_manifest_path(dir, path)) else {
            return self.widen(format!(
                "{origin}: dependency `{key}` has a path outside the repository"
            ));
        };
        if !self.member_dirs.contains(&target) {
            self.conduits.insert(target);
        }
    }

    /// A conduit carries only its own files' changes to members, provided it
    /// cannot itself compile anything else local: one that declares a `path`
    /// or workspace-inherited dependency, or whose build target reads a source
    /// from outside its own directory (perhaps a member's), could carry a
    /// member's change around the reverse closure, and one whose manifest is
    /// not in the tree is unknowable.
    fn check_conduits(&mut self, sources: &BTreeMap<&str, &str>) {
        let conduits: Vec<String> = self.conduits.iter().cloned().collect();
        for dir in conduits {
            let manifest_path = format!("{dir}/Cargo.toml");
            let Some(doc) = sources
                .get(manifest_path.as_str())
                .and_then(|text| text.parse::<toml::Value>().ok())
            else {
                return self.widen(format!(
                    "non-member local crate {manifest_path} is absent or will not parse"
                ));
            };
            if let Some(path) = target_outside(&dir, &doc) {
                return self.widen(format!(
                    "non-member local crate {manifest_path} builds `{path}` from outside itself"
                ));
            }
            let mut scopes: Vec<&toml::Value> = vec![&doc];
            scopes.extend(
                doc.get("target")
                    .and_then(|targets| targets.as_table())
                    .into_iter()
                    .flat_map(|targets| targets.values()),
            );
            let tables = CARGO_DEPENDENCY_TABLES
                .iter()
                .chain(CARGO_LEGACY_DEPENDENCY_TABLES);
            for (scope, table) in scopes
                .iter()
                .flat_map(|scope| tables.clone().map(move |table| (scope, table)))
            {
                let local = scope
                    .get(*table)
                    .and_then(|entries| entries.as_table())
                    .into_iter()
                    .flat_map(|entries| entries.values())
                    .any(|value| {
                        value.as_table().is_some_and(|detail| {
                            detail.contains_key("path") || detail.contains_key("workspace")
                        })
                    });
                if local {
                    return self.widen(format!(
                        "non-member local crate {manifest_path} depends on a local crate"
                    ));
                }
            }
        }
    }
}

/// The first build-target source (`build`, `[lib]`, `[[bin]]`, `[[test]]`,
/// `[[bench]]`, `[[example]]` paths) the manifest in `dir` reads from outside
/// `dir`. Targets Cargo discovers on its own always sit inside it.
fn target_outside(dir: &str, doc: &toml::Value) -> Option<String> {
    let mut target_paths: Vec<&toml::Value> = Vec::new();
    if let Some(build) = doc.get("package").and_then(|package| package.get("build")) {
        target_paths.push(build);
    }
    if let Some(path) = doc.get("lib").and_then(|lib| lib.get("path")) {
        target_paths.push(path);
    }
    for kind in ["bin", "test", "bench", "example"] {
        for target in doc
            .get(kind)
            .and_then(|targets| targets.as_array())
            .into_iter()
            .flatten()
        {
            target_paths.extend(target.get("path"));
        }
    }
    target_paths
        .into_iter()
        .filter_map(|path| path.as_str())
        .find(|path| {
            !join_manifest_path(dir, path)
                .is_some_and(|resolved| resolved.starts_with(&format!("{dir}/")))
        })
        .map(str::to_string)
}

/// `relative` resolved against the repository-relative directory `dir`, with
/// `.` and `..` folded away. `None` for an absolute path or one that climbs out
/// of the repository.
fn join_manifest_path(dir: &str, relative: &str) -> Option<String> {
    if relative.starts_with('/') || relative.contains('\\') || relative.contains(':') {
        return None;
    }
    let mut parts: Vec<&str> = dir.split('/').filter(|part| !part.is_empty()).collect();
    for segment in relative.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            segment => parts.push(segment),
        }
    }
    Some(parts.join("/"))
}

/// Global invalidators of the TypeScript domain. The root `package.json` defines
/// the workspace set, the lockfile pins every resolved version, and the bundler
/// and test-runner configs govern every workspace's compilation. Root-level
/// `tsconfig*.json` files are added from the tree in [`derive_ts_graph`].
const TS_GLOBALS: &[&str] = &[
    "package.json",
    "bun.lock",
    "bun.lockb",
    "vite.config.ts",
    "vitest.config.ts",
];

const TS_ROOT_MANIFEST: &str = "package.json";
const TS_ROOT_TSCONFIG: &str = "tsconfig.json";

// Relative imports from scripts cross into these workspaces without manifest
// edges. A cross-language test pins this list to scripts/lib/ts-workspaces.ts.
const SCRIPTS_IMPORTED_WORKSPACE_PATHS: &[&str] = &[
    "packages/page-kit/build.ts",
    "web/src/pages/docs/acknowledgments-credits.ts",
];

/// The TypeScript domain, or `None` if a manifest or tsconfig that defines it
/// could not be read. Same rule as the Rust side: a workspace we cannot name or
/// an alias we cannot see would narrow a closure without saying so.
fn derive_ts_graph(sources: &BTreeMap<&str, &str>) -> Option<DomainGraph> {
    let mut graph = DomainGraph {
        globals: TS_GLOBALS.iter().map(|path| path.to_string()).collect(),
        ..Default::default()
    };
    // Every root-level tsconfig governs the root compilation, whatever it is named.
    for path in sources.keys() {
        if !path.contains('/') && path.starts_with("tsconfig") && path.ends_with(".json") {
            graph.globals.insert((*path).to_string());
        }
    }

    // Parse every tsconfig up front, because their `paths` aliases are edges: a
    // TypeScript import crosses a package boundary through an alias whether or
    // not a dependency is declared. One that will not parse means edges we
    // cannot see, not edges that are absent.
    let mut tsconfigs: BTreeMap<&str, serde_json::Value> = BTreeMap::new();
    for (path, text) in sources {
        let base = path.rsplit('/').next().unwrap_or(path);
        if !(base.starts_with("tsconfig") && base.ends_with(".json")) {
            continue;
        }
        let Ok(doc) = json5::from_str::<serde_json::Value>(text) else {
            log::warn!("check input derivation: {path} would not parse");
            return None;
        };
        tsconfigs.insert(*path, doc);
    }

    let root_text = sources.get(TS_ROOT_MANIFEST)?;
    let Ok(root) = json5::from_str::<serde_json::Value>(root_text) else {
        log::warn!("check input derivation: {TS_ROOT_MANIFEST} would not parse");
        return None;
    };
    let Some(root_name) = root.get("name").and_then(|name| name.as_str()) else {
        log::warn!("check input derivation: {TS_ROOT_MANIFEST} declares no package name");
        return None;
    };

    let patterns = workspace_patterns(&root)?;
    let workspace_matcher = build_workspace_matcher(&patterns)?;

    // (package name, package directory, parsed manifest). The root package's
    // directory is the repo root, so it is kept out of the prefix rule below and
    // gets its roots from the root tsconfig's `include` instead.
    let mut packages: Vec<(String, String, serde_json::Value)> = Vec::new();
    for (path, text) in sources {
        let Some(dir) = path.strip_suffix("/package.json") else {
            continue;
        };
        if !workspace_matcher.is_match(dir) {
            continue;
        }
        // A matched workspace owns a directory whether or not we can read it, so
        // one we cannot name is a directory whose files would fall to another
        // node by prefix and be keyed under the wrong closure.
        let Ok(doc) = json5::from_str::<serde_json::Value>(text) else {
            log::warn!("check input derivation: {path} would not parse");
            return None;
        };
        let Some(name) = doc.get("name").and_then(|name| name.as_str()) else {
            log::warn!("check input derivation: workspace manifest {path} declares no name");
            return None;
        };
        packages.push((name.to_string(), dir.to_string(), doc));
    }

    let (root_roots, root_roots_unknown) = match tsconfigs.get(TS_ROOT_TSCONFIG) {
        Some(doc) => match tsconfig_include_roots(doc) {
            Some(roots) if !roots.is_empty() => (roots, false),
            _ => (Vec::new(), true),
        },
        None => (Vec::new(), true),
    };
    graph.nodes.insert(
        root_name.to_string(),
        DomainNode {
            roots: root_roots,
            roots_unknown: root_roots_unknown,
            ..Default::default()
        },
    );
    for (name, dir, _) in &packages {
        graph.nodes.insert(
            name.clone(),
            DomainNode {
                roots: vec![format!("{dir}/")],
                roots_unknown: false,
                ..Default::default()
            },
        );
    }

    let has_scripts = tsconfigs.contains_key("scripts/tsconfig.json");
    if has_scripts {
        // Scripts have their own compilation but no package manifest. Keep this
        // synthetic workspace aligned with scripts/lib/ts-workspaces.ts.
        graph.nodes.insert(
            "scripts".to_string(),
            DomainNode {
                roots: vec!["scripts/".to_string()],
                roots_unknown: false,
                deps: BTreeSet::from([root_name.to_string()]),
                ..Default::default()
            },
        );
    }

    let package_names: BTreeSet<String> = graph.nodes.keys().cloned().collect();
    // Package directories, longest first, for resolving a tsconfig alias target
    // and a tsconfig's own owner onto a workspace.
    let mut dirs: Vec<(String, String)> = packages
        .iter()
        .map(|(name, dir, _)| (format!("{dir}/"), name.clone()))
        .collect();
    if has_scripts {
        dirs.push(("scripts/".to_string(), "scripts".to_string()));
    }
    dirs.sort_by_key(|(dir, _)| std::cmp::Reverse(dir.len()));

    if has_scripts {
        // These relative imports cross workspace boundaries without manifest or
        // alias edges. Resolve their owners by directory, not package name.
        let deps: BTreeSet<String> = SCRIPTS_IMPORTED_WORKSPACE_PATHS
            .iter()
            .filter_map(|path| graph.owner(path).map(str::to_string))
            .collect();
        if let Some(node) = graph.nodes.get_mut("scripts") {
            node.deps.extend(deps);
        }
    }

    // Declared dependency edges.
    for (name, doc) in std::iter::once((root_name.to_string(), &root))
        .chain(packages.iter().map(|(name, _, doc)| (name.clone(), doc)))
    {
        let mut deps = BTreeSet::new();
        for table in ["dependencies", "devDependencies", "peerDependencies"] {
            let Some(table) = doc.get(table).and_then(|value| value.as_object()) else {
                continue;
            };
            for key in table.keys() {
                if key != &name && package_names.contains(key.as_str()) {
                    deps.insert(key.clone());
                }
            }
        }
        if let Some(node) = graph.nodes.get_mut(&name) {
            node.deps.extend(deps);
        }
    }

    // Alias edges. TypeScript imports cross package boundaries through tsconfig
    // `paths`, not only through package.json dependencies, so an alias target
    // landing inside another workspace IS an edge — this is the mechanism a
    // hand-written glob list has no way to see.
    for (path, doc) in &tsconfigs {
        let config_dir = path.rsplit_once('/').map(|(dir, _)| dir).unwrap_or("");
        let owner = dirs
            .iter()
            .find(|(dir, _)| {
                config_dir == dir.trim_end_matches('/') || config_dir.starts_with(dir.as_str())
            })
            .map(|(_, name)| name.clone())
            .unwrap_or_else(|| root_name.to_string());
        for target in tsconfig_alias_targets(doc) {
            let resolved = join_relative(config_dir, &target);
            let Some((_, aliased)) = dirs
                .iter()
                .find(|(dir, _)| resolved.starts_with(dir.as_str()))
            else {
                continue;
            };
            if aliased == &owner {
                continue;
            }
            let aliased = aliased.clone();
            if let Some(node) = graph.nodes.get_mut(&owner) {
                node.deps.insert(aliased);
            }
        }
    }

    Some(graph)
}

/// The declared workspace patterns, or `None` if the declaration is not one this
/// understands in full. `workspaces` decides which package manifests become
/// nodes at all, so a pattern dropped here removes a real workspace from the
/// graph and every edge into it — the same silent narrowing a missing Cargo
/// member causes. A project declaring no workspaces is not that: it is an
/// ordinary root-only project, and yields an empty pattern list.
fn workspace_patterns(root: &serde_json::Value) -> Option<Vec<String>> {
    let array = match root.get("workspaces") {
        None | Some(serde_json::Value::Null) => return Some(Vec::new()),
        Some(serde_json::Value::Array(array)) => array,
        // The object form is npm's, where the patterns live under `packages`.
        Some(serde_json::Value::Object(object)) => match object.get("packages") {
            None => return Some(Vec::new()),
            Some(serde_json::Value::Array(array)) => array,
            Some(_) => {
                log::warn!("check input derivation: `workspaces.packages` is not an array");
                return None;
            }
        },
        Some(_) => {
            log::warn!("check input derivation: `workspaces` is neither an array nor an object");
            return None;
        }
    };
    array
        .iter()
        .map(|value| {
            let Some(pattern) = value.as_str() else {
                log::warn!("check input derivation: a `workspaces` entry is not a string");
                return None;
            };
            Some(pattern.trim_end_matches('/').to_string())
        })
        .collect()
}

/// Workspace patterns are matched with npm/bun semantics, where `packages/*` is
/// one directory level — unlike the `impact` glob matcher, which deliberately
/// lets `*` cross separators.
///
/// `None` when any pattern will not compile, which fails the domain. Compiling
/// the subset that happened to be valid would silently drop the workspaces the
/// rest select. An empty list compiles to a matcher that matches nothing, which
/// is the honest answer for a project with no workspaces.
fn build_workspace_matcher(patterns: &[String]) -> Option<globset::GlobSet> {
    let mut builder = globset::GlobSetBuilder::new();
    for pattern in patterns {
        let glob = globset::GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|error| {
                log::warn!("check input derivation: workspace pattern {pattern:?}: {error}")
            })
            .ok()?;
        builder.add(glob);
    }
    builder.build().ok()
}

/// Directory roots a tsconfig's `include` selects, normalized to `dir/` prefixes.
/// `None` when it declares no `include`, which makes the owning node's roots
/// unknown. A file that will not parse never reaches here — it fails the domain.
fn tsconfig_include_roots(doc: &serde_json::Value) -> Option<Vec<String>> {
    let include = doc.get("include")?.as_array()?;
    let mut roots: Vec<String> = include
        .iter()
        .filter_map(|value| value.as_str())
        .map(literal_prefix)
        .filter(|root| !root.is_empty())
        .collect();
    roots.sort();
    roots.dedup();
    Some(roots)
}

/// The literal directory prefix of an include/alias pattern: everything up to
/// the first wildcard, trimmed back to a directory boundary and terminated with
/// `/`. `src` → `src/`; `src/**/*.ts` → `src/`.
fn literal_prefix(pattern: &str) -> String {
    let pattern = pattern.trim_start_matches("./");
    let literal = match pattern.find(['*', '?']) {
        Some(index) => match pattern[..index].rfind('/') {
            Some(slash) => &pattern[..slash],
            None => "",
        },
        None => pattern,
    };
    let literal = literal.trim_end_matches('/');
    if literal.is_empty() {
        String::new()
    } else {
        format!("{literal}/")
    }
}

fn tsconfig_alias_targets(doc: &serde_json::Value) -> Vec<String> {
    let Some(paths) = doc
        .get("compilerOptions")
        .and_then(|options| options.get("paths"))
        .and_then(|paths| paths.as_object())
    else {
        return Vec::new();
    };
    paths
        .values()
        .filter_map(|value| value.as_array())
        .flatten()
        .filter_map(|value| value.as_str())
        .map(str::to_string)
        .collect()
}

/// Resolve a tsconfig-relative target against the config's own directory.
fn join_relative(dir: &str, target: &str) -> String {
    let target = target.trim_start_matches("./");
    if dir.is_empty() {
        target.to_string()
    } else {
        format!("{dir}/{target}")
    }
}

#[cfg(test)]
pub(crate) mod fixtures {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// An in-memory sealed tree: `(path, blob_id)` entries plus the bytes those
    /// ids point at, with a read counter so the derivation memo is observable.
    pub(crate) struct TreeFixture {
        entries: Vec<(String, String)>,
        blobs: HashMap<String, Vec<u8>>,
        reads: AtomicUsize,
    }

    fn blob_id(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        format!("{:x}", hasher.finalize())
    }

    impl TreeFixture {
        pub(crate) fn new() -> Self {
            Self {
                entries: Vec::new(),
                blobs: HashMap::new(),
                reads: AtomicUsize::new(0),
            }
        }

        /// A file whose CONTENT matters (a manifest).
        pub(crate) fn file(mut self, path: &str, content: &str) -> Self {
            let id = blob_id(content.as_bytes());
            self.blobs.insert(id.clone(), content.as_bytes().to_vec());
            self.entries.push((path.to_string(), id));
            self
        }

        /// An ordinary source path whose content is irrelevant to the graph.
        /// `version` distinguishes two trees that differ only in source content.
        pub(crate) fn source(mut self, path: &str, version: &str) -> Self {
            self.entries.push((
                path.to_string(),
                blob_id(format!("{path}:{version}").as_bytes()),
            ));
            self
        }

        pub(crate) fn entries(&self) -> Vec<(String, String)> {
            let mut entries = self.entries.clone();
            entries.sort();
            entries
        }

        pub(crate) fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }
    }

    impl BlobReader for TreeFixture {
        fn read(&self, ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(ids
                .iter()
                .filter_map(|id| {
                    self.blobs
                        .get(*id)
                        .map(|bytes| ((*id).to_string(), bytes.clone()))
                })
                .collect())
        }
    }

    pub(crate) fn repo_root() -> PathBuf {
        // src-tauri/os/cairn-core -> repo root
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(3)
            .expect("cairn-core sits three levels under the repo root")
            .to_path_buf()
    }

    /// This repository's REAL manifests as a sealed-tree fixture. The graph the
    /// engine derives from it is the graph it derives in production, so the
    /// assertions below are about the actual workspace rather than a model of it.
    pub(crate) fn real_workspace() -> TreeFixture {
        let root = repo_root();
        let mut paths: Vec<String> = vec![
            "src-tauri/Cargo.toml".to_string(),
            "package.json".to_string(),
            "tsconfig.json".to_string(),
            "tsconfig.node.json".to_string(),
            "scripts/tsconfig.json".to_string(),
        ];
        let workspace: toml::Value = std::fs::read_to_string(root.join("src-tauri/Cargo.toml"))
            .expect("the workspace manifest is readable")
            .parse()
            .expect("the workspace manifest parses");
        for member in workspace["workspace"]["members"]
            .as_array()
            .expect("members is an array")
        {
            let member = member.as_str().expect("a member is a string");
            if member == "." {
                continue;
            }
            paths.push(format!("src-tauri/{member}/Cargo.toml"));
        }
        for workspace_dir in ["web"].into_iter().map(PathBuf::from).chain(
            // input-reads: packages/*/package.json, packages/*/tsconfig.json
            std::fs::read_dir(root.join("packages"))
                .expect("packages/ exists")
                .filter_map(Result::ok)
                .map(|entry| PathBuf::from("packages").join(entry.file_name())),
        ) {
            for name in ["package.json", "tsconfig.json"] {
                paths.push(
                    workspace_dir
                        .join(name)
                        .to_string_lossy()
                        .replace('\\', "/"),
                );
            }
        }

        // Patched crates, whose manifests a sealed tree carries like any other.
        // input-reads: src-tauri/vendor/*/Cargo.toml
        if let Ok(vendored) = std::fs::read_dir(root.join("src-tauri/vendor")) {
            for entry in vendored.filter_map(Result::ok) {
                paths.push(format!(
                    "src-tauri/vendor/{}/Cargo.toml",
                    entry.file_name().to_string_lossy()
                ));
            }
        }

        let mut fixture = TreeFixture::new();
        for path in paths {
            if let Ok(content) = std::fs::read_to_string(root.join(&path)) {
                fixture = fixture.file(&path, &content);
            }
        }
        fixture
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{real_workspace, repo_root, TreeFixture};

    #[test]
    fn a_selected_exclusion_does_not_erase_a_heavy_compile_proof() {
        use cairn_fleet::check_declaration::CompileClosure;
        let fixture = real_workspace();
        let entries = fixture.entries();
        let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
        let declaration = crate::config::project_settings::NarrowMemoryClass {
            excludes_crates: vec!["cairn-core".into(), "cairn".into()],
            excludes_selected: vec!["cairn-vcs".into()],
        };
        let packages = BTreeSet::from(["cairn-core".into(), "cairn-vcs".into()]);
        assert_eq!(
            selection_closure(&snapshot, &declaration, Some(&packages)),
            CompileClosure::Reaches("cairn-core".into())
        );
    }

    #[test]
    fn an_optional_dependency_is_not_proof_of_a_heavy_compile() {
        use cairn_fleet::check_declaration::CompileClosure;
        let fixture = TreeFixture::new()
            .file(
                "src-tauri/Cargo.toml",
                r#"[workspace]
members = ["light", "heavy"]
"#,
            )
            .file(
                "src-tauri/light/Cargo.toml",
                r#"[package]
name = "light"
version = "0.1.0"
[dependencies]
heavy = { path = "../heavy", optional = true }
"#,
            )
            .file(
                "src-tauri/heavy/Cargo.toml",
                r#"[package]
name = "heavy"
version = "0.1.0"
"#,
            );
        let entries = fixture.entries();
        let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
        let declaration = crate::config::project_settings::NarrowMemoryClass {
            excludes_crates: vec!["heavy".into()],
            excludes_selected: vec![],
        };
        let graph = project_graph(&snapshot).expect("workspace graph");
        let rust = graph.domain(Domain::Rust).expect("Rust graph");
        let packages = BTreeSet::from(["light".into()]);
        assert!(rust.test_build_closure(&packages).contains("heavy"));
        assert_eq!(
            rust.selection_closure(&declaration, &packages),
            CompileClosure::Unprovable
        );
    }
    use super::*;
    use crate::config::project_settings::{CheckPolicy, CheckResourceClass, CheckWhen};

    fn check(command: &str, impact: Option<&[&str]>, scope: Option<&[&str]>) -> CheckCommand {
        CheckCommand {
            command: command.to_string(),
            full_command: None,
            impact: impact.map(|globs| globs.iter().map(|g| g.to_string()).collect()),
            scope: scope.map(|tokens| {
                CheckScopeSelector::Many(tokens.iter().map(|t| t.to_string()).collect())
            }),
            main_impact: Vec::new(),
            policy: CheckPolicy::Advisory,
            when: CheckWhen::Write,
            resource_class: CheckResourceClass::Shared,
            timeout: None,
            executor: None,
            verdict_environment: Vec::new(),
            verdict_platforms: None,
            fixes: false,
            base_relative: false,
            main_cadence: None,
            tree: Default::default(),
            narrow_memory_class: None,
            merge_queue: None,
        }
    }

    #[test]
    fn workspace_runner_support_uses_evaluated_helper_and_fails_closed() {
        let verify = |fixture: &TreeFixture| {
            let entries = fixture.entries();
            workspace_runner_support(&TreeSnapshot::new(Some(&entries), fixture))
        };
        let supported = TreeFixture::new().file(
            "scripts/lib/extra-inputs.ts",
            "export const CHECK_RUNNER_INPUTS_VERSION = 1;",
        );
        assert!(verify(&supported).is_ok());
        for old in [
            "export function loadExtraInputs() { return checkoutConfig; }",
            "export const CHECK_RUNNER_INPUTS_VERSION = 2;",
        ] {
            let fixture = TreeFixture::new().file("scripts/lib/extra-inputs.ts", old);
            assert!(verify(&fixture).is_err());
        }
        let missing_blob = TreeFixture::new().source("scripts/lib/extra-inputs.ts", "missing");
        assert!(verify(&missing_blob).is_err());
        assert!(workspace_runner_support(&TreeSnapshot::empty()).is_err());
        assert!(verify(&TreeFixture::new()).is_ok());
    }

    fn extra(pairs: &[(&str, &[&str])]) -> HashMap<String, Vec<String>> {
        pairs
            .iter()
            .map(|(node, globs)| {
                (
                    (*node).to_string(),
                    globs.iter().map(|g| (*g).to_string()).collect(),
                )
            })
            .collect()
    }

    fn resolve(
        check: &CheckCommand,
        extra_inputs: &HashMap<String, Vec<String>>,
        fixture: &TreeFixture,
    ) -> InputSelector {
        let entries = fixture.entries();
        let snapshot = TreeSnapshot::new(Some(&entries), fixture);
        resolve_one(check, extra_inputs, &snapshot)
    }

    fn graph_of(fixture: &TreeFixture) -> Arc<ProjectGraph> {
        let entries = fixture.entries();
        let snapshot = TreeSnapshot::new(Some(&entries), fixture);
        project_graph(&snapshot).expect("the fixture derives a graph")
    }

    /// The domain graph, asserting it derived. A domain that failed is absent
    /// rather than partial, so this is also how a test says "this fixture is
    /// well-formed enough that the assertions below are about edges, not about
    /// derivation giving up".
    fn domain_of(fixture: &TreeFixture, domain: Domain) -> Arc<DomainGraph> {
        graph_of(fixture)
            .domain(domain)
            .map(Arc::clone)
            .unwrap_or_else(|| panic!("the fixture derives its {:?} domain", domain))
    }

    fn names(set: &BTreeSet<String>) -> Vec<&str> {
        set.iter().map(String::as_str).collect()
    }

    fn seed(name: &str) -> BTreeSet<String> {
        BTreeSet::from([name.to_string()])
    }

    // --- graph derivation against the real workspace -----------------------

    #[test]
    fn the_real_rust_workspace_derives_its_own_edges() {
        let fixture = real_workspace();
        let rust = domain_of(&fixture, Domain::Rust);

        // The member list is read here independently of the derivation, so a
        // member the derivation drops, merges, or roots elsewhere fails this,
        // while a crate added to the workspace is covered without an edit.
        let manifest: toml::Value =
            std::fs::read_to_string(repo_root().join("src-tauri/Cargo.toml"))
                .expect("the workspace manifest is readable")
                .parse()
                .expect("the workspace manifest parses");
        let declared: BTreeSet<String> = manifest["workspace"]["members"]
            .as_array()
            .expect("members is an array")
            .iter()
            .map(
                |member| match member.as_str().expect("a member is a string") {
                    "." => "src-tauri/".to_string(),
                    member => format!("src-tauri/{}/", member.trim_end_matches('/')),
                },
            )
            .collect();
        let rooted: BTreeSet<String> = rust
            .nodes
            .values()
            .flat_map(|node| node.roots.iter().cloned())
            .collect();
        assert_eq!(
            rooted, declared,
            "every declared workspace member becomes a node rooted at its own directory"
        );
        assert_eq!(
            rust.nodes.len(),
            declared.len(),
            "one node per member: {:?}",
            rust.nodes.keys().collect::<Vec<_>>()
        );
        // A path dependency reachable ONLY through cairn-symbols. A hand-written
        // glob list has no way to know this edge exists.
        assert!(rust.nodes["cairn-symbols"]
            .deps
            .contains("ast-grep-outline"));
        // cairn-core dev-depends on itself; a self-edge is not an edge.
        assert!(!rust.nodes["cairn-core"].deps.contains("cairn-core"));
    }

    #[test]
    fn the_real_ts_workspaces_include_the_alias_edge() {
        let fixture = real_workspace();
        let ts = domain_of(&fixture, Domain::Ts);
        for path in SCRIPTS_IMPORTED_WORKSPACE_PATHS {
            let owner = ts
                .owner(path)
                .expect("scripts import belongs to a workspace");
            assert!(ts.nodes["scripts"].deps.contains(owner));
        }
    }

    #[test]
    fn scripts_scope_resolves_sources_configs_and_imported_workspaces() {
        let fixture = TreeFixture::new()
            .file(
                "package.json",
                r#"{"name":"app","workspaces":["packages/*","web"]}"#,
            )
            .file("tsconfig.json", r#"{"include":["src"]}"#)
            .file("scripts/tsconfig.json", r#"{"include":["**/*.ts"]}"#)
            .file(
                "packages/page-kit/package.json",
                r#"{"name":"renamed-pages"}"#,
            )
            .file("web/package.json", r#"{"name":"renamed-web"}"#)
            .file("packages/unrelated/package.json", r#"{"name":"unrelated"}"#);
        let selector = resolve(
            &check("tsc --noEmit -p scripts", None, Some(&["ts:scripts"])),
            &extra(&[("ts:scripts", &["api/**"])]),
            &fixture,
        );
        assert!(selector.narrows(), "scripts is a known graph node");
        for path in [
            "scripts/typecheck.ts",
            "scripts/tsconfig.json",
            "src/App.tsx",
            "api/src/routes.ts",
            "packages/page-kit/build.ts",
            "web/src/pages/docs/acknowledgments-credits.ts",
        ] {
            assert!(selector.matches(path), "scripts closure includes {path}");
        }
        assert!(!selector.matches("docs/checks.md"));
        assert!(!selector.matches("packages/unrelated/src/index.ts"));
    }

    #[test]
    fn scripts_tsconfig_aliases_belong_to_scripts_not_the_root() {
        let fixture = TreeFixture::new()
            .file(
                "package.json",
                r#"{"name":"app","workspaces":["scripts/tools"]}"#,
            )
            .file("tsconfig.json", r#"{"include":["src"]}"#)
            .file(
                "scripts/tsconfig.json",
                r#"{"compilerOptions":{"paths":{"tools":["tools/src/index.ts"]}}}"#,
            )
            .file("scripts/tools/package.json", r#"{"name":"tools"}"#);
        let ts = domain_of(&fixture, Domain::Ts);
        assert!(ts.nodes["scripts"].deps.contains("tools"));
        assert!(!ts.nodes["app"].deps.contains("tools"));

        let absent = TreeFixture::new()
            .file("package.json", r#"{"name":"app"}"#)
            .file("tsconfig.json", r#"{"include":["src"]}"#);
        assert!(!domain_of(&absent, Domain::Ts).nodes.contains_key("scripts"));
    }

    // --- graph derivation: generality and degradation ----------------------

    const WORKSPACE_MANIFEST: &str = r#"
[workspace]
members = [".", "os/leaf", "os/mid"]
[package]
name = "app"
[dependencies]
mid = { path = "os/mid", package = "cairn-mid" }
"#;

    fn three_crate_workspace() -> TreeFixture {
        TreeFixture::new()
            .file("src-tauri/Cargo.toml", WORKSPACE_MANIFEST)
            // A manifest that is NOT a declared member. Globbing for Cargo.toml
            // would pick it up; the member list does not.
            .file("src-tauri/os/Cargo.toml", "[workspace]\nmembers = []\n")
            .file(
                "src-tauri/os/leaf/Cargo.toml",
                "[package]\nname = \"leaf\"\n",
            )
            .file(
                "src-tauri/os/mid/Cargo.toml",
                "[package]\nname = \"cairn-mid\"\n\
                 [target.'cfg(unix)'.dependencies]\n\
                 leaf = { path = \"../leaf\" }\n\
                 libc = \"0.2\"\n",
            )
            .source("src-tauri/os/leaf/src/lib.rs", "v1")
            .source("src-tauri/os/mid/src/lib.rs", "v1")
            .source("src-tauri/src/main.rs", "v1")
    }

    #[test]
    fn a_target_cfg_dependency_table_is_a_real_edge() {
        let rust = domain_of(&three_crate_workspace(), Domain::Rust);
        assert_eq!(
            names(&rust.forward_closure(&seed("cairn-mid"))),
            vec!["cairn-mid", "leaf"],
            "a cfg-gated path dependency is an input on the platforms checks run on"
        );
        // A renamed dependency resolves through `package = "..."`.
        assert!(rust.nodes["app"].deps.contains("cairn-mid"));
    }

    #[test]
    fn a_non_member_manifest_is_not_a_member() {
        let rust = domain_of(&three_crate_workspace(), Domain::Rust);
        assert_eq!(
            names(&rust.nodes.keys().cloned().collect()),
            vec!["app", "cairn-mid", "leaf"]
        );
    }

    #[test]
    fn an_unparseable_workspace_manifest_degrades_to_the_whole_tree() {
        let fixture = TreeFixture::new()
            .file("src-tauri/Cargo.toml", "[workspace\nmembers = broken")
            .source("src-tauri/os/cairn-core/src/lib.rs", "v1");
        let selector = resolve(
            &check("cargo test", None, Some(&["rust:cairn-core"])),
            &HashMap::new(),
            &fixture,
        );
        assert!(!selector.narrows(), "an underivable closure cannot narrow");
        assert!(selector.is_declared());
        assert!(selector.matches("anything/at/all"));
    }

    #[test]
    fn an_unknown_scope_token_degrades_to_the_whole_tree() {
        let fixture = real_workspace();
        for tokens in [
            vec!["rust:no-such-crate"],
            vec!["nonsense"],
            // A scope spanning two domains has no single ownership rule.
            vec!["rust:cairn-core", "ts:cairn"],
        ] {
            let selector = resolve(
                &check("cargo test", None, Some(&tokens)),
                &HashMap::new(),
                &fixture,
            );
            assert!(!selector.narrows(), "{tokens:?} must not narrow");
            assert!(selector.matches("docs/checks.md"));
        }
    }

    #[test]
    fn graph_derivation_is_memoized_on_the_manifests_alone() {
        // Two trees whose manifests are byte-identical and whose SOURCE differs.
        // Derivation must read blobs once across both: planning cost scales with
        // manifest states, never with commits.
        let first = three_crate_workspace();
        let second = TreeFixture::new()
            .file("src-tauri/Cargo.toml", WORKSPACE_MANIFEST)
            .file("src-tauri/os/Cargo.toml", "[workspace]\nmembers = []\n")
            .file(
                "src-tauri/os/leaf/Cargo.toml",
                "[package]\nname = \"leaf\"\n",
            )
            .file(
                "src-tauri/os/mid/Cargo.toml",
                "[package]\nname = \"cairn-mid\"\n\
                 [target.'cfg(unix)'.dependencies]\n\
                 leaf = { path = \"../leaf\" }\n\
                 libc = \"0.2\"\n",
            )
            .source("src-tauri/os/leaf/src/lib.rs", "v2")
            .source("src-tauri/os/mid/src/lib.rs", "v2")
            .source("src-tauri/src/main.rs", "v2");

        let entries = first.entries();
        let snapshot = TreeSnapshot::new(Some(&entries), &first);

        // Reuse across trees, against a memo this test owns.
        let memo: GraphMemo = Mutex::new(Vec::new());
        let second_entries = second.entries();
        assert!(project_graph_memoized(&snapshot, &memo).is_some());
        assert!(
            project_graph_memoized(&TreeSnapshot::new(Some(&second_entries), &second), &memo)
                .is_some()
        );
        assert_eq!(
            second.reads(),
            0,
            "a tree whose manifests are unchanged reuses the memoized graph"
        );
    }

    // --- acceptance: selection ---------------------------------------------

    #[test]
    fn a_dependency_s_change_is_an_input_of_its_dependents_only() {
        let fixture = real_workspace();
        let core = resolve(
            &check("cargo test", None, Some(&["rust:cairn-core"])),
            &HashMap::new(),
            &fixture,
        );
        let cmd = resolve(
            &check("cargo test", None, Some(&["rust:cairn-cmd"])),
            &HashMap::new(),
            &fixture,
        );
        let vcs = "src-tauri/os/cairn-vcs/src/lib.rs";
        assert!(core.matches(vcs), "cairn-core compiles against cairn-vcs");
        assert!(!cmd.matches(vcs), "cairn-cmd does not");
        // Both still own their own sources.
        assert!(cmd.matches("src-tauri/os/cairn-cmd/src/main.rs"));
    }

    #[test]
    fn a_scope_list_unions_its_closures() {
        let fixture = real_workspace();
        let selector = resolve(
            &check(
                "cargo test",
                None,
                Some(&["rust:cairn-core", "rust:cairn-orch"]),
            ),
            &HashMap::new(),
            &fixture,
        );
        // An unknown token degrades the whole selector to every path, which
        // would make the negative assertion below fail for the wrong reason.
        assert!(
            selector.narrows(),
            "every scope token names a workspace member"
        );
        // cairn-orch's own sources are reachable only through cairn-orch, and
        // cairn-vcs only through cairn-core: the union holds both.
        assert!(selector.matches("src-tauri/cairn-orch/src/main.rs"));
        assert!(selector.matches("src-tauri/os/cairn-vcs/src/lib.rs"));
        // No workspace member depends on cairn-cmd, so neither closure holds it.
        assert!(!selector.matches("src-tauri/os/cairn-cmd/src/main.rs"));
    }

    #[test]
    fn a_ui_package_change_reaches_the_root_app_through_the_alias() {
        // The alias mechanism on its own: a root package that declares NO
        // dependency on the UI workspace still compiles against it, because the
        // tsconfig `paths` entry is how the import resolves.
        let alias_only = TreeFixture::new()
            .file(
                "package.json",
                r#"{"name": "app", "workspaces": ["packages/*"]}"#,
            )
            .file(
                "tsconfig.json",
                r#"{
                  // tsconfig permits comments and trailing commas.
                  "compilerOptions": {"paths": {"@ui/*": ["./packages/ui/src/*"],},},
                  "include": ["src"],
                }"#,
            )
            .file("packages/ui/package.json", r#"{"name": "@ui/lib"}"#)
            .source("src/App.tsx", "v1")
            .source("packages/ui/src/Button.tsx", "v1");
        let selector = resolve(
            &check("tsc --noEmit", None, Some(&["ts:app"])),
            &HashMap::new(),
            &alias_only,
        );
        assert!(
            selector.matches("packages/ui/src/Button.tsx"),
            "the tsconfig alias IS the edge"
        );

        // And against the repository's own manifests, where the root package
        // declares the dependency AND aliases it.
        let real = real_workspace();
        let selector = resolve(
            &check("tsc --noEmit", None, Some(&["ts:cairn"])),
            &HashMap::new(),
            &real,
        );
        assert!(selector.matches("src/App.tsx"));
        assert!(selector.matches("bun.lock"));
        assert!(
            !selector.matches("src-tauri/os/cairn-core/src/lib.rs"),
            "a Rust change is not a typecheck input"
        );
    }

    // --- {targets}: affected members ---------------------------------------

    fn affected(fixture: &TreeFixture, files: &[&str]) -> Option<Vec<String>> {
        let files: Vec<String> = files.iter().map(|file| file.to_string()).collect();
        graph_of(fixture)
            .domain(Domain::Rust)
            .and_then(|rust| rust.affected_members(&files))
    }

    /// Every member's `src/lib.rs`, each through `cargo metadata --no-deps` on
    /// this repository and through the tree graph. Where the tree answers it
    /// must agree exactly; it must answer for every member, so the comparison
    /// is never vacuous; and the cases the graph does not model must widen.
    #[test]
    fn affected_members_match_cargo_metadata_on_the_real_workspace() {
        let root = repo_root();
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
        let output = std::process::Command::new(cargo)
            .args(["metadata", "--format-version", "1", "--no-deps"])
            .current_dir(root.join("src-tauri"))
            .output()
            .expect("cargo metadata runs");
        assert!(
            output.status.success(),
            "cargo metadata: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let metadata = String::from_utf8(output.stdout).expect("metadata is UTF-8");
        let cargo_says = |files: &[&str]| {
            let files: Vec<String> = files.iter().map(|file| file.to_string()).collect();
            cairn_common::cache_distance::affected_crates(&metadata, &files, &root)
                .map(|fanout| fanout.transitive)
        };

        let fixture = real_workspace();
        let rust = domain_of(&fixture, Domain::Rust);
        assert_eq!(
            rust.unmodeled, None,
            "this workspace's manifests are fully modeled"
        );
        for (name, node) in &rust.nodes {
            let file = format!("{}src/lib.rs", node.roots[0]);
            let tree = affected(&fixture, &[&file]);
            assert!(tree.is_some(), "the tree graph answers for {name}");
            assert_eq!(tree, cargo_says(&[&file]), "{name}");
        }
        let several = [
            "src-tauri/os/cairn-common/src/lib.rs",
            "src-tauri/cairn-exec/src/lib.rs",
        ];
        assert_eq!(affected(&fixture, &several), cargo_says(&several));

        // Unowned: both sides decline.
        assert_eq!(affected(&fixture, &["docs/checks.md"]), None);
        assert_eq!(cargo_says(&["docs/checks.md"]), None);
        // A global invalidator and a patched crate's sources: cargo attributes
        // both to the app crate by directory, which would under-select.
        for widened in [
            "src-tauri/Cargo.toml",
            "src-tauri/Cargo.lock",
            "src-tauri/vendor/wry/src/lib.rs",
        ] {
            assert_eq!(affected(&fixture, &[widened]), None, "{widened}");
            assert!(cargo_says(&[widened]).is_some(), "{widened}");
        }
    }

    /// `leaf` is reached by `cairn-mid` through a `[target.*]` table, by the
    /// app through `cairn-mid` under a rename, and by `top` through a
    /// workspace-inherited, renamed, dev-only dependency.
    fn targets_workspace(extra_workspace: &str, extra_top: &str) -> TreeFixture {
        TreeFixture::new()
            .file(
                "src-tauri/Cargo.toml",
                &format!(
                    "[workspace]\nmembers = [\".\", \"os/leaf\", \"os/mid\", \"os/top\"]\n\
                     [workspace.dependencies]\n\
                     leaf-renamed = {{ path = \"os/leaf\", package = \"leaf\" }}\n\
                     [package]\nname = \"app\"\n\
                     [dependencies]\nmid = {{ path = \"os/mid\", package = \"cairn-mid\" }}\n\
                     {extra_workspace}"
                ),
            )
            .file(
                "src-tauri/os/leaf/Cargo.toml",
                "[package]\nname = \"leaf\"\n",
            )
            .file(
                "src-tauri/os/mid/Cargo.toml",
                "[package]\nname = \"cairn-mid\"\n\
                 [target.'cfg(unix)'.dependencies]\nleaf = { path = \"../leaf\" }\n",
            )
            .file(
                "src-tauri/os/top/Cargo.toml",
                &format!(
                    "[package]\nname = \"top\"\n\
                     [dev-dependencies]\nleaf-renamed = {{ workspace = true }}\n{extra_top}"
                ),
            )
    }

    #[test]
    fn affected_members_follow_renamed_inherited_and_target_edges() {
        let fixture = targets_workspace("", "");
        let names = |list: &[&str]| -> Option<Vec<String>> {
            Some(list.iter().map(|name| name.to_string()).collect())
        };
        assert_eq!(
            affected(&fixture, &["src-tauri/os/leaf/src/lib.rs"]),
            names(&["app", "cairn-mid", "leaf", "top"])
        );
        assert_eq!(
            affected(&fixture, &["src-tauri/os/mid/src/lib.rs"]),
            names(&["app", "cairn-mid"])
        );
        assert_eq!(
            affected(&fixture, &["src-tauri/os/top/tests/it.rs"]),
            names(&["top"])
        );
        assert_eq!(affected(&fixture, &["README.md"]), None);
        assert_eq!(affected(&fixture, &["src-tauri/Cargo.lock"]), None);
    }

    #[test]
    fn a_local_crate_outside_the_members_widens_changes_under_it() {
        const VENDORED: &str = "[package]\nname = \"serde\"\n[dependencies]\nitoa = \"1\"\n";
        // A `[patch]` target and a non-member path dependency each widen a
        // change to their own files; the members' edges still answer.
        for (fixture, conduit) in [
            (
                targets_workspace(
                    "[patch.crates-io]\nserde = { path = \"vendor/serde\" }\n",
                    "",
                )
                .file("src-tauri/vendor/serde/Cargo.toml", VENDORED),
                "src-tauri/vendor/serde/src/lib.rs",
            ),
            (
                targets_workspace(
                    "",
                    "[dependencies]\nauth = { path = \"../../vendor/authenticator\" }\n",
                )
                .file("src-tauri/vendor/authenticator/Cargo.toml", VENDORED),
                "src-tauri/vendor/authenticator/src/lib.rs",
            ),
        ] {
            assert_eq!(affected(&fixture, &[conduit]), None, "{conduit}");
            assert!(affected(&fixture, &["src-tauri/os/mid/src/lib.rs"]).is_some());
            // An edit to the `[patch]` table is an edit to the root manifest,
            // which can redirect what any member compiles.
            assert_eq!(affected(&fixture, &["src-tauri/Cargo.toml"]), None);
        }
    }

    #[test]
    fn manifests_the_graph_does_not_model_widen_every_change() {
        let leaf = ["src-tauri/os/leaf/src/lib.rs"];
        let cases = [
            // A patch whose manifest is not in the tree is unknowable.
            targets_workspace("[patch.crates-io]\nserde = { path = \"vendor/serde\" }\n", ""),
            // So is a replacement.
            targets_workspace("[replace]\n\"foo:1.0.0\" = { path = \"vendor/foo\" }\n", ""),
            // A patched crate that itself depends on a local crate could carry
            // a member's change around the reverse closure.
            targets_workspace("[patch.crates-io]\nserde = { path = \"vendor/serde\" }\n", "")
                .file(
                    "src-tauri/vendor/serde/Cargo.toml",
                    "[package]\nname = \"serde\"\n[dependencies]\nleaf = { path = \"../../os/leaf\" }\n",
                ),
            // A dependency key the graph does not recognise.
            targets_workspace("", "[dependencies]\nleaf = { path = \"../leaf\", base = \"x\" }\n"),
            // A dependency table spelling `collect_cargo_deps` does not read.
            targets_workspace("", "[dev_dependencies]\nleaf = { path = \"../leaf\" }\n"),
            // An inherited dependency the workspace does not declare.
            targets_workspace("", "[dependencies]\nmissing = { workspace = true }\n"),
            // A path dependency compiling a member's file as its own library:
            // the file is owned by `leaf`, outside the conduit's directory,
            // yet it reaches `top` without a `leaf` edge.
            targets_workspace(
                "",
                "[dependencies]\nshim = { path = \"../../vendor/shim\" }\n",
            )
            .file(
                "src-tauri/vendor/shim/Cargo.toml",
                "[package]\nname = \"shim\"\n[lib]\npath = \"../../os/leaf/src/shared.rs\"\n",
            ),
        ];
        for (index, fixture) in cases.iter().enumerate() {
            assert_eq!(affected(fixture, &leaf), None, "case {index}");
        }
        // A root package `members` does not list is still a member to Cargo,
        // with edges the graph would not hold.
        let unlisted_root = TreeFixture::new()
            .file(
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers = [\"os/leaf\"]\n[package]\nname = \"app\"\n\
                 [dependencies]\nleaf = { path = \"os/leaf\" }\n",
            )
            .file(
                "src-tauri/os/leaf/Cargo.toml",
                "[package]\nname = \"leaf\"\n",
            );
        assert_eq!(affected(&unlisted_root, &leaf), None);
        // A glob member never derives a graph at all.
        let globbed = TreeFixture::new()
            .file(
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers = [\"os/*\"]\n",
            )
            .file(
                "src-tauri/os/leaf/Cargo.toml",
                "[package]\nname = \"leaf\"\n",
            );
        assert!(graph_of(&globbed).domain(Domain::Rust).is_none());
    }

    // --- partial derivation is never allowed to look like a small closure ---

    /// The three-crate workspace with one member's manifest replaced. The scoped
    /// crate stays valid in every case below; what breaks is something it
    /// DEPENDS on, which is the direction that silently narrows.
    fn workspace_with_member(path: &str, manifest: Option<&str>) -> TreeFixture {
        let mut fixture = TreeFixture::new()
            .file("src-tauri/Cargo.toml", WORKSPACE_MANIFEST)
            .file(
                "src-tauri/os/mid/Cargo.toml",
                "[package]\nname = \"cairn-mid\"\n\
                 [dependencies]\n\
                 leaf = { path = \"../leaf\" }\n",
            )
            .source("src-tauri/os/leaf/src/lib.rs", "v1")
            .source("src-tauri/os/mid/src/lib.rs", "v1");
        if let Some(manifest) = manifest {
            fixture = fixture.file(path, manifest);
        }
        fixture
    }

    #[test]
    fn a_dependency_whose_manifest_will_not_parse_fails_the_whole_rust_domain() {
        // Before this was enforced, `leaf` simply vanished from the member set:
        // the cairn-mid -> leaf edge was filtered out as external, leaf's
        // directory fell to the app crate by prefix, and a check scoped to
        // cairn-mid reused a verdict that never examined leaf's sources.
        for broken in [
            Some("[package\nname = broken"),
            // A manifest that parses but names no package is equally unusable.
            Some("[dependencies]\nlibc = \"0.2\"\n"),
            // And a member listed in the workspace but absent from the tree.
            None,
        ] {
            let fixture = workspace_with_member("src-tauri/os/leaf/Cargo.toml", broken);
            let selector = resolve(
                &check("cargo test", None, Some(&["rust:cairn-mid"])),
                &HashMap::new(),
                &fixture,
            );
            assert!(
                !selector.narrows(),
                "a graph missing a member cannot narrow anything"
            );
            assert!(
                selector.matches("src-tauri/os/leaf/src/lib.rs"),
                "the dependency's sources stay inputs"
            );
            assert!(selector.is_declared(), "the declaration still keys");
        }
    }

    #[test]
    fn a_broken_manifest_fails_only_its_own_domain() {
        // Domains are independent: a Rust workspace nobody can read says nothing
        // about whether the TypeScript closure is trustworthy.
        let fixture =
            workspace_with_member("src-tauri/os/leaf/Cargo.toml", Some("[package\nbroken"))
                .file(
                    "package.json",
                    r#"{"name": "app", "workspaces": ["packages/*"]}"#,
                )
                .file("tsconfig.json", r#"{"include": ["src"]}"#)
                .file("packages/ui/package.json", r#"{"name": "@ui/lib"}"#)
                .source("src/App.tsx", "v1")
                .source("packages/ui/src/Button.tsx", "v1");

        let ts = resolve(
            &check("tsc --noEmit", None, Some(&["ts:@ui/lib"])),
            &HashMap::new(),
            &fixture,
        );
        assert!(ts.narrows(), "the TypeScript graph derived fine");
        assert!(!ts.matches("src/App.tsx"));

        let rust = resolve(
            &check("cargo test", None, Some(&["rust:cairn-mid"])),
            &HashMap::new(),
            &fixture,
        );
        assert!(!rust.narrows(), "the Rust graph did not");
    }

    #[test]
    fn an_unparseable_tsconfig_fails_the_ts_domain() {
        // A tsconfig that will not parse means unknown alias edges, and an alias
        // is the only thing tying `@ui/lib` to the root app here. Reading zero
        // edges out of it would key the root app on a closure of one.
        let fixture = TreeFixture::new()
            .file(
                "package.json",
                r#"{"name": "app", "workspaces": ["packages/*"]}"#,
            )
            .file("tsconfig.json", r#"{"include": ["src"]}"#)
            .file("packages/ui/package.json", r#"{"name": "@ui/lib"}"#)
            .file("packages/ui/tsconfig.json", "{ not json at all ")
            .source("src/App.tsx", "v1")
            .source("packages/ui/src/Button.tsx", "v1");
        let selector = resolve(
            &check("tsc --noEmit", None, Some(&["ts:app"])),
            &HashMap::new(),
            &fixture,
        );
        assert!(!selector.narrows());
        assert!(selector.matches("packages/ui/src/Button.tsx"));
    }

    #[test]
    fn a_workspace_package_without_a_name_fails_the_ts_domain() {
        // It still OWNS its directory, so excluding it would hand its files to
        // the root app by prefix and key them under the wrong closure.
        let fixture = TreeFixture::new()
            .file(
                "package.json",
                r#"{"name": "app", "workspaces": ["packages/*"]}"#,
            )
            .file("tsconfig.json", r#"{"include": ["src"]}"#)
            .file("packages/ui/package.json", r#"{"private": true}"#)
            .source("packages/ui/src/Button.tsx", "v1");
        let selector = resolve(
            &check("tsc --noEmit", None, Some(&["ts:app"])),
            &HashMap::new(),
            &fixture,
        );
        assert!(!selector.narrows());
        assert!(selector.matches("packages/ui/src/Button.tsx"));
    }

    #[test]
    fn a_workspace_declaration_that_does_not_read_in_full_fails_the_ts_domain() {
        // `workspaces` decides which package manifests become nodes at all, so
        // keeping the valid subset of a declaration would drop a real workspace
        // and filter every edge into it as external.
        let ui_alias = r#"{"compilerOptions": {"paths": {"@ui/*": ["./packages/ui/src/*"]}},
                          "include": ["src"]}"#;
        for workspaces in [
            // One valid pattern beside one that will not compile.
            r#"["packages/*", "packages/["]"#,
            // One valid pattern beside a non-string entry.
            r#"["packages/*", 42]"#,
            // A declaration shape this does not understand.
            r#""packages/*""#,
            r#"{"packages": "packages/*"}"#,
        ] {
            let fixture = TreeFixture::new()
                .file(
                    "package.json",
                    &format!(r#"{{"name": "app", "workspaces": {workspaces}}}"#),
                )
                .file("tsconfig.json", ui_alias)
                .file("packages/ui/package.json", r#"{"name": "@ui/lib"}"#)
                .source("src/App.tsx", "v1")
                .source("packages/ui/src/Button.tsx", "v1");
            let selector = resolve(
                &check("tsc --noEmit", None, Some(&["ts:app"])),
                &HashMap::new(),
                &fixture,
            );
            assert!(
                !selector.narrows(),
                "{workspaces} must not retain its valid subset"
            );
            assert!(selector.matches("packages/ui/src/Button.tsx"));
        }

        // The legitimate cases stay legitimate: a project with no workspaces at
        // all still derives, as a root node that owns its tsconfig `include`.
        for workspaces in ["", r#", "workspaces": []"#, r#", "workspaces": {}"#] {
            let fixture = TreeFixture::new()
                .file("package.json", &format!(r#"{{"name": "app"{workspaces}}}"#))
                .file("tsconfig.json", r#"{"include": ["src"]}"#)
                .source("src/App.tsx", "v1")
                .source("docs/notes.md", "v1");
            let selector = resolve(
                &check("tsc --noEmit", None, Some(&["ts:app"])),
                &HashMap::new(),
                &fixture,
            );
            assert!(selector.narrows(), "a root-only project is derivable");
            assert!(selector.matches("src/App.tsx"));
            assert!(!selector.matches("docs/notes.md"));
        }
    }

    #[test]
    fn a_manifest_blob_the_object_database_lacks_fails_every_domain() {
        // The read is best-effort by shape: an id it cannot serve comes back
        // absent rather than as an error, so derivation has to notice.
        let fixture = three_crate_workspace();
        let mut entries = fixture.entries();
        entries.push((
            "packages/ui/package.json".to_string(),
            "0000000000000000000000000000000000000000".to_string(),
        ));
        entries.sort();
        let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
        assert!(
            project_graph(&snapshot).is_none(),
            "a manifest that will not materialize is not a manifest we can skip"
        );
    }

    // --- extra inputs ------------------------------------------------------

    #[test]
    fn a_node_s_extra_inputs_compose_to_every_check_that_reaches_it() {
        let fixture = real_workspace();
        let extra_inputs = extra(&[("rust:cairn-db", &["src-tauri/turso_migrations/**"])]);
        let migration = "src-tauri/turso_migrations/0084_x.sql";

        let core = resolve(
            &check("cargo test", None, Some(&["rust:cairn-core"])),
            &extra_inputs,
            &fixture,
        );
        assert!(
            core.matches(migration),
            "cairn-core's tests compile cairn-db's migrations in"
        );
        let cmd = resolve(
            &check("cargo test", None, Some(&["rust:cairn-cmd"])),
            &extra_inputs,
            &fixture,
        );
        assert!(!cmd.matches(migration), "cairn-cmd never reaches cairn-db");
    }

    // --- the definition that enters the cache key --------------------------

    #[test]
    fn the_definition_names_the_resolved_closure_and_extra_inputs() {
        let fixture = real_workspace();
        let core = check("cargo test", None, Some(&["rust:cairn-core"]));
        let plain = resolve(&core, &HashMap::new(), &fixture);

        // Retargeting the scope changes the definition.
        let cmd = resolve(
            &check("cargo test", None, Some(&["rust:cairn-cmd"])),
            &HashMap::new(),
            &fixture,
        );
        assert_ne!(plain.definition(), cmd.definition());

        // So does an extra-input declaration the closure reaches — even though
        // no file changed and the closure membership is identical.
        let with_extra = resolve(
            &core,
            &extra(&[("rust:cairn-db", &["src-tauri/turso_migrations/**"])]),
            &fixture,
        );
        assert_ne!(plain.definition(), with_extra.definition());
    }

    // --- scope and impact together -----------------------------------------

    /// A lane that compiles a crate and runs a script has both kinds of input,
    /// so declaring both is their union: the closure, plus the globs.
    #[test]
    fn declaring_both_scope_and_impact_unions_them() {
        let fixture = real_workspace();
        let both = check(
            "bun run codex:pin:check",
            Some(&["scripts/codex-pin.ts"]),
            Some(&["rust:cairn-models"]),
        );
        let selector = resolve(&both, &HashMap::new(), &fixture);
        assert!(selector.config_error().is_none());
        assert!(selector.narrows());
        assert!(!selector.keys_on_whole_tree());
        for input in [
            "scripts/codex-pin.ts",
            "src-tauri/os/cairn-models/src/session/codex/pin.rs",
            // A dependency the check never names.
            "src-tauri/os/cairn-common/src/lib.rs",
            "src-tauri/Cargo.lock",
        ] {
            assert!(selector.matches(input), "{input} is an input");
        }
        for outside in [
            "scripts/codex-contract.ts",
            "src-tauri/cairn-orch/src/executor_supervisor.rs",
            "src-tauri/os/cairn-core/src/lib.rs",
            "docs/checks.md",
        ] {
            assert!(!selector.matches(outside), "{outside} is not an input");
        }

        // The globs are in the definition, so declaring one re-keys the check.
        let scope_only = resolve(
            &check(
                "bun run codex:pin:check",
                None,
                Some(&["rust:cairn-models"]),
            ),
            &HashMap::new(),
            &fixture,
        );
        assert_ne!(selector.definition(), scope_only.definition());
        assert!(!scope_only.matches("scripts/codex-pin.ts"));
    }

    #[test]
    fn an_uncompilable_glob_beside_a_scope_degrades_to_the_whole_tree() {
        let selector = resolve(
            &check(
                "cargo test",
                Some(&["scripts/["]),
                Some(&["rust:cairn-models"]),
            ),
            &HashMap::new(),
            &real_workspace(),
        );
        assert!(selector.is_declared());
        assert!(!selector.narrows());
        assert!(selector.matches("anything"));
    }

    // --- declaration errors -------------------------------------------------

    #[test]
    fn a_declared_but_unresolvable_selector_is_not_mistaken_for_no_declaration() {
        // The distinction matters: "nothing declared" applies to every change and
        // keys on the whole-tree HASH, while "declared but unresolvable" applies
        // to every change and keys on the whole entry LIST plus its definition,
        // so the declaration still moves the key.
        let selector = InputSelector::from_globs(&["src-tauri/[".to_string()]);
        assert!(!selector.keys_on_whole_tree());
    }

    #[test]
    fn the_fetch_gate_fires_for_scope_as_well_as_impact() {
        let none = check("cargo test", None, None);
        assert!(!any_check_declares_inputs([&none]));
        assert!(any_check_declares_inputs([&check(
            "cargo test",
            Some(&["src/**"]),
            None
        )]));
        assert!(any_check_declares_inputs([&check(
            "cargo test",
            None,
            Some(&["rust:cairn-core"])
        )]));
    }

    // --- the memory class of a related run -----------------------------------

    /// rust-tests as `.cairn/config.yaml` declares it.
    fn split_check() -> CheckCommand {
        CheckCommand {
            narrow_memory_class: Some(crate::config::project_settings::NarrowMemoryClass {
                excludes_crates: vec!["cairn-core".into(), "cairn".into()],
                excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
            }),
            ..check(
                "bun run test:rust {changedFiles}",
                Some(&["src-tauri/**"]),
                None,
            )
        }
    }

    fn memory_class_of(
        check: &CheckCommand,
        extra_inputs: &HashMap<String, Vec<String>>,
        paths: &[&str],
    ) -> cairn_fleet::check_declaration::MemoryClass {
        let fixture = real_workspace();
        let entries = fixture.entries();
        let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
        let checks = HashMap::from([("rust-tests".to_string(), check.clone())]);
        let matched: Vec<String> = paths.iter().map(|path| path.to_string()).collect();
        ResolvedInputs::resolve(&checks, extra_inputs, &snapshot).memory_class(check, &matched)
    }

    #[test]
    fn a_test_build_closure_counts_dev_dependencies_of_its_roots_only() {
        let fixture = TreeFixture::new()
            .file(
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers = [\"a\", \"b\", \"c\", \"d\"]\n",
            )
            .file(
                "src-tauri/a/Cargo.toml",
                "[package]\nname = \"a\"\n[dev-dependencies]\nb = { path = \"../b\" }\n",
            )
            .file(
                "src-tauri/b/Cargo.toml",
                "[package]\nname = \"b\"\n[dependencies]\nd = { path = \"../d\" }\n\
                 [dev-dependencies]\nc = { path = \"../c\" }\n",
            )
            .file("src-tauri/c/Cargo.toml", "[package]\nname = \"c\"\n")
            .file("src-tauri/d/Cargo.toml", "[package]\nname = \"d\"\n");
        let rust = domain_of(&fixture, Domain::Rust);
        assert_eq!(names(&rust.test_build_closure(&seed("a"))), ["a", "b", "d"]);
        // A scope's input closure still follows every edge: b's own tests
        // compile c, so c's files are inputs of a check scoped to a.
        assert!(rust.forward_closure(&seed("a")).contains("c"));

        // An edge renamed in `[workspace.dependencies]` and inherited with
        // `workspace = true`, in each table, is an edge to the package it names.
        for table in ["dependencies", "build-dependencies", "dev-dependencies"] {
            let fixture = TreeFixture::new()
                .file(
                    "src-tauri/Cargo.toml",
                    "[workspace]\nmembers = [\"leaf\", \"core\"]\n\
                     [workspace.dependencies]\n\
                     core_alias = { package = \"core\", path = \"core\" }\n",
                )
                .file(
                    "src-tauri/leaf/Cargo.toml",
                    &format!(
                        "[package]\nname = \"leaf\"\n[{table}]\ncore_alias = {{ workspace = true }}\n"
                    ),
                )
                .file("src-tauri/core/Cargo.toml", "[package]\nname = \"core\"\n");
            let rust = domain_of(&fixture, Domain::Rust);
            assert!(
                rust.test_build_closure(&seed("leaf")).contains("core"),
                "{table}"
            );
        }

        let real = domain_of(&real_workspace(), Domain::Rust);
        for (root, builds_core) in [
            ("cairn-common", false),
            ("cairn-models", false),
            // cairn-exec's dev-dependency cairn-transport builds cairn-core.
            ("cairn-exec", true),
            ("cairn-orch", true),
        ] {
            assert_eq!(
                real.test_build_closure(&seed(root)).contains("cairn-core"),
                builds_core,
                "{root}"
            );
        }
    }

    #[test]
    fn a_related_run_is_narrow_only_when_its_test_build_avoids_the_heavy_crates() {
        use cairn_fleet::check_declaration::MemoryClass;
        let check = split_check();
        let none = HashMap::new();
        for narrow in [
            &["src-tauri/os/cairn-common/src/paths.rs"][..],
            &["src-tauri/os/cairn-uri/src/lib.rs"],
            &["src-tauri/os/cairn-models/tests/pin.rs"],
            // cairn-db's test build compiles cairn-sandbox, but does not run its tests.
            &["src-tauri/os/cairn-db/src/storage/mod.rs"],
            &[
                "src-tauri/os/cairn-common/src/paths.rs",
                "src-tauri/os/cairn-uri/src/lib.rs",
            ],
        ] {
            assert_eq!(
                memory_class_of(&check, &none, narrow),
                MemoryClass::Narrow,
                "{narrow:?}"
            );
        }
        for heavy in [
            &["src-tauri/os/cairn-core/src/lib.rs"][..],
            &["src-tauri/cairn-orch/src/main.rs"],
            &["src-tauri/os/cairn-resources/src/lib.rs"],
            &["src-tauri/cairn-exec/src/lib.rs"],
            &["src-tauri/src/lib.rs"],
            // Their own tests need the app's prerequisites.
            &["src-tauri/os/cairn-vcs/src/lib.rs"],
            &["src-tauri/os/cairn-sandbox/src/lib.rs"],
            // A narrow file beside a heavy one.
            &[
                "src-tauri/os/cairn-common/src/paths.rs",
                "src-tauri/os/cairn-core/src/lib.rs",
            ],
            // Anything but a crate's own source.
            &["src-tauri/os/cairn-common/Cargo.toml"],
            &["src-tauri/os/cairn-common/build.rs"],
            &["src-tauri/os/cairn-common/benches/fanout.rs"],
            &["src-tauri/Cargo.lock"],
            &["src-tauri/tauri.conf.json"],
            &["src-tauri/os/cairn-workspace-hack/src/lib.rs"],
            &["docs/checks.md"],
            &[],
        ] {
            assert_eq!(
                memory_class_of(&check, &none, heavy),
                MemoryClass::Heavy,
                "{heavy:?}"
            );
        }
    }

    #[test]
    fn an_extra_input_or_an_unprovable_declaration_keeps_a_run_heavy() {
        use cairn_fleet::check_declaration::MemoryClass;
        let file = ["src-tauri/os/cairn-common/src/paths.rs"];
        let none = HashMap::new();
        // Another crate reads the file, so the runner selects that crate too.
        let read_elsewhere = extra(&[("rust:cairn-core", &["src-tauri/os/cairn-common/src/**"])]);
        assert_eq!(
            memory_class_of(&split_check(), &read_elsewhere, &file),
            MemoryClass::Heavy
        );
        // No split declared.
        let undeclared = check(
            "bun run test:rust {changedFiles}",
            Some(&["src-tauri/**"]),
            None,
        );
        assert_eq!(
            memory_class_of(&undeclared, &none, &file),
            MemoryClass::Heavy
        );
        // An excluded crate the workspace does not have: the declaration and the
        // graph disagree, so nothing is proven.
        let mut renamed = split_check();
        renamed
            .narrow_memory_class
            .as_mut()
            .unwrap()
            .excludes_crates
            .push("cairn-kernel".into());
        assert_eq!(memory_class_of(&renamed, &none, &file), MemoryClass::Heavy);
        // No tree, no graph.
        let checks = HashMap::from([("rust-tests".to_string(), split_check())]);
        let treeless = ResolvedInputs::resolve(&checks, &none, &TreeSnapshot::empty());
        assert_eq!(
            treeless.memory_class(&split_check(), &[file[0].to_string()]),
            MemoryClass::Heavy
        );
    }
}
