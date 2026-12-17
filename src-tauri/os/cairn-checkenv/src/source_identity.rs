//! The source walks and hashes behind the two build-time check identities.
//!
//! Standard library only: `cairn-build-id`'s build script compiles this file
//! by `#[path]`, so it can take no dependency.
//!
//! The implementation identity ([`source_identity`]) hashes the
//! workspace-relative path and bytes of every Rust source, `Cargo.toml` and
//! `Cargo.lock` under the workspace root, skipping the top-level `target/` and
//! `binaries/` build outputs, so equal source trees give equal identities on
//! every machine and checkout path. It names the build: provenance, rollout
//! and build skew compare it.
//!
//! The check-semantics identity ([`check_semantics_identity`]) hashes only the
//! sources that decide what a check verdict means: how a check is configured,
//! planned, keyed, transported to the executor, and parsed into a verdict
//! ([`CHECK_SEMANTICS_ROOTS`]). Verdict reuse keys carry it, so a rebuild that
//! leaves those sources alone (a release version bump, an edit to an unrelated
//! crate) keeps every stored verdict reusable. No manifest or lockfile is in
//! the set: a dependency upgrade beneath the check runner does not move it.
//! Test-only files inside the roots are left out too
//! ([`is_check_semantics_test_file`]). `cairn-build-id`'s
//! `tests/check_semantics_scope.rs` holds the roots to the module graph, so a
//! runtime submodule cannot fall outside them.
//!
//! Changing what either hashes changes every build's value for it and orphans
//! every stored verdict keyed by one.

use std::path::{Component, Path, PathBuf};

/// Workspace-relative (to `src-tauri`) sources that decide what a check verdict
/// means. An entry ending in `/` is a directory and covers every `.rs` file
/// beneath it; any other entry is one file. Every entry must exist: a moved or
/// renamed source fails the build rather than silently leaving the set.
pub const CHECK_SEMANTICS_ROOTS: &[&str] = &[
    // Environment and toolchain identity, the fingerprint, and this list.
    "os/cairn-checkenv/src/",
    // The `CheckCommand` shape, its defaults and closed vocabularies.
    "os/cairn-domain/src/project.rs",
    // Parsing, validation and resolution of `.cairn/config.yaml`'s `checks:`.
    "os/cairn-config/src/project_settings.rs",
    // Planning, keying, compile-default injection, base-relative transport,
    // manual runs, requests, the write wave and failure classification.
    "os/cairn-core/src/execution/checks.rs",
    "os/cairn-core/src/execution/checks/",
    // Content and environment key.
    "os/cairn-core/src/execution/check_identity.rs",
    // Result parsing and completeness accounting.
    "os/cairn-core/src/execution/check_parsers.rs",
    "os/cairn-core/src/execution/check_evidence.rs",
    // Selector and placeholder expansion, whole-suite fallback.
    "os/cairn-core/src/execution/selection.rs",
    // Input selectors: the entries a key hashes.
    "os/cairn-core/src/execution/inputs.rs",
    // Impact-tree execution of exactly the keyed entries.
    "os/cairn-core/src/execution/impact_slice.rs",
    "os/cairn-core/src/execution/impact_slice/",
    // The base finding set lint lanes compare against.
    "os/cairn-core/src/execution/lint_baseline.rs",
    // Review-cadence changed-files and lint-baseline transport.
    "os/cairn-core/src/execution/checks_turn_end.rs",
    // The runner-to-executor payload, including env injection.
    "os/cairn-core/src/execution/wire.rs",
    // Stored base-content and changed-file transport.
    "os/cairn-db/src/storage/check_transports.rs",
];

/// Every identity input beneath `workspace`, sorted.
pub fn source_inputs(workspace: &Path) -> Result<Vec<PathBuf>, String> {
    let mut inputs = Vec::new();
    collect_inputs(workspace, workspace, &mut inputs)?;
    inputs.sort();
    Ok(inputs)
}

/// `source-v1:` and a 64-bit FNV-1a hash over each input's workspace-relative
/// path and bytes, in the order given (the sorted order [`source_inputs`]
/// returns).
pub fn source_identity(workspace: &Path, inputs: &[PathBuf]) -> Result<String, String> {
    fnv_identity("source-v1", workspace, inputs)
}

/// Whether `relative` (a workspace-relative path) is test-only by name: a
/// `tests.rs`, a stem ending `_tests` or `_specimens`, or anything beneath a
/// `tests` or `fixtures` directory. `tests/check_semantics_scope.rs` in
/// `cairn-build-id` holds every such file inside the roots to a `#[cfg(test)]`
/// declaration, so the rule cannot hide runtime code.
pub fn is_check_semantics_test_file(relative: &Path) -> bool {
    let stem = relative
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_default();
    if stem == "tests" || stem.ends_with("_tests") || stem.ends_with("_specimens") {
        return true;
    }
    let parent = relative.parent().unwrap_or(Path::new(""));
    parent.components().any(|component| {
        matches!(component, Component::Normal(name) if name == "tests" || name == "fixtures")
    })
}

/// Whether a change to `relative_path` (workspace-relative, `/`-separated)
/// moves the check-semantics identity: a non-test `.rs` file that is, or lies
/// beneath, one of [`CHECK_SEMANTICS_ROOTS`]. The same predicate the walk
/// applies, so a diff can be classified without a build.
pub fn touches_check_semantics(relative_path: &str) -> bool {
    relative_path.ends_with(".rs")
        && CHECK_SEMANTICS_ROOTS.iter().any(|root| {
            if root.ends_with('/') {
                relative_path.starts_with(root)
            } else {
                relative_path == *root
            }
        })
        && !is_check_semantics_test_file(Path::new(relative_path))
}

/// Every check-semantics input beneath `workspace`, sorted: each
/// [`CHECK_SEMANTICS_ROOTS`] file, and every `.rs` file beneath each directory
/// root, that [`touches_check_semantics`] accepts. Errors when a root does not
/// exist.
pub fn check_semantics_inputs(workspace: &Path) -> Result<Vec<PathBuf>, String> {
    let mut candidates = Vec::new();
    for root in CHECK_SEMANTICS_ROOTS {
        let path = workspace.join(root.trim_end_matches('/'));
        if root.ends_with('/') {
            if !path.is_dir() {
                return Err(missing_root(root, &path));
            }
            collect_rust_sources(&path, &mut candidates)?;
        } else if path.is_file() {
            candidates.push(path);
        } else {
            return Err(missing_root(root, &path));
        }
    }
    let mut inputs = Vec::new();
    for path in candidates {
        let relative = workspace_relative(workspace, &path)?;
        if touches_check_semantics(&relative) {
            inputs.push(path);
        }
    }
    inputs.sort();
    inputs.dedup();
    Ok(inputs)
}

/// `semantics-v1:` and the same 64-bit FNV-1a hash [`source_identity`] makes,
/// over the inputs [`check_semantics_inputs`] returns.
pub fn check_semantics_identity(workspace: &Path, inputs: &[PathBuf]) -> Result<String, String> {
    fnv_identity("semantics-v1", workspace, inputs)
}

fn missing_root(root: &str, path: &Path) -> String {
    format!(
        "check-semantics root {root} does not exist at {}: update \
         CHECK_SEMANTICS_ROOTS in cairn-checkenv/src/source_identity.rs",
        path.display()
    )
}

fn workspace_relative(workspace: &Path, path: &Path) -> Result<String, String> {
    let relative = path
        .strip_prefix(workspace)
        .map_err(|_| format!("{} is not beneath the workspace", path.display()))?;
    Ok(relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/"))
}

fn fnv_identity(prefix: &str, workspace: &Path, inputs: &[PathBuf]) -> Result<String, String> {
    let mut hash = 0xcbf29ce484222325_u64;
    for path in inputs {
        let relative = path
            .strip_prefix(workspace)
            .map_err(|_| format!("{} is not beneath the workspace", path.display()))?;
        hash_bytes(&mut hash, relative.to_string_lossy().as_bytes());
        let bytes = std::fs::read(path).map_err(|error| {
            format!(
                "read check implementation input {}: {error}",
                path.display()
            )
        })?;
        hash_bytes(&mut hash, &bytes);
    }
    Ok(format!("{prefix}:{hash:016x}"))
}

fn collect_inputs(root: &Path, directory: &Path, inputs: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries = std::fs::read_dir(directory).map_err(|error| {
        format!(
            "read check implementation source {}: {error}",
            directory.display()
        )
    })?;
    for entry in entries {
        let path = entry
            .map_err(|error| format!("read source entry in {}: {error}", directory.display()))?
            .path();
        if path.is_dir() {
            let top_level = path
                .strip_prefix(root)
                .ok()
                .and_then(|relative| relative.components().next())
                .and_then(|part| part.as_os_str().to_str());
            if !matches!(top_level, Some("target" | "binaries")) {
                collect_inputs(root, &path, inputs)?;
            }
            continue;
        }
        let include = path
            .file_name()
            .is_some_and(|name| name == "Cargo.toml" || name == "Cargo.lock")
            || path.extension().is_some_and(|extension| extension == "rs");
        if include {
            inputs.push(path);
        }
    }
    Ok(())
}

fn collect_rust_sources(directory: &Path, inputs: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries = std::fs::read_dir(directory).map_err(|error| {
        format!(
            "read check-semantics source {}: {error}",
            directory.display()
        )
    })?;
    for entry in entries {
        let path = entry
            .map_err(|error| format!("read source entry in {}: {error}", directory.display()))?
            .path();
        if path.is_dir() {
            collect_rust_sources(&path, inputs)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            inputs.push(path);
        }
    }
    Ok(())
}

fn hash_bytes(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(0x100000001b3);
    }
}
