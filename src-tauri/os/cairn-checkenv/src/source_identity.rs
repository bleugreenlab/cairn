// WHY: cairn-build-id's build script compiles this file by #[path], so it may use
// only std.
use std::path::{Component, Path, PathBuf};

pub const CHECK_SEMANTICS_ROOTS: &[&str] = &[
    "os/cairn-checkenv/src/",
    "os/cairn-domain/src/project.rs",
    "os/cairn-config/src/project_settings.rs",
    "os/cairn-config/src/project_settings/",
    "os/cairn-core/src/execution/checks.rs",
    "os/cairn-core/src/execution/checks/",
    "os/cairn-checks/src/board.rs",
    "os/cairn-checks/src/cache.rs",
    "os/cairn-checks/src/cache/",
    "os/cairn-checks/src/check_placement.rs",
    "os/cairn-checks/src/contract.rs",
    "os/cairn-checks/src/verdict.rs",
    "os/cairn-checks/src/check_identity.rs",
    "os/cairn-checks/src/check_parsers.rs",
    "os/cairn-checks/src/check_parsers/",
    "os/cairn-checks/src/check_evidence.rs",
    "os/cairn-checks/src/failure.rs",
    "os/cairn-checks/src/outcome.rs",
    "os/cairn-checks/src/render.rs",
    "os/cairn-checks/src/selection.rs",
    "os/cairn-checks/src/inputs.rs",
    "os/cairn-checks/src/run.rs",
    "os/cairn-checks/src/run/",
    "os/cairn-checks/src/write_wave.rs",
    "os/cairn-checks/src/write_wave/",
    "os/cairn-checks/src/lint_baseline.rs",
    "os/cairn-core/src/execution/lint_baseline.rs",
    "os/cairn-core/src/execution/checks_turn_end.rs",
    "os/cairn-db/src/storage/check_transports.rs",
];

pub fn source_inputs(workspace: &Path) -> Result<Vec<PathBuf>, String> {
    let mut inputs = Vec::new();
    collect_inputs(workspace, workspace, &mut inputs)?;
    inputs.sort();
    Ok(inputs)
}

pub fn source_identity(workspace: &Path, inputs: &[PathBuf]) -> Result<String, String> {
    fnv_identity("source-v1", workspace, inputs)
}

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
