//! The source walk and hash behind the check implementation identity.
//!
//! Standard library only: `cairn-build-id`'s build script compiles this file
//! by `#[path]`, so it can take no dependency. The identity hashes the
//! workspace-relative path and bytes of every Rust source, `Cargo.toml` and
//! `Cargo.lock` under the workspace root, skipping the top-level `target/` and
//! `binaries/` build outputs, so equal source trees give equal identities on
//! every machine and checkout path. Changing what it hashes changes every
//! build's identity and orphans every stored verdict keyed by one.

use std::path::{Path, PathBuf};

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
    Ok(format!("source-v1:{hash:016x}"))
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

fn hash_bytes(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(0x100000001b3);
    }
}
