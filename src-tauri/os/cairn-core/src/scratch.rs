pub mod residences;

use cairn_common::scratch::scratch_root;
use std::path::{Path, PathBuf};

const SCRATCH_NAME_MAX_BYTES: usize = 220;
#[doc(hidden)]
pub const SCRATCH_MAP_DIR: &str = ".jobs";
#[doc(hidden)]
pub const RESPONSE_SCRATCH_DIR: &str = ".responses";

fn unnamed_job_scratch_dir(job_id: &str) -> PathBuf {
    scratch_root().join(encode_component(job_id))
}

// WHY: a hidden name is refused because removing the `.jobs` registry would
// unregister every other job.
fn is_job_dir_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && Path::new(name).file_name().is_some_and(|file| file == name)
}

#[doc(hidden)]
pub fn encode_component(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' => encoded.push(byte as char),
            b'/' => encoded.push('.'),
            _ => encoded.push_str(&format!("_{byte:02X}")),
        }
    }
    encoded
}

#[doc(hidden)]
pub fn decode_component(encoded: &str) -> Option<String> {
    let raw = encoded.as_bytes();
    let mut decoded = Vec::with_capacity(raw.len());
    let mut at = 0;
    while at < raw.len() {
        match raw[at] {
            b'.' => {
                decoded.push(b'/');
                at += 1;
            }
            b'_' => {
                let hex = encoded.get(at + 1..at + 3)?;
                decoded.push(u8::from_str_radix(hex, 16).ok()?);
                at += 3;
            }
            byte @ (b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-') => {
                decoded.push(byte);
                at += 1;
            }
            _ => return None,
        }
    }
    String::from_utf8(decoded).ok()
}

#[doc(hidden)]
pub fn scratch_map_path(job_id: &str) -> PathBuf {
    scratch_root()
        .join(SCRATCH_MAP_DIR)
        .join(encode_component(job_id))
}

fn mapped_job_scratch_dir(job_id: &str) -> Option<PathBuf> {
    let name = std::fs::read_to_string(scratch_map_path(job_id)).ok()?;
    let name = name.trim();
    if !is_job_dir_name(name) {
        return None;
    }
    Some(scratch_root().join(name))
}

#[doc(hidden)]
pub fn node_scratch_name(job_id: &str, home_uri: &str) -> String {
    let uri_tail = home_uri.strip_prefix("cairn://p/").unwrap_or(home_uri);
    let mut name = encode_component(uri_tail);
    if name.len() > SCRATCH_NAME_MAX_BYTES {
        let suffix: String = encode_component(job_id).chars().take(12).collect();
        name.truncate(SCRATCH_NAME_MAX_BYTES - suffix.len() - 2);
        name.push_str("--");
        name.push_str(&suffix);
    }
    if is_job_dir_name(&name) {
        name
    } else {
        encode_component(job_id)
    }
}

pub fn job_scratch_dir(job_id: &str) -> PathBuf {
    mapped_job_scratch_dir(job_id).unwrap_or_else(|| unnamed_job_scratch_dir(job_id))
}

pub fn ensure_job_scratch_dir(job_id: &str, home_uri: Option<&str>) -> PathBuf {
    // WHY: a job keeps the directory it was first named with; its home URI changes when
    // its thread is renamed or moved, and a new directory would strand what it wrote.
    let registered = mapped_job_scratch_dir(job_id).filter(|dir| dir.is_dir());
    let dir = if let Some(registered) = registered {
        registered
    } else if let Some(home_uri) = home_uri {
        let name = node_scratch_name(job_id, home_uri);
        let named = scratch_root().join(&name);
        let map_path = scratch_map_path(job_id);
        let mapping_registered = map_path
            .parent()
            .and_then(|parent| std::fs::create_dir_all(parent).ok().map(|()| parent))
            .and_then(|_| std::fs::write(&map_path, &name).ok())
            .is_some();

        if mapping_registered {
            let unnamed = unnamed_job_scratch_dir(job_id);
            if unnamed != named && unnamed.exists() && !named.exists() {
                if let Err(e) = std::fs::rename(&unnamed, &named) {
                    log::warn!(
                        "Failed to migrate job scratch dir {} to {}: {e}",
                        unnamed.display(),
                        named.display()
                    );
                }
            }
            named
        } else {
            log::warn!(
                "Failed to register readable scratch dir for job {job_id}; using job-id name"
            );
            unnamed_job_scratch_dir(job_id)
        }
    } else {
        job_scratch_dir(job_id)
    };

    if let Err(e) = std::fs::create_dir_all(&dir) {
        log::warn!("Failed to create job scratch dir {}: {e}", dir.display());
    }
    dir
}

pub fn agy_session_dir(job_id: &str) -> PathBuf {
    cairn_common::paths::agy_sessions_root().join(encode_component(job_id))
}

pub fn remove_job_scratch_dir(job_id: &str) -> bool {
    let mapped = mapped_job_scratch_dir(job_id);
    let unnamed = unnamed_job_scratch_dir(job_id);
    let mut dirs = vec![agy_session_dir(job_id)];
    if let Some(dir) = mapped {
        dirs.push(dir);
    }
    if !dirs.contains(&unnamed) {
        dirs.push(unnamed);
    }

    let mut removed = true;
    for dir in dirs {
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => log::info!("Teardown: removed job scratch dir {}", dir.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                removed = false;
                log::warn!(
                    "Teardown: failed to remove job scratch dir {}: {e}",
                    dir.display()
                )
            }
        }
    }
    if !removed {
        return false;
    }
    match std::fs::remove_file(scratch_map_path(job_id)) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => {
            log::warn!("Failed to remove scratch-dir registration for job {job_id}: {e}");
            false
        }
    }
}

fn sanitize_slug(slug: &str) -> String {
    let sanitized: String = slug
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        "terminal".to_string()
    } else {
        sanitized
    }
}

// WHY: nothing writes here any more; a terminal that began before output moved to
// execution_outputs is still read from it.
pub fn legacy_terminal_log_path(job_id: &str, slug: &str) -> PathBuf {
    job_scratch_dir(job_id)
        .join("terminals")
        .join(format!("{}.log", sanitize_slug(slug)))
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn is_job_dir_name_for_test(name: &str) -> bool {
    is_job_dir_name(name)
}
