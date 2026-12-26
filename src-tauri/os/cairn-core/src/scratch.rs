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

fn decode_component(encoded: &str) -> Option<String> {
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

fn scratch_map_path(job_id: &str) -> PathBuf {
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

fn node_scratch_name(job_id: &str, home_uri: &str) -> String {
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

pub fn remove_job_scratch_dir(job_id: &str) -> bool {
    let mapped = mapped_job_scratch_dir(job_id);
    let unnamed = unnamed_job_scratch_dir(job_id);
    let mut dirs = Vec::with_capacity(2);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_dir_is_stable_and_under_the_cairn_scratch_root() {
        let a = job_scratch_dir("job-abc");
        let b = job_scratch_dir("job-abc");
        assert_eq!(a, b);
        assert_eq!(a.parent(), Some(scratch_root().as_path()));
        assert!(a.ends_with("job-abc"));
        assert_ne!(job_scratch_dir("job-abc"), job_scratch_dir("job-xyz"));
    }

    #[test]
    fn node_uri_produces_a_readable_registered_name() {
        let job_id = format!("test-{}", uuid::Uuid::new_v4());
        let dir =
            ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/2695/1/builder/task/review"));
        assert_eq!(
            dir.file_name().and_then(|name| name.to_str()),
            Some("cairn.2695.1.builder.task.review")
        );
        assert_eq!(job_scratch_dir(&job_id), dir);
        remove_job_scratch_dir(&job_id);
        assert!(!dir.exists());
        assert!(!scratch_map_path(&job_id).exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_deletion_keeps_the_residence_registered() {
        use std::os::unix::fs::PermissionsExt;
        let job_id = format!("test-{}", uuid::Uuid::new_v4());
        let dir = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/9183/1/builder"));
        let held = dir.join("held");
        std::fs::create_dir_all(held.join("inner")).unwrap();
        std::fs::set_permissions(&held, std::fs::Permissions::from_mode(0o555)).unwrap();
        let removed = remove_job_scratch_dir(&job_id);
        std::fs::set_permissions(&held, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(!removed, "the deletion failed and says so");
        assert_eq!(job_scratch_dir(&job_id), dir, "its registration is kept");
        assert!(
            remove_job_scratch_dir(&job_id),
            "the next attempt removes it"
        );
        assert!(!dir.exists());
        assert!(!scratch_map_path(&job_id).exists());
    }

    #[test]
    fn naming_a_started_job_carries_its_contents_across() {
        let job_id = format!("test-{}", uuid::Uuid::new_v4());
        let unnamed = ensure_job_scratch_dir(&job_id, None);
        std::fs::write(unnamed.join("report.pdf"), b"fixture").unwrap();

        let named = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/2695/1/builder"));

        assert_ne!(named, unnamed);
        assert!(!unnamed.exists());
        assert_eq!(std::fs::read(named.join("report.pdf")).unwrap(), b"fixture");
        remove_job_scratch_dir(&job_id);
    }

    #[test]
    fn a_named_job_keeps_its_directory_when_its_address_moves() {
        let job_id = format!("test-{}", uuid::Uuid::new_v4());
        let first = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/bug-monitor"));
        std::fs::write(first.join("notes.md"), b"kept").unwrap();

        let after = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/general/bug-monitor"));

        assert_eq!(after, first);
        assert_eq!(std::fs::read(after.join("notes.md")).unwrap(), b"kept");
        remove_job_scratch_dir(&job_id);
    }

    #[test]
    fn an_encoded_component_decodes_to_what_was_encoded() {
        for value in [
            "team-a~5e4c1f8a-0b8e-4b3c-9d0f-2a1b3c4d5e6f",
            "cairn/2695/1/a b/%2F._2F",
            "",
        ] {
            assert_eq!(
                decode_component(&encode_component(value)).as_deref(),
                Some(value)
            );
        }
        for foreign in ["tm81_merge", "has space", "trailing_4"] {
            assert_eq!(decode_component(foreign), None, "{foreign}");
        }
    }

    #[test]
    fn uri_structure_remains_visible_and_stable_without_a_hash() {
        let top_level = "cairn://p/cairn/2695/1/builder-task-review";
        let task = "cairn://p/cairn/2695/1/builder/task/review";

        let top_level_name = node_scratch_name("job-top", top_level);
        let task_name = node_scratch_name("job-task", task);
        assert_ne!(top_level_name, task_name);
        assert_eq!(node_scratch_name("another-job", top_level), top_level_name);
        assert_eq!(node_scratch_name("another-job", task), task_name);
    }

    #[test]
    fn unsafe_uri_bytes_are_encoded_into_one_path_component() {
        let name = node_scratch_name("job-abc", "cairn://p/cairn/1/1/a b/%2F._2F");
        assert_eq!(std::path::Path::new(&name).components().count(), 1);
        assert_ne!(encode_component("a/b"), encode_component("a.b"));
        assert_ne!(encode_component("_2F"), encode_component("/"));
    }

    #[test]
    fn a_registered_name_can_only_address_one_directory_under_the_root() {
        for rejected in ["", ".", "..", "../elsewhere", "a/b", ".jobs"] {
            assert!(!is_job_dir_name(rejected), "must reject {rejected:?}");
        }
        assert!(is_job_dir_name("cairn.2695.1.builder"));
        assert_eq!(node_scratch_name("job-abc", "cairn://p/"), "job-abc");
    }

    #[test]
    fn ensure_creates_and_remove_is_idempotent() {
        let job_id = format!("test-{}", uuid::Uuid::new_v4());
        let dir = ensure_job_scratch_dir(&job_id, None);
        assert!(dir.exists(), "ensure should create the dir");
        std::fs::write(dir.join("scratch.log"), b"x").unwrap();
        remove_job_scratch_dir(&job_id);
        assert!(!dir.exists(), "remove should delete the dir tree");
        remove_job_scratch_dir(&job_id);
    }

    #[test]
    fn legacy_terminal_log_path_is_under_scratch_and_sanitizes_slug() {
        let evil = legacy_terminal_log_path("job-abc", "../../etc/passwd");
        assert_eq!(
            evil,
            job_scratch_dir("job-abc")
                .join("terminals")
                .join("______etc_passwd.log")
        );
    }
}
