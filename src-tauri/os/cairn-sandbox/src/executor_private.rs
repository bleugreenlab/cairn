#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::OnceLock;

use crate::operator_credential::{lexically_normalize, resolve};

pub const EXECUTOR_PRIVATE_REFUSAL: &str = concat!(
    "Denied by the executor's private boundary. This machine's inference directory holds the keys of ",
    "the inference servers it runs and the adapters other threads staged for them, so no process the ",
    "executor runs for an agent may list, read, write or rename anything in it, and the kernel refuses ",
    "the access below the tool layer. This is not a fence rule or a containment crossing: no fence ",
    "answer, grant, `allowAll` or permission response opens it. Reach a model through `cairn://models` ",
    "or the served inference API instead."
);

pub const SANDBOX_HOST_REFUSED: &str = "this executor holds private inference, project cache, or bucket data, or activated private storage since startup; a dev instance runs without a Seatbelt profile and could read that storage. Use an executor eligible to host native dev instances";

pub const BUCKET_PROJECTIONS_DIR: &str = "bucket-projections";

static HELD: OnceLock<Vec<PathBuf>> = OnceLock::new();

static PRIVATE_STORAGE_ACTIVATED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

// WHY: a deployment marks this before it looks for live dev instances, and a dev instance's
// resident is recorded Starting before it checks this, so of two racing sides one always sees the
// other.
pub fn activate_private_storage() {
    PRIVATE_STORAGE_ACTIVATED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(target_os = "macos")]
pub fn private_storage_activated() -> bool {
    PRIVATE_STORAGE_ACTIVATED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(target_os = "macos")]
pub(crate) fn sandbox_host_eligible(roots: &[PathBuf]) -> bool {
    !private_storage_activated() && !holds_content(roots)
}

pub fn native_dev_host_eligible() -> Option<bool> {
    #[cfg(target_os = "macos")]
    {
        HELD.get().map(|roots| sandbox_host_eligible(roots))
    }
    #[cfg(not(target_os = "macos"))]
    {
        Some(false)
    }
}

pub fn hold_executor_private_roots(roots: impl IntoIterator<Item = PathBuf>) -> Result<(), String> {
    let spelled = spellings(roots);
    let held = HELD.get_or_init(|| spelled.clone());
    if *held == spelled {
        Ok(())
    } else {
        Err(format!(
            "this process already holds the executor private roots [{}], so it cannot hold [{}]",
            describe(held),
            describe(&spelled)
        ))
    }
}

pub fn held_executor_private_roots() -> &'static [PathBuf] {
    HELD.get().map_or(&[], Vec::as_slice)
}

static CREDENTIAL: OnceLock<PathBuf> = OnceLock::new();

pub fn hold_executor_credential(path: PathBuf) {
    let _ = CREDENTIAL.set(path);
}

#[cfg(unix)]
pub(crate) fn held_executor_credential() -> Option<&'static Path> {
    CREDENTIAL.get().map(PathBuf::as_path)
}

pub(crate) fn spellings(roots: impl IntoIterator<Item = PathBuf>) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = Vec::new();
    for root in roots {
        for spelling in [lexically_normalize(&root), resolve(&root)] {
            if spelling.is_absolute() && spelling.parent().is_some() && !out.contains(&spelling) {
                out.push(spelling);
            }
        }
    }
    out
}

pub(crate) fn roots_input() -> String {
    held_executor_private_roots()
        .iter()
        .map(|root| format!("{}:{}", root.display(), root.exists()))
        .collect::<Vec<_>>()
        .join("\u{1f}")
}

#[cfg(any(test, target_os = "macos"))]
pub(crate) fn holds_content(roots: &[PathBuf]) -> bool {
    roots.iter().any(|root| {
        let is_bucket_root = root
            .file_name()
            .is_some_and(|name| name == BUCKET_PROJECTIONS_DIR);
        std::fs::read_dir(root).map_or_else(
            |error| error.kind() != std::io::ErrorKind::NotFound,
            |mut entries| {
                if is_bucket_root {
                    entries.any(|entry| !entry.is_ok_and(empty_bucket_projection))
                } else {
                    entries.next().is_some()
                }
            },
        )
    })
}

#[cfg(any(test, target_os = "macos"))]
fn empty_bucket_projection(entry: std::fs::DirEntry) -> bool {
    let name = entry.file_name();
    name.to_str()
        .is_some_and(|name| name.len() == 32 && uuid::Uuid::try_parse(name).is_ok())
        && entry.file_type().is_ok_and(|kind| kind.is_dir())
        && std::fs::read_dir(entry.path()).is_ok_and(|mut entries| entries.next().is_none())
}

fn describe(roots: &[PathBuf]) -> String {
    roots
        .iter()
        .map(|root| root.display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_root_is_kept_in_its_lexical_and_resolved_spellings() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        std::fs::create_dir(&real).unwrap();
        #[cfg(unix)]
        {
            let link = temp.path().join("link");
            std::os::unix::fs::symlink(&real, &link).unwrap();
            let spelled = spellings([link.join("inference")]);
            assert!(spelled.contains(&link.join("inference")), "{spelled:?}");
            assert!(
                spelled.contains(&real.canonicalize().unwrap().join("inference")),
                "{spelled:?}"
            );
        }
        assert_eq!(spellings([PathBuf::from("/")]), Vec::<PathBuf>::new());
        assert_eq!(
            spellings([PathBuf::from("relative/x")]),
            Vec::<PathBuf>::new()
        );
    }

    #[test]
    fn only_a_root_with_something_in_it_holds_content() {
        let temp = tempfile::tempdir().unwrap();
        let empty = temp.path().join("empty");
        std::fs::create_dir(&empty).unwrap();
        let absent = temp.path().join("absent");
        assert!(!holds_content(&[empty.clone(), absent]));
        std::fs::write(empty.join("settings.json"), "{}").unwrap();
        assert!(holds_content(&[empty]));
    }

    #[test]
    fn bucket_projection_slots_hold_content_only_when_populated() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(BUCKET_PROJECTIONS_DIR);
        let roots = [root.clone()];
        let projection = root.join(uuid::Uuid::new_v4().simple().to_string());
        std::fs::create_dir_all(&projection).unwrap();
        assert!(!holds_content(&roots));
        let blob = projection.join("blob");
        std::fs::write(&blob, b"bucket bytes").unwrap();
        assert!(holds_content(&roots));
        std::fs::remove_file(blob).unwrap();
        std::fs::create_dir(root.join("unknown")).unwrap();
        assert!(holds_content(&roots));
    }
}
