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

pub const SANDBOX_HOST_REFUSED: &str = "this machine serves inference (or has since this executor started), and a dev instance must run without a Seatbelt profile to confine its own cells, which would also let it read the inference keys; run the dev instance on a machine that serves no inference";

static HELD: OnceLock<Vec<PathBuf>> = OnceLock::new();

static INFERENCE_ACTIVATED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

// WHY: a deployment marks this before it looks for live dev instances, and a dev instance's
// resident is recorded Starting before it checks this, so of two racing sides one always sees the
// other.
pub fn activate_inference() {
    INFERENCE_ACTIVATED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(target_os = "macos")]
pub(crate) fn sandbox_host_eligible(roots: &[PathBuf]) -> bool {
    !INFERENCE_ACTIVATED.load(std::sync::atomic::Ordering::SeqCst) && !holds_content(roots)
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
        std::fs::read_dir(root).map_or_else(
            |error| error.kind() != std::io::ErrorKind::NotFound,
            |mut entries| entries.next().is_some(),
        )
    })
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
}
