use std::path::{Path, PathBuf};

const SCRATCH_ROOT_DIR: &str = "scratch";

// WHY: under the Cairn home, not std::env::temp_dir(), which on macOS is an
// unreadable `/var/folders/<hash>/T` path in every advertised scratch path.
pub fn scratch_root() -> PathBuf {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(root) = testing::PINNED_ROOT.get() {
        return root.clone();
    }
    crate::paths::cairn_home().join(SCRATCH_ROOT_DIR)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use std::path::PathBuf;
    use std::sync::OnceLock;

    pub(super) static PINNED_ROOT: OnceLock<PathBuf> = OnceLock::new();

    pub fn pinned_home() -> Option<PathBuf> {
        PINNED_ROOT.get()?.parent().map(PathBuf::from)
    }

    pub fn pin_private_root() -> PathBuf {
        PINNED_ROOT
            .get_or_init(|| {
                let root = std::env::temp_dir()
                    .join(format!("cairn-test-home-{}", uuid::Uuid::new_v4()))
                    .join(super::SCRATCH_ROOT_DIR);
                std::fs::create_dir_all(&root).unwrap_or_else(|error| {
                    panic!(
                        "could not create test scratch root {}: {error}",
                        root.display()
                    )
                });
                root
            })
            .clone()
    }
}

const NODE_MODULES: &str = "node_modules";

pub fn link_scratch_dependency_resolution(scratch: &Path, checkout: &Path) {
    let target = checkout.join(NODE_MODULES);
    let link = scratch.join(NODE_MODULES);
    if link == target {
        return;
    }
    match std::fs::symlink_metadata(&link) {
        // WHY: read_link succeeds for a symlink and a Windows junction and fails
        // for a real directory, whatever the platform calls its link kind.
        Ok(_) => match std::fs::read_link(&link) {
            Ok(current) if points_at(&current, &target) => return,
            Ok(_) => {
                if let Err(error) = remove_link(&link) {
                    tracing::warn!(
                        "could not replace stale dependency link {}: {error}",
                        link.display()
                    );
                    return;
                }
            }
            Err(_) => return,
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!("could not inspect {}: {error}", link.display());
            return;
        }
    }
    if let Err(error) = create_link(&target, &link) {
        tracing::warn!(
            "could not link {} to {}: {error}",
            link.display(),
            target.display()
        );
    }
}

// WHY: Windows reports a junction's target in its own normalized form, so the
// resolved paths are compared too.
fn points_at(recorded: &Path, target: &Path) -> bool {
    if recorded == target {
        return true;
    }
    match (recorded.canonicalize(), target.canonicalize()) {
        (Ok(recorded), Ok(target)) => recorded == target,
        _ => false,
    }
}

#[cfg(unix)]
fn create_link(target: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

// WHY: a junction, because a symlink needs SeCreateSymbolicLinkPrivilege; cmd
// re-parses its own command line, so both paths are quoted in one raw arg.
#[cfg(windows)]
fn create_link(target: &Path, link: &Path) -> std::io::Result<()> {
    use std::os::windows::process::CommandExt as _;
    let status = crate::spawn::command("cmd")
        .raw_arg(format!(
            "/c mklink /J \"{}\" \"{}\"",
            link.display(),
            target.display()
        ))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()?;
    if status.success() {
        Ok(())
    } else {
        Err(std::io::Error::other(format!(
            "`mklink /J` failed with {status}"
        )))
    }
}

#[cfg(unix)]
fn remove_link(link: &Path) -> std::io::Result<()> {
    std::fs::remove_file(link)
}

#[cfg(windows)]
fn remove_link(link: &Path) -> std::io::Result<()> {
    std::fs::remove_dir(link)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_pinned_scratch_root_is_private_to_the_process() {
        let pinned = super::testing::pin_private_root();
        assert_eq!(super::scratch_root(), pinned);
        assert!(pinned.is_dir(), "{}", pinned.display());
        assert!(
            pinned.starts_with(std::env::temp_dir()),
            "{}",
            pinned.display()
        );
        assert_ne!(
            pinned,
            crate::paths::cairn_home().join(super::SCRATCH_ROOT_DIR)
        );
        assert_eq!(super::testing::pin_private_root(), pinned);
    }

    use super::*;
    use std::path::PathBuf;

    fn pair() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let checkout = temp.path().join("checkout");
        let scratch = temp.path().join("scratch");
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::create_dir_all(&scratch).unwrap();
        (temp, checkout, scratch)
    }

    fn install_package(checkout: &Path, name: &str) {
        let dir = checkout.join(NODE_MODULES).join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("index.js"), b"installed").unwrap();
    }

    #[test]
    fn linking_ahead_of_an_install_lets_the_later_install_take_effect() {
        let (_temp, checkout, scratch) = pair();
        assert!(!checkout.join(NODE_MODULES).exists());

        link_scratch_dependency_resolution(&scratch, &checkout);
        let link = scratch.join(NODE_MODULES);
        assert!(
            std::fs::symlink_metadata(&link).is_ok(),
            "the link must be created before the install it points at"
        );
        assert!(
            !link.exists(),
            "and must not resolve yet, which is what makes it inert for the walk"
        );

        install_package(&checkout, "probe-pkg");
        assert_eq!(
            std::fs::read(link.join("probe-pkg/index.js")).unwrap(),
            b"installed",
            "an install after provisioning must become reachable with no re-provision"
        );
    }

    #[test]
    fn a_link_left_by_another_checkout_is_repointed() {
        let (temp, checkout, scratch) = pair();
        let stale = temp.path().join("other-checkout");
        install_package(&stale, "stale-pkg");
        install_package(&checkout, "current-pkg");
        link_scratch_dependency_resolution(&scratch, &stale);

        link_scratch_dependency_resolution(&scratch, &checkout);

        assert!(
            scratch.join("node_modules/current-pkg/index.js").exists(),
            "a reused scratch dir must resolve against the checkout it now serves"
        );
        assert!(
            !scratch.join("node_modules/stale-pkg").exists(),
            "and must not still resolve against the previous checkout"
        );
    }

    #[test]
    fn a_real_directory_placed_by_whoever_owns_the_scratch_dir_is_left_alone() {
        let (_temp, checkout, scratch) = pair();
        install_package(&checkout, "from-checkout");
        let theirs = scratch.join(NODE_MODULES).join("theirs");
        std::fs::create_dir_all(&theirs).unwrap();

        link_scratch_dependency_resolution(&scratch, &checkout);

        assert!(
            theirs.exists(),
            "a real node_modules must never be clobbered"
        );
        assert!(!scratch.join("node_modules/from-checkout").exists());
    }

    #[test]
    fn a_residence_that_is_its_own_checkout_gets_no_self_referential_link() {
        let (_temp, _checkout, scratch) = pair();

        link_scratch_dependency_resolution(&scratch, &scratch);

        assert!(
            std::fs::symlink_metadata(scratch.join(NODE_MODULES)).is_err(),
            "a scratch dir must not be linked to itself"
        );
    }

    #[test]
    fn reclaiming_a_scratch_dir_does_not_delete_the_checkouts_packages() {
        let (_temp, checkout, scratch) = pair();
        install_package(&checkout, "probe-pkg");
        link_scratch_dependency_resolution(&scratch, &checkout);

        std::fs::remove_dir_all(&scratch).unwrap();

        assert!(!scratch.exists());
        assert_eq!(
            std::fs::read(checkout.join("node_modules/probe-pkg/index.js")).unwrap(),
            b"installed",
            "reclaiming scratch must not reach through the link into the checkout"
        );
    }
}
