use std::path::{Component, Path, PathBuf};

use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};

use crate::operator_credential::{lexically_normalize, OperatorCredentialFloor};
use crate::scratch_refusal::{is_cairn_home_name, is_user_home};
use crate::write_refusal::resolve_through_existing_ancestor;
use crate::{paths_overlap, NetworkScope, ReadScope, SandboxPolicy};

pub const NO_PATH_RECOVERED: &str = "This item's output reads as a permission denial, and the sandbox could not say which path, if any, it refused. So there is nothing bounded to approve: an approval would have to rerun the item with no sandbox at all, and an approval never does that. If the denial is the fence's, keep the work inside the checkout or `$TMPDIR`. If the work genuinely needs to reach outside them, ask the operator to run this exact command once outside the fence: a `fenced_command` request to `cairn://requests`, which the operator decides.";

pub const NO_POLICY_TO_WIDEN: &str = "This item ran with no fence policy, so the refusal did not come from the fence and no approval changes it.";

const CELLS_DIR: &str = "build-slots";

pub fn crossing_access(operation: &str) -> Option<CrossingAccess> {
    if operation.starts_with("file-write") {
        Some(CrossingAccess::Write)
    } else if operation.starts_with("file-read") {
        Some(CrossingAccess::Read)
    } else {
        None
    }
}

// WHY: the path must come from the kernel's violation record, never from command output, because it
// scopes the grant.
pub fn bounded_rerun(
    policy: Option<&SandboxPolicy>,
    path: Option<&Path>,
    operation: Option<&str>,
) -> CrossingRerun {
    let refused = |reason: String| CrossingRerun::Refused { reason };
    let Some(policy) = policy else {
        return refused(NO_POLICY_TO_WIDEN.into());
    };
    let Some(path) = path else {
        return refused(NO_PATH_RECOVERED.into());
    };
    let Some(operation) = operation else {
        return refused(format!(
            "The sandbox refused an access to {} but did not record which operation, so there is no bounded grant to approve and an approval cannot rerun the item.",
            path.display()
        ));
    };
    let Some(access) = crossing_access(operation) else {
        return refused(format!(
            "The sandbox refused a `{operation}` of {}, which is neither a read nor a write, so the fence has no bounded grant for it and an approval cannot rerun the item.",
            path.display()
        ));
    };
    match policy.clone().grant_crossing(path, access) {
        Ok(()) => CrossingRerun::Widened { access },
        Err(reason) => refused(reason),
    }
}

impl SandboxPolicy {
    pub fn grant_crossing(&mut self, path: &Path, access: CrossingAccess) -> Result<(), String> {
        let shown = path.display();
        if !path.is_absolute() {
            return Err(format!(
                "The sandbox reported {shown}, which is not an absolute path, so there is no bounded grant to approve."
            ));
        }
        if path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
        {
            return Err(format!(
                "The sandbox reported {shown}, which climbs with `..`, so it names no single place and there is no bounded grant to approve."
            ));
        }
        if let Some(tool) = self.withheld_login_holding(path) {
            return Err(crate::withheld_login_refusal(tool));
        }
        if let Some(root) =
            OperatorCredentialFloor::for_this_machine().private_root_reached_by(path)
        {
            return Err(private_root_refusal(path, &root));
        }
        if !matches!(
            (&self.reach.reads, &self.reach.network),
            (ReadScope::Broad, NetworkScope::Ambient)
        ) {
            return Err(
                "This item runs under a narrowed policy that is complete as built, so no approval widens it."
                    .into(),
            );
        }
        if let Some(held) = self.held_beneath(path) {
            return Err(format!(
                "Approving access to {shown} would also open {}, which lies beneath it, so it is not one bounded grant. Name a path inside it instead.",
                held.display()
            ));
        }
        if let Some(state) = cairn_state_reached_by(path) {
            return Err(format!(
                "Approving access to {shown} would reach {}, which is Cairn's own state: its settings, databases and credentials, or the cells other work runs in. No approval opens that.",
                state.display()
            ));
        }
        if let Some(tool) = self.withheld_login_reached_by(path) {
            return Err(crate::withheld_login_refusal(tool));
        }
        match access {
            CrossingAccess::Write => {
                if !self.worktree_writable && paths_overlap(path, &self.worktree) {
                    return Err(format!(
                        "{shown} is in the read-only checkout this item runs in, and no approval opens it to writes."
                    ));
                }
                if let Some(denied) = self
                    .deny_read
                    .iter()
                    .find(|denied| paths_overlap(path, denied))
                {
                    return Err(format!(
                        "A writable path is readable too, and {shown} overlaps the sensitive-read denylist entry {}, so a write grant there would also reopen reads the approval did not cover.",
                        denied.display()
                    ));
                }
                // WHY: Landlock skips a missing path, and the parent directory that would cover it
                // is wider than the approval.
                #[cfg(target_os = "linux")]
                if !path.exists() {
                    return Err(format!(
                        "{shown} does not exist yet, and Landlock can grant only a path that exists. Granting its parent directory instead would be wider than the approval, so the approval cannot rerun the item."
                    ));
                }
                push_once(&mut self.writable_extra, path);
            }
            CrossingAccess::Read => push_once(&mut self.readable_extra, path),
        }
        Ok(())
    }

    fn held_beneath(&self, path: &Path) -> Option<PathBuf> {
        let path = canonical(path);
        let mut held = vec![PathBuf::from("/"), self.worktree.clone()];
        held.extend(crate::home_dir());
        held.into_iter()
            .find(|root| canonical(root).starts_with(&path))
    }
}

fn private_root_refusal(path: &Path, root: &Path) -> String {
    format!(
        "Approving access to {} would reach {}. {}",
        path.display(),
        root.display(),
        crate::EXECUTOR_PRIVATE_REFUSAL
    )
}

pub fn cairn_state_reached_by(path: &Path) -> Option<PathBuf> {
    let floor = OperatorCredentialFloor::for_this_machine();
    if let Some(root) = floor.private_root_reached_by(path) {
        return Some(root);
    }
    let resolved = resolve_through_existing_ancestor(path);
    let normal = lexically_normalize(path);
    for candidate in [path, resolved.as_path(), normal.as_path()] {
        if let Some(home) = floor
            .every_home()
            .into_iter()
            .find(|home| paths_overlap(candidate, home))
        {
            return Some(home);
        }
        if is_user_home(candidate) || matches!(candidate.to_str(), Some("/Users" | "/home")) {
            return Some(candidate.to_path_buf());
        }
        if let Some(found) = candidate.ancestors().find(|ancestor| {
            let name = ancestor.file_name().and_then(|name| name.to_str());
            name == Some(CELLS_DIR)
                || (name.is_some_and(is_cairn_home_name)
                    && ancestor.parent().is_some_and(is_user_home))
        }) {
            return Some(found.to_path_buf());
        }
        if candidate.join(CELLS_DIR).is_dir() {
            return Some(candidate.to_path_buf());
        }
    }
    None
}

fn canonical(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

fn push_once(paths: &mut Vec<PathBuf>, path: &Path) {
    if !paths.iter().any(|existing| existing == path) {
        paths.push(path.to_path_buf());
    }
}

#[cfg(test)]
pub(crate) fn outside_cairn_state() -> tempfile::TempDir {
    let temp = std::env::temp_dir();
    let parent = if cairn_state_reached_by(&temp).is_some() {
        PathBuf::from("/tmp")
    } else {
        temp
    };
    tempfile::tempdir_in(parent).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ordinary(worktree: &Path) -> SandboxPolicy {
        SandboxPolicy::for_run(worktree, &[], vec![PathBuf::from("/home/u/.ssh")])
    }

    #[test]
    fn a_write_grant_adds_that_path_and_nothing_else() {
        let outside = outside_cairn_state();
        let target = outside.path().join("a");
        std::fs::write(&target, "").unwrap();
        let before = ordinary(Path::new("/work/wt"));
        let mut after = before.clone();
        after
            .grant_crossing(&target, CrossingAccess::Write)
            .unwrap_or_else(|reason| panic!("{reason}"));
        let mut expected = before.writable_paths();
        expected.push(target.clone());
        assert_eq!(after.writable_paths(), expected);
        assert_eq!(after.readable_extra, before.readable_extra);
        assert_eq!(after.deny_read, before.deny_read);
        assert_eq!(
            after.socket_resolvable_paths(),
            before.socket_resolvable_paths()
        );
        assert_eq!(after.reach, before.reach);

        after
            .grant_crossing(&target, CrossingAccess::Write)
            .unwrap_or_else(|reason| panic!("{reason}"));
        assert_eq!(after.writable_paths(), expected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_write_grant_for_a_missing_path_is_refused_on_linux() {
        let outside = outside_cairn_state();
        ordinary(Path::new("/work/wt"))
            .grant_crossing(&outside.path().join("not-yet"), CrossingAccess::Write)
            .expect_err("Landlock cannot name a missing path");
    }

    #[test]
    fn a_read_grant_never_joins_the_write_set() {
        let before = ordinary(Path::new("/work/wt"));
        let mut after = before.clone();
        let key = Path::new("/home/u/.ssh/known_hosts");
        after
            .grant_crossing(key, CrossingAccess::Read)
            .unwrap_or_else(|reason| panic!("{reason}"));
        assert_eq!(after.writable_paths(), before.writable_paths());
        assert_eq!(after.readable_extra, vec![key.to_path_buf()]);
        assert!(after.readable_paths().contains(&key.to_path_buf()));
    }

    #[test]
    fn a_grant_that_would_hold_a_root_is_refused() {
        let worktree = Path::new("/work/wt");
        for broad in [Path::new("/work"), worktree] {
            for access in [CrossingAccess::Write, CrossingAccess::Read] {
                ordinary(worktree)
                    .grant_crossing(broad, access)
                    .expect_err("a grant containing a held root is not bounded");
            }
        }
        if let Some(home) = crate::home_dir() {
            ordinary(worktree)
                .grant_crossing(&home, CrossingAccess::Write)
                .expect_err("the home directory is not one bounded grant");
        }
    }

    #[test]
    fn a_denial_on_a_cairn_home_itself_has_no_bounded_rerun() {
        let policy = ordinary(Path::new("/work/wt"));
        let home = crate::home_dir().expect("a test runs with a home");
        let mounted = tempfile::tempdir().unwrap();
        std::fs::create_dir(mounted.path().join(CELLS_DIR)).unwrap();
        for reached in [
            home.join(".cairn"),
            home.join(".cairn/settings.yaml"),
            cairn_common::paths::cairn_home(),
            PathBuf::from("/home/dev/.cairn-exec"),
            PathBuf::from("/Users/other"),
            PathBuf::from("/home"),
            PathBuf::from("/Volumes/builds/build-slots/cairn/slot-9"),
            mounted.path().to_path_buf(),
        ] {
            for operation in ["file-write-times", "file-read-data"] {
                match bounded_rerun(Some(&policy), Some(&reached), Some(operation)) {
                    CrossingRerun::Refused { reason } => assert!(
                        reason.contains("lies beneath it") || reason.contains("own state"),
                        "{}: {reason}",
                        reached.display()
                    ),
                    other => panic!("{} {operation}: {other:?}", reached.display()),
                }
            }
        }
    }

    #[test]
    fn a_spelling_that_climbs_is_never_a_bounded_grant() {
        let home = crate::home_dir().expect("a test runs with a home");
        let state = home.join("nonexistent-xyz/../.cairn/settings.yaml");
        assert!(cairn_state_reached_by(&state).is_some());
        for climbing in [
            state,
            home.join("zz/../.config/gh/hosts.yml"),
            PathBuf::from("/home/u/x/../.cairn/s"),
            PathBuf::from("/work/wt/.."),
            PathBuf::from("/opt/spec/a/../b"),
        ] {
            for access in [CrossingAccess::Read, CrossingAccess::Write] {
                let reason = ordinary(Path::new("/work/wt"))
                    .grant_crossing(&climbing, access)
                    .expect_err("a path that climbs names no single place");
                assert!(
                    reason.contains("climbs") || reason.contains("own state"),
                    "{}: {reason}",
                    climbing.display()
                );
            }
        }
    }

    #[test]
    fn an_in_repo_cairn_folder_is_not_cairn_state() {
        for elsewhere in ["/home/dev/projects/app/.cairn/notes", "/opt/.cairn-tools/x"] {
            assert_eq!(
                cairn_state_reached_by(Path::new(elsewhere)),
                None,
                "{elsewhere}"
            );
        }
    }

    #[test]
    fn a_write_grant_never_reopens_a_readonly_checkout_or_a_denied_read() {
        let checkout = Path::new("/project/live");
        let mut readonly = SandboxPolicy::for_readonly_checkout(checkout, &[], vec![]);
        readonly
            .grant_crossing(&checkout.join("src/a.rs"), CrossingAccess::Write)
            .expect_err("the read-only checkout outranks an approval");

        ordinary(Path::new("/work/wt"))
            .grant_crossing(Path::new("/home/u/.ssh/config"), CrossingAccess::Write)
            .expect_err("a writable path is readable, so it would reopen the denylist");
    }

    #[test]
    fn a_withheld_login_is_never_a_bounded_grant() {
        let home = cairn_common::paths::os_home_dir().expect("a test runs with a home");
        for path in [
            home.join(".config/gh/hosts.yml"),
            home.join(".config/gh"),
            home.join(".git-credentials"),
        ] {
            for access in [CrossingAccess::Read, CrossingAccess::Write] {
                let reason = ordinary(Path::new("/work/wt"))
                    .grant_crossing(&path, access)
                    .expect_err("a withheld login is never granted");
                assert!(
                    reason.contains(crate::withheld_login::WITHHELD_LOGIN_MARK),
                    "{}: {reason}",
                    path.display()
                );
            }
        }
        let containing = ordinary(Path::new("/work/wt"))
            .grant_crossing(&home, CrossingAccess::Read)
            .expect_err("the home is not one bounded grant");
        assert!(
            !containing.contains(crate::withheld_login::WITHHELD_LOGIN_MARK),
            "{containing}"
        );

        let mut lifted = ordinary(Path::new("/work/wt"));
        lifted.lift_login(&cairn_common::signed_in_tool::GITHUB_CLI);
        let hosts = home.join(".config/gh/hosts.yml");
        match lifted.grant_crossing(&hosts, CrossingAccess::Read) {
            Ok(()) => assert!(cairn_state_reached_by(&hosts).is_none()),
            Err(reason) => {
                assert!(
                    !reason.contains(crate::withheld_login::WITHHELD_LOGIN_MARK),
                    "{reason}"
                );
                assert!(cairn_state_reached_by(&hosts).is_some(), "{reason}");
            }
        }
    }

    #[test]
    fn no_grant_reaches_into_or_holds_an_executor_private_root() {
        let outside = outside_cairn_state();
        let root = outside.path().join("Builds/x/inference");
        std::fs::create_dir_all(root.join("run/test.omlx")).unwrap();
        let floor = OperatorCredentialFloor::new(None, []).with_private_root(&root);
        for reached in [
            root.join("run/test.omlx/settings.json"),
            root.join("adapters/bucket-x/adapter_model.safetensors"),
            root.clone(),
            outside.path().join("Builds/x"),
        ] {
            let found = floor
                .private_root_reached_by(&reached)
                .unwrap_or_else(|| panic!("{} reaches the root", reached.display()));
            let reason = private_root_refusal(&reached, &found);
            assert!(reason.contains(crate::EXECUTOR_PRIVATE_REFUSAL), "{reason}");
        }
        assert_eq!(
            floor.private_root_reached_by(&outside.path().join("Builds/x/build-slots")),
            None
        );
        assert!(floor.names_private_root(&root.join("run/test.omlx/settings.json")));
        assert!(!floor.names_private_root(&outside.path().join("Builds/x")));
    }

    #[test]
    fn a_narrowed_policy_takes_no_grant() {
        let mut page_call = SandboxPolicy::for_page_call(Path::new("/b/pc/1"), &[], 4321);
        page_call
            .grant_crossing(Path::new("/outside/a"), CrossingAccess::Write)
            .expect_err("a page-call policy is complete as built");
    }

    #[test]
    fn a_denial_without_a_bounded_addition_is_refused_with_its_reason() {
        let policy = ordinary(Path::new("/work/wt"));
        let refused = |rerun: CrossingRerun| match rerun {
            CrossingRerun::Refused { reason } => reason,
            other => panic!("expected a refusal, got {other:?}"),
        };
        assert_eq!(
            refused(bounded_rerun(Some(&policy), None, None)),
            NO_PATH_RECOVERED
        );
        assert_eq!(
            refused(bounded_rerun(
                None,
                Some(Path::new("/outside/a")),
                Some("file-write-create")
            )),
            NO_POLICY_TO_WIDEN
        );
        refused(bounded_rerun(
            Some(&policy),
            Some(Path::new("/outside/a")),
            Some("network-outbound"),
        ));
        refused(bounded_rerun(
            Some(&policy),
            Some(Path::new("/outside/a")),
            None,
        ));
    }

    #[test]
    fn a_boundable_denial_names_the_access_the_rerun_gets() {
        let policy = ordinary(Path::new("/work/wt"));
        let outside = outside_cairn_state();
        let target = outside.path().join("a");
        std::fs::write(&target, "").unwrap();
        assert_eq!(
            bounded_rerun(Some(&policy), Some(&target), Some("file-write-data")),
            CrossingRerun::Widened {
                access: CrossingAccess::Write
            }
        );
        assert_eq!(
            bounded_rerun(
                Some(&policy),
                Some(Path::new("/home/u/.ssh/known_hosts")),
                Some("file-read-data")
            ),
            CrossingRerun::Widened {
                access: CrossingAccess::Read
            }
        );
    }
}
