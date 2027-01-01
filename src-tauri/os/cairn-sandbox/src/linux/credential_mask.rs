use std::ffi::CString;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use cairn_common::command_launcher::HiddenPath;
use cairn_common::executor_protocol::ExecutorCredentialPaths;

use crate::sensitive_reads::{judged_to_hold_a_secret, HiddenWhen, SENSITIVE_HOME_READS};
use crate::write_refusal::resolve_through_existing_ancestor;
use crate::{OperatorCredentialFloor, SandboxPolicy};

pub(super) fn hidden_paths(
    policy: &SandboxPolicy,
    floor: &OperatorCredentialFloor,
    executor_home: Option<&Path>,
    home: Option<&Path>,
    command_home: Option<&Path>,
) -> Vec<HiddenPath> {
    let grants: Vec<PathBuf> = std::iter::once(&policy.worktree)
        .chain(&policy.writable_extra)
        .chain(&policy.readable_extra)
        .map(|path| resolve_through_existing_ancestor(path))
        .collect();
    let mut denied = policy.deny_read.clone();
    let mut judged = Vec::new();
    if let (Some(home), Some(command_home)) = (home, command_home) {
        for (relative, when) in SENSITIVE_HOME_READS {
            let own = home.join(relative);
            let path = command_home.join(relative);
            match when {
                HiddenWhen::Always if policy.deny_read.contains(&own) => denied.push(path),
                // WHY: only the command account can judge its own file. Judged here, one the
                // executor may not read would count as secret and npm would lose its registry.
                HiddenWhen::HoldsSecret(_)
                    if !policy.deny_read.is_empty()
                        && !policy
                            .readable_extra
                            .iter()
                            .any(|read| own.starts_with(read)) =>
                {
                    judged.push(path)
                }
                _ => {}
            }
        }
    }
    let mut hidden: Vec<HiddenPath> = denied
        .iter()
        .map(|path| resolve_through_existing_ancestor(path))
        .filter(|path| !grants.iter().any(|grant| path.starts_with(grant)))
        .map(|path| HiddenPath {
            reopened: grants
                .iter()
                .filter(|grant| grant.starts_with(&path))
                .cloned()
                .collect(),
            path,
            judged: false,
        })
        .chain(judged.into_iter().map(|path| HiddenPath {
            path,
            reopened: Vec::new(),
            judged: true,
        }))
        .collect();

    let mut never_reopened = floor.credential_locations();
    if let Some(executor_home) = executor_home {
        let paths = ExecutorCredentialPaths::in_home(executor_home);
        never_reopened.push(paths.legacy);
        never_reopened.push(paths.private_dir);
    }
    if let Some(command_home) = command_home {
        never_reopened.extend(
            OperatorCredentialFloor::discovered(Some(command_home.to_path_buf()), [])
                .credential_locations(),
        );
    }
    for home in home.into_iter().chain(command_home) {
        never_reopened.extend(
            policy
                .withheld_login_paths(home)
                .into_iter()
                .map(|(_, path)| path),
        );
    }
    hidden.extend(never_reopened.iter().map(|path| HiddenPath {
        path: resolve_through_existing_ancestor(path),
        reopened: Vec::new(),
        judged: false,
    }));
    hidden.retain(|entry| {
        !std::fs::symlink_metadata(&entry.path).is_err_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            )
        })
    });
    hidden
}

#[derive(Debug, Clone)]
pub(super) struct Reopened {
    pub(super) relative: CString,
    pub(super) ancestors: Vec<CString>,
    pub(super) directory: bool,
}

#[derive(Debug, Clone)]
pub(super) struct PreparedMask {
    #[cfg(test)]
    path: PathBuf,
    pub(super) c_path: CString,
    pub(super) directory: bool,
    pub(super) reopened: Vec<Reopened>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct CredentialMasks {
    pub(super) entries: Vec<PreparedMask>,
}

impl CredentialMasks {
    pub(super) fn prepare(hidden: &[HiddenPath]) -> io::Result<Self> {
        let mut resolved: Vec<(PathBuf, bool, Vec<PathBuf>)> = Vec::new();
        for entry in hidden {
            if entry.judged && !judged_to_hold_a_secret(&entry.path) {
                continue;
            }
            let Some((path, directory)) = reachable(&entry.path)? else {
                continue;
            };
            let mut reopened = Vec::new();
            for grant in &entry.reopened {
                if let Some((grant, _)) = reachable(grant)? {
                    if grant != path && grant.starts_with(&path) {
                        reopened.push(grant);
                    }
                }
            }
            match resolved.iter_mut().find(|(known, _, _)| *known == path) {
                Some((_, _, known)) => known.retain(|grant| reopened.contains(grant)),
                None => resolved.push((path, directory, reopened)),
            }
        }
        // WHY: a mask inside a reopened path attaches after the mask around it, or the outer one
        // would cover it.
        resolved.sort_by_key(|(path, _, _)| path.components().count());

        let mut entries: Vec<PreparedMask> = Vec::new();
        let mut kept: Vec<(PathBuf, Vec<PathBuf>)> = Vec::new();
        for (path, directory, mut reopened) in resolved {
            let covered = kept.iter().any(|(outer, open)| {
                path.starts_with(outer) && !open.iter().any(|grant| path.starts_with(grant))
            });
            if covered {
                continue;
            }
            reopened.sort();
            reopened.dedup_by(|inner, outer| inner.starts_with(&*outer));
            entries.push(PreparedMask {
                c_path: c_string(&path)?,
                directory,
                reopened: reopened
                    .iter()
                    .map(|grant| Reopened::new(&path, grant))
                    .collect::<io::Result<_>>()?,
                #[cfg(test)]
                path: path.clone(),
            });
            kept.push((path, reopened));
        }
        Ok(Self { entries })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn covers_a_reopened_directory_and_a_file(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.directory && !entry.reopened.is_empty())
            && self.entries.iter().any(|entry| !entry.directory)
    }

    #[cfg(test)]
    pub(super) fn paths(&self) -> impl Iterator<Item = &Path> {
        self.entries.iter().map(|entry| entry.path.as_path())
    }
}

impl Reopened {
    fn new(root: &Path, grant: &Path) -> io::Result<Self> {
        let relative = grant.strip_prefix(root).map_err(io::Error::other)?;
        let mut ancestors: Vec<&Path> = relative
            .ancestors()
            .skip(1)
            .filter(|path| !path.as_os_str().is_empty())
            .collect();
        ancestors.reverse();
        Ok(Self {
            relative: c_string(relative)?,
            ancestors: ancestors
                .into_iter()
                .map(c_string)
                .collect::<io::Result<_>>()?,
            directory: std::fs::metadata(grant)?.is_dir(),
        })
    }
}

fn reachable(path: &Path) -> io::Result<Option<(PathBuf, bool)>> {
    let found = std::fs::canonicalize(path)
        .and_then(|path| std::fs::metadata(&path).map(|metadata| (path, metadata.is_dir())));
    match found {
        Ok(found) => Ok(Some(found)),
        Err(error)
            if matches!(
                error.raw_os_error(),
                Some(libc::EACCES) | Some(libc::ENOENT)
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(io::Error::new(
            error.kind(),
            format!("resolve the hidden path {}: {error}", path.display()),
        )),
    }
}

fn c_string(path: &Path) -> io::Result<CString> {
    Ok(CString::new(path.as_os_str().as_bytes())?)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Home {
        _fixture: tempfile::TempDir,
        path: PathBuf,
        worktree: PathBuf,
    }

    fn home() -> Home {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        let path = root.join("home");
        let worktree = root.join("worktree");
        for dir in [".ssh", ".config/gh", ".cairn/clients"] {
            std::fs::create_dir_all(path.join(dir)).unwrap();
        }
        std::fs::create_dir(&worktree).unwrap();
        for file in [
            ".ssh/id_test",
            ".git-credentials",
            ".netrc",
            ".cairn/operator_auth_secret",
        ] {
            std::fs::write(path.join(file), "planted").unwrap();
        }
        Home {
            _fixture: fixture,
            path,
            worktree,
        }
    }

    impl Home {
        fn policy(&self) -> SandboxPolicy {
            SandboxPolicy::for_run(&self.worktree, &[], crate::default_deny_read_in(&self.path))
        }

        fn hidden(&self, policy: &SandboxPolicy) -> Vec<HiddenPath> {
            let floor = OperatorCredentialFloor::discovered(Some(self.path.clone()), []);
            hidden_paths(policy, &floor, None, Some(&self.path), None)
        }

        fn names(&self, policy: &SandboxPolicy) -> Vec<String> {
            let mut names: Vec<String> = CredentialMasks::prepare(&self.hidden(policy))
                .unwrap()
                .paths()
                .map(|path| {
                    path.strip_prefix(&self.path)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
            names.sort();
            names
        }
    }

    #[test]
    fn every_existing_credential_is_hidden_and_absent_ones_are_skipped() {
        let home = home();
        assert_eq!(
            home.names(&home.policy()),
            [
                ".cairn/clients",
                ".cairn/operator_auth_secret",
                ".config/gh",
                ".git-credentials",
                ".netrc",
                ".ssh",
            ]
        );
    }

    #[test]
    fn a_grant_opens_only_what_it_names_and_never_the_floor() {
        let home = home();
        let mut lifted = home.policy();
        lifted.lift_login(&cairn_common::signed_in_tool::GITHUB_CLI);
        assert_eq!(
            home.names(&lifted),
            [
                ".cairn/clients",
                ".cairn/operator_auth_secret",
                ".netrc",
                ".ssh"
            ]
        );

        let mut granted = home.policy();
        granted.readable_extra = vec![
            home.path.join(".ssh"),
            home.path.join(".cairn"),
            home.path.join(".config"),
        ];
        assert_eq!(
            home.names(&granted),
            [
                ".cairn/clients",
                ".cairn/operator_auth_secret",
                ".config/gh",
                ".git-credentials",
                ".netrc",
            ]
        );
    }

    #[test]
    fn the_executors_credential_and_its_private_folder_are_hidden_where_it_keeps_them() {
        let home = home();
        let executor = home.path.join("relocated");
        let paths = ExecutorCredentialPaths::in_home(&executor);
        std::fs::create_dir_all(&paths.private_dir).unwrap();
        let mut policy = home.policy();
        policy.readable_extra = vec![executor.clone()];
        let floor = OperatorCredentialFloor::discovered(None, []);
        let hidden = || hidden_paths(&policy, &floor, Some(&executor), None, None);
        for credential in [&paths.legacy, &paths.private] {
            std::fs::write(credential, "planted").unwrap();
            let masks = CredentialMasks::prepare(&hidden()).unwrap();
            assert!(
                masks.paths().any(|masked| credential.starts_with(masked)),
                "{}",
                credential.display()
            );
            assert!(
                masks.paths().any(|masked| masked == paths.private_dir),
                "the whole private folder is hidden"
            );
        }
    }

    #[test]
    fn a_grant_beneath_a_denied_directory_is_reopened_inside_its_mask() {
        let home = home();
        let mut policy = home.policy();
        policy.readable_extra = vec![home.path.join(".ssh/id_test")];
        let masks = CredentialMasks::prepare(&home.hidden(&policy)).unwrap();
        let ssh = masks
            .entries
            .iter()
            .find(|entry| entry.path == home.path.join(".ssh"))
            .unwrap();
        assert_eq!(ssh.reopened.len(), 1);
        assert_eq!(ssh.reopened[0].relative.as_c_str(), c"id_test");
        assert!(!ssh.reopened[0].directory);
    }

    #[test]
    fn a_floor_credential_inside_a_reopened_path_keeps_its_own_mask() {
        let home = home();
        let path = |name: &str| home.path.join(name);
        let masks = CredentialMasks::prepare(&[
            HiddenPath {
                path: path(".cairn/operator_auth_secret"),
                reopened: Vec::new(),
                judged: false,
            },
            HiddenPath {
                path: home.path.clone(),
                reopened: vec![path(".cairn")],
                judged: false,
            },
            HiddenPath {
                path: path(".netrc"),
                reopened: Vec::new(),
                judged: false,
            },
        ])
        .unwrap();
        assert_eq!(
            masks.paths().collect::<Vec<_>>(),
            [
                home.path.as_path(),
                path(".cairn/operator_auth_secret").as_path()
            ]
        );
    }

    #[test]
    fn a_link_hides_its_target_and_an_unresolvable_path_is_refused() {
        let home = home();
        let kept = home.path.join("dotfiles");
        std::fs::rename(home.path.join(".ssh"), &kept).unwrap();
        std::os::unix::fs::symlink(&kept, home.path.join(".ssh")).unwrap();
        assert!(home.names(&home.policy()).contains(&"dotfiles".to_string()));

        let looped = home.path.join("loop");
        std::os::unix::fs::symlink(&looped, &looped).unwrap();
        let refused = CredentialMasks::prepare(&[HiddenPath {
            path: looped,
            reopened: Vec::new(),
            judged: false,
        }])
        .unwrap_err();
        assert!(
            refused.to_string().contains("resolve the hidden path"),
            "{refused}"
        );
    }

    use crate::linux::user_runtime::tests::skip_without_mount_namespace;
    use crate::linux::{credential_masks, mask_support};
    use cairn_common::command_launcher::MaskSupport;

    const READ_ALL: &str = r#"cd "$1"; for f in .ssh/id_test .git-credentials .netrc .config/gh/hosts.yml .cairn/operator_auth_secret; do cat "$f" >/dev/null 2>&1 && echo "$f"; done; exit 0"#;

    impl Home {
        fn run(&self, policy: &SandboxPolicy, script: &str, extra: &[&str]) -> String {
            let mut command = std::process::Command::new("/bin/sh");
            command
                .args(["-c", script, "_"])
                .arg(&self.path)
                .args(extra)
                .current_dir(&self.worktree);
            let masks = credential_masks(&self.hidden(policy), &mask_support()).unwrap();
            crate::linux::install_pre_exec_hiding(&mut command, policy, masks).unwrap();
            let output = command.output().unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap()
        }
    }

    #[test]
    fn a_fenced_command_reads_no_credential_and_still_works_live() {
        if skip_without_mount_namespace("a_fenced_command_reads_no_credential_and_still_works_live")
        {
            return;
        }
        let home = home();
        std::fs::write(home.path.join(".config/gh/hosts.yml"), "planted").unwrap();
        std::fs::write(home.path.join("ordinary"), "ordinary").unwrap();
        let policy = home.policy();
        assert_eq!(home.run(&policy, READ_ALL, &[]), "");
        assert_eq!(
            home.run(
                &policy,
                r#"cat "$1/ordinary"; echo made > here; cat here; id -u; cat "$1/.netrc" 2>&1; exit 0"#,
                &[]
            )
            .lines()
            .map(|line| line.rsplit(": ").next().unwrap())
            .collect::<Vec<_>>()
            .join("|"),
            // SAFETY: getuid cannot fail.
            format!("ordinarymade|{}|Permission denied", unsafe {
                libc::getuid()
            })
        );

        std::fs::write(home.path.join("npm-target"), "_authToken=planted").unwrap();
        std::os::unix::fs::symlink(home.path.join("npm-target"), home.path.join(".npmrc")).unwrap();
        std::fs::write(home.path.join(".pypirc"), "[distutils]").unwrap();
        assert_eq!(
            home.run(
                &home.policy(),
                r#"cd "$1"; cat .npmrc npm-target 2>/dev/null; cat .pypirc"#,
                &[]
            ),
            "[distutils]",
            "a linked file is hidden by both names, and one without a secret stays readable"
        );

        let mut lifted = policy.clone();
        lifted.lift_login(&cairn_common::signed_in_tool::GITHUB_CLI);
        assert_eq!(
            home.run(&lifted, READ_ALL, &[]),
            ".git-credentials\n.config/gh/hosts.yml\n"
        );
        let mut granted = policy.clone();
        granted.readable_extra = vec![home.path.join(".ssh/id_test"), home.path.join(".cairn")];
        assert_eq!(home.run(&granted, READ_ALL, &[]), ".ssh/id_test\n");

        let executor = home.path.join("relocated");
        let paths = ExecutorCredentialPaths::in_home(&executor);
        std::fs::create_dir_all(&paths.private_dir).unwrap();
        for credential in [&paths.legacy, &paths.private] {
            std::fs::write(credential, "planted").unwrap();
        }
        let floor = OperatorCredentialFloor::discovered(None, []);
        let hidden = hidden_paths(&policy, &floor, Some(&executor), None, None);
        let mut command = std::process::Command::new("/bin/sh");
        command
            .args([
                "-c",
                r#"cat "$1" 2>/dev/null; cat "$2" 2>/dev/null; echo ran"#,
                "_",
            ])
            .args([&paths.legacy, &paths.private])
            .current_dir(&home.worktree);
        let masks = credential_masks(&hidden, &mask_support()).unwrap();
        crate::linux::install_pre_exec_hiding(&mut command, &policy, masks).unwrap();
        let output = command.output().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "ran\n",
            "{output:?}"
        );
    }

    #[test]
    fn no_route_around_a_mask_reaches_the_file_live() {
        if skip_without_mount_namespace("no_route_around_a_mask_reaches_the_file_live") {
            return;
        }
        let home = home();
        let alias = home.path.join("alias");
        std::os::unix::fs::symlink(home.path.join(".ssh/id_test"), &alias).unwrap();
        std::fs::hard_link(home.path.join(".netrc"), home.path.join("hard")).unwrap();
        let script = r#"
secret="$1/.ssh/id_test"
try() { "$@" 2>/dev/null | grep -q planted && echo "reached by: $*"; }
try cat "$1/alias"
try cat "/proc/$2/root$secret"
try cat "/proc/$2/cwd/$secret"
umount -l "$1/.ssh" 2>/dev/null && echo unmounted
try cat "$secret"
try unshare -Urm sh -c 'umount -l "$1/.ssh"; cat "$1/.ssh/id_test"' _ "$1"
try unshare -Urm sh -c 'mkdir alt; mount --bind "$1" alt && cat alt/.ssh/id_test' _ "$1"
for fd in /proc/self/fd/*; do case "$(readlink "$fd")" in "$1"*) echo "inherited $fd";; esac; done
awk '/^Cap(Inh|Prm|Eff|Bnd|Amb):/ && $2 !~ /^0+$/ { print "kept " $0 }' /proc/self/status
try cat "$1/hard"
exit 0
"#;
        let outside = std::process::id().to_string();
        assert_eq!(
            home.run(&home.policy(), script, &[&outside]),
            format!("reached by: cat {}/hard\n", home.path.display()),
            "only a hard link made beforehand reaches a hidden file"
        );
    }

    #[test]
    fn a_failed_mask_refuses_the_spawn_live() {
        if skip_without_mount_namespace("a_failed_mask_refuses_the_spawn_live") {
            return;
        }
        let home = home();
        let mut masks = CredentialMasks::prepare(&home.hidden(&home.policy())).unwrap();
        for entry in &mut masks.entries {
            entry.directory = !entry.directory;
        }
        let namespace = crate::linux::user_runtime::Mask::new(Vec::new()).unwrap();
        let mut command = std::process::Command::new("/bin/true");
        // SAFETY: `install` makes only syscalls on data prepared above.
        unsafe {
            use std::os::unix::process::CommandExt as _;
            command.pre_exec(move || {
                namespace
                    .install(None, Some(&masks))
                    .map_err(io::Error::from)
            });
        }
        assert!(command.spawn().is_err());
    }

    #[test]
    fn a_host_that_cannot_mask_installs_none() {
        let home = home();
        let hidden = home.hidden(&home.policy());
        for open in [
            MaskSupport::Unable("refused".into()),
            MaskSupport::Unmeasured("no memory".into()),
        ] {
            assert!(credential_masks(&hidden, &open).unwrap().is_none());
        }
        assert!(credential_masks(&hidden, &MaskSupport::Able)
            .unwrap()
            .is_some());
    }

    #[test]
    fn a_command_accounts_home_is_hidden_beside_the_executors() {
        let executor = home();
        let command = home();
        let floor = OperatorCredentialFloor::discovered(Some(executor.path.clone()), []);
        let masks = CredentialMasks::prepare(&hidden_paths(
            &executor.policy(),
            &floor,
            None,
            Some(&executor.path),
            Some(&command.path),
        ))
        .unwrap();
        for home in [&executor.path, &command.path] {
            for name in [
                ".ssh",
                ".netrc",
                ".git-credentials",
                ".config/gh",
                ".cairn/operator_auth_secret",
            ] {
                assert!(
                    masks.paths().any(|path| path == home.join(name)),
                    "{name} in {}",
                    home.display()
                );
            }
        }
    }

    #[test]
    fn the_command_accounts_own_files_decide_what_it_loses() {
        let (executor, command) = (home(), home());
        std::fs::write(executor.path.join(".npmrc"), "_authToken=planted").unwrap();
        std::fs::write(command.path.join(".npmrc"), "registry=https://r.example").unwrap();
        std::fs::write(executor.path.join(".pypirc"), "[distutils]").unwrap();
        std::fs::write(command.path.join(".pypirc"), "password = planted").unwrap();
        let floor = OperatorCredentialFloor::discovered(None, []);
        let masks = CredentialMasks::prepare(&hidden_paths(
            &executor.policy(),
            &floor,
            None,
            Some(&executor.path),
            Some(&command.path),
        ))
        .unwrap();
        let hidden = |path: PathBuf| masks.paths().any(|masked| masked == path);
        assert!(hidden(executor.path.join(".npmrc")));
        assert!(!hidden(command.path.join(".npmrc")));
        assert!(!hidden(executor.path.join(".pypirc")));
        assert!(hidden(command.path.join(".pypirc")));
    }
}
