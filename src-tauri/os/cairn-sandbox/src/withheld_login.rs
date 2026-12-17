//! The operator's signed-in logins a fenced run is withheld, recognized in a
//! denied command and explained to the agent that ran it.
//!
//! What is withheld is [`SandboxPolicy::withheld_logins`], which every fenced
//! policy starts from `cairn_common::signed_in_tool::WITHHELD_FROM_FENCED_RUNS`.
//! macOS refuses its paths last in the profile; Linux landlock cannot withhold
//! one path under a home it leaves readable, so there the spawn loses only the
//! tool's environment, and the containment edge `OperatorLoginReachable`
//! reports whether a login file is still on the machine.
//!
//! A denial is the withheld login's when the kernel log's path, or a path the
//! output names on a denial line, lies under one of its paths, or, on any
//! platform, when a failing command printed the tool's own report that it
//! found no login. That last signal is the only one Linux has. The refusal is
//! never a crossing: no approval reopens the login, so asking would offer an
//! answer that changes nothing.

use std::path::{Path, PathBuf};

use cairn_common::signed_in_tool::SignedInTool;

use crate::operator_credential::path_tokens;
use crate::write_refusal::resolve_through_existing_ancestor;
use crate::{SandboxDenial, SandboxPolicy};

/// Stable language for identifying the refusal in recorded replies.
pub const WITHHELD_LOGIN_MARK: &str =
    "is not available to fenced runs, and no fence answer opens it.";

/// What an agent is told when a fenced run reached for `tool`'s login. It names
/// what the run lacks and the way forward, which is a run request the caller
/// appends after it.
pub fn withheld_login_refusal(tool: &SignedInTool) -> String {
    let paths = tool
        .home_paths
        .iter()
        .map(|path| format!("`~/{path}`"))
        .collect::<Vec<_>>()
        .join(" and ");
    format!(
        "The operator's {label} login (`{program}` signed in as the operator, from {paths}) {WITHHELD_LOGIN_MARK} For your own pull request's state, read your node's PR artifact. To run this command as the operator, file the run request below.",
        label = tool.label,
        program = tool.tool,
    )
}

/// The withheld login a fenced command was refused, if it was refused one.
///
/// `logged` is the denial the platform recovered, if any; `exit_code` is the
/// command's. The tool's own not-signed-in report counts only from a command
/// that failed, so a command that merely prints those words is not refused.
pub fn withheld_login_denial(
    confinement: &crate::Confinement,
    exit_code: Option<i32>,
    output: &str,
    cwd: Option<&Path>,
    logged: Option<&SandboxDenial>,
) -> Option<&'static SignedInTool> {
    classify(
        confinement.policy()?,
        &os_home()?,
        exit_code,
        output,
        cwd,
        logged,
    )
}

fn classify(
    policy: &SandboxPolicy,
    home: &Path,
    exit_code: Option<i32>,
    output: &str,
    cwd: Option<&Path>,
    logged: Option<&SandboxDenial>,
) -> Option<&'static SignedInTool> {
    if let Some(SandboxDenial::Path { path, .. }) = logged {
        if let Some(tool) = inside(policy, home, path) {
            return Some(tool);
        }
    }
    let named = output
        .lines()
        .filter(|line| crate::line_has_denial_signature(line))
        .flat_map(path_tokens)
        .map(|token| match cwd {
            Some(cwd) if Path::new(token).is_relative() => cwd.join(token),
            _ => PathBuf::from(token),
        })
        .find_map(|path| inside(policy, home, &path));
    if named.is_some() || exit_code.is_none_or(|code| code == 0) {
        return named;
    }
    policy
        .withheld_logins
        .iter()
        .copied()
        .find(|tool| tool.reports_not_signed_in(output))
}

impl SandboxPolicy {
    /// The withheld login a grant of `path` would reach, in either direction:
    /// every grant is a subpath rule, so one that contains a login's path opens
    /// it as surely as one inside it.
    pub fn withheld_login_reached_by(&self, path: &Path) -> Option<&'static SignedInTool> {
        reached_by(self, &os_home()?, path)
    }

    /// The withheld login `path` lies inside (or is), as opposed to one a
    /// broader path merely contains.
    pub(crate) fn withheld_login_holding(&self, path: &Path) -> Option<&'static SignedInTool> {
        inside(self, &os_home()?, path)
    }
}

fn reached_by(policy: &SandboxPolicy, home: &Path, path: &Path) -> Option<&'static SignedInTool> {
    let spellings = spellings(path);
    policy
        .withheld_login_paths(home)
        .into_iter()
        .find(|(_, withheld)| {
            spellings
                .iter()
                .any(|spelling| crate::paths_overlap(spelling, withheld))
        })
        .map(|(tool, _)| tool)
}

/// The withheld login `path` lies inside, judged by every spelling of both: a
/// denied path containing a login (`~`, `~/.config`) is not that login's
/// refusal, since a tool reading anything there is refused the same way.
fn inside(policy: &SandboxPolicy, home: &Path, path: &Path) -> Option<&'static SignedInTool> {
    let spellings = spellings(path);
    policy
        .withheld_login_paths(home)
        .into_iter()
        .find(|(_, withheld)| {
            let withheld = spellings_of(withheld);
            spellings
                .iter()
                .any(|spelling| withheld.iter().any(|root| spelling.starts_with(root)))
        })
        .map(|(tool, _)| tool)
}

fn spellings(path: &Path) -> [PathBuf; 2] {
    spellings_of(path)
}

fn spellings_of(path: &Path) -> [PathBuf; 2] {
    [path.to_path_buf(), resolve_through_existing_ancestor(path)]
}

/// The `OperatorLogins` invalidation input: when each place a login can live
/// last changed. That is every withheld login path under the OS user's home
/// and each entry of a directory among them, the user's keychain files
/// (`~/Library/Keychains`, where a keychain-only re-login lands), and the git
/// configuration that names a credential helper. Names and times only; nothing
/// is read. Signing a tool in again by any of these moves it, which re-probes
/// `OperatorLoginReachable`.
///
/// A helper's own store (a `store --file` elsewhere, or state that is not a
/// file at all) cannot be enumerated, so the input also carries the current
/// hour: a refusal never stands longer than [`LOGIN_EVIDENCE_LIFETIME_SECS`]
/// before the edge is probed again, whatever moved.
pub fn login_files_input() -> Option<String> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    Some(login_files_input_at(&os_home()?, now))
}

/// How long a measurement of the operator's logins stands before the edge is
/// probed again with nothing else having moved.
pub const LOGIN_EVIDENCE_LIFETIME_SECS: u64 = 3600;

fn login_files_input_at(home: &Path, now_secs: u64) -> String {
    format!(
        "window {}\n{}",
        now_secs / LOGIN_EVIDENCE_LIFETIME_SECS,
        login_files_input_in(home)
    )
}

fn login_files_input_in(home: &Path) -> String {
    let mut watched: Vec<PathBuf> = cairn_common::signed_in_tool::WITHHELD_FROM_FENCED_RUNS
        .iter()
        .flat_map(|tool| tool.paths_in(home))
        .collect();
    watched.push(home.join("Library/Keychains"));
    watched.push(home.join(".gitconfig"));
    watched.push(home.join(".config/git"));
    let mut lines = Vec::new();
    for path in watched {
        lines.push(stamp(&path));
        if let Ok(entries) = std::fs::read_dir(&path) {
            let mut entries: Vec<PathBuf> = entries.flatten().map(|entry| entry.path()).collect();
            entries.sort();
            lines.extend(entries.iter().map(|entry| stamp(entry)));
        }
    }
    lines.join("\n")
}

fn stamp(path: &Path) -> String {
    let modified = std::fs::symlink_metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok());
    match modified {
        Some(since) => format!("{} {}", path.display(), since.as_nanos()),
        None => format!("{} absent", path.display()),
    }
}

/// The home a login lives under: the OS user's, as the profile resolves it.
pub(crate) fn os_home() -> Option<PathBuf> {
    cairn_common::paths::os_home_dir().or_else(crate::home_dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::signed_in_tool::GITHUB_CLI;

    fn policy() -> SandboxPolicy {
        SandboxPolicy::for_run(Path::new("/work/wt"), &[], Vec::new())
    }

    fn denied(path: &Path) -> SandboxDenial {
        SandboxDenial::Path {
            path: path.to_path_buf(),
            operation: Some("file-read-data".into()),
        }
    }

    #[test]
    fn a_logged_path_under_the_login_is_its_refusal() {
        let home = Path::new("/Users/tester");
        let hosts = home.join(".config/gh/hosts.yml");
        assert_eq!(
            classify(&policy(), home, Some(1), "", None, Some(&denied(&hosts))),
            Some(&GITHUB_CLI)
        );
        assert_eq!(
            classify(
                &policy(),
                home,
                Some(128),
                "",
                None,
                Some(&denied(&home.join(".git-credentials")))
            ),
            Some(&GITHUB_CLI)
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_path_the_output_names_and_a_linked_alias_are_its_refusal() {
        let home = tempfile::tempdir().unwrap();
        let gh = home.path().join(".config/gh");
        std::fs::create_dir_all(&gh).unwrap();
        std::os::unix::fs::symlink(&gh, home.path().join("x")).unwrap();
        let named = format!(
            "failed to read configuration:  open {}/hosts.yml: operation not permitted",
            gh.display()
        );
        assert_eq!(
            classify(&policy(), home.path(), Some(1), &named, None, None),
            Some(&GITHUB_CLI)
        );
        let alias = "cat: x/hosts.yml: Operation not permitted";
        assert_eq!(
            classify(
                &policy(),
                home.path(),
                Some(1),
                alias,
                Some(home.path()),
                None
            ),
            Some(&GITHUB_CLI)
        );
    }

    #[test]
    fn the_tools_own_report_is_its_refusal_only_when_the_command_failed() {
        let home = Path::new("/Users/tester");
        let report = "You are not logged into any GitHub hosts. To log in, run: gh auth login";
        assert_eq!(
            classify(&policy(), home, Some(1), report, None, None),
            Some(&GITHUB_CLI)
        );
        assert_eq!(classify(&policy(), home, Some(0), report, None, None), None);
        let mut lifted = policy();
        lifted.lift_login(&GITHUB_CLI);
        assert_eq!(classify(&lifted, home, Some(1), report, None, None), None);
        assert_eq!(
            withheld_login_denial(&crate::Confinement::Unconfined, Some(1), report, None, None),
            None
        );
    }

    #[test]
    fn a_wrapper_preserves_a_named_denial_but_not_a_signed_out_report() {
        let home = Path::new("/Users/tester");
        let output = "failed to read configuration:  open /Users/tester/.config/gh/config.yml: operation not permitted\ngh_exit=1";
        assert_eq!(
            classify(&policy(), home, Some(0), output, None, None),
            Some(&GITHUB_CLI)
        );

        for (url, expected) in [
            ("https://github.com", Some(&GITHUB_CLI)),
            ("https://github.com.evil.example", None),
            ("https://github.com@other.example", None),
            ("https://other.example/github.com", None),
            ("ssh://github.com", None),
        ] {
            let output =
                format!("fatal: could not read Username for '{url}': terminal prompts disabled");
            assert_eq!(
                classify(&policy(), home, Some(128), &output, None, None),
                expected
            );
            assert_eq!(classify(&policy(), home, None, &output, None, None), None);
        }
    }

    #[test]
    fn an_ordinary_denial_is_not_a_withheld_login() {
        let home = Path::new("/Users/tester");
        for path in [
            home.to_path_buf(),
            home.join(".config"),
            home.join(".config/ghostty/config"),
            PathBuf::from("/etc/hosts"),
        ] {
            assert_eq!(
                classify(&policy(), home, Some(1), "", None, Some(&denied(&path))),
                None,
                "{}",
                path.display()
            );
        }
        assert_eq!(
            classify(
                &policy(),
                home,
                Some(1),
                "touch: /Users/tester/notes: Operation not permitted",
                None,
                None
            ),
            None
        );
    }

    #[test]
    fn a_grant_reaching_the_login_either_way_is_refused() {
        let home = Path::new("/Users/tester");
        for path in [
            home.join(".config"),
            home.join(".config/gh"),
            home.join(".config/gh/hosts.yml"),
            home.join(".git-credentials"),
        ] {
            assert_eq!(
                reached_by(&policy(), home, &path),
                Some(&GITHUB_CLI),
                "{}",
                path.display()
            );
        }
        assert_eq!(reached_by(&policy(), home, &home.join(".ssh")), None);
    }

    /// A re-login by any route moves the input: a login file appearing, the
    /// keychain file changing with no login file touched, and git's own
    /// configuration naming a helper.
    #[test]
    fn a_re_login_by_any_route_moves_the_login_input() {
        let home = tempfile::tempdir().unwrap();
        let keychains = home.path().join("Library/Keychains");
        std::fs::create_dir_all(&keychains).unwrap();
        std::fs::write(keychains.join("login.keychain-db"), "a").unwrap();
        let mut last = login_files_input_in(home.path());
        let mut moved = |change: &dyn Fn(), what: &str| {
            std::thread::sleep(std::time::Duration::from_millis(20));
            change();
            let now = login_files_input_in(home.path());
            assert_ne!(now, last, "{what} did not move the input");
            last = now;
        };
        moved(
            &|| std::fs::write(home.path().join(".git-credentials"), "x").unwrap(),
            "a credential file",
        );
        moved(
            &|| std::fs::write(keychains.join("login.keychain-db"), "bb").unwrap(),
            "a keychain-only re-login",
        );
        moved(
            &|| {
                std::fs::write(
                    home.path().join(".gitconfig"),
                    "[credential]\n\thelper = store\n",
                )
                .unwrap()
            },
            "a credential helper",
        );
    }

    /// A helper's backing store gaining a credential moves nothing the input
    /// stamps, so the refusal is bounded instead: the input stays put within
    /// one window and moves at the next, which re-probes the edge.
    #[test]
    fn a_refusal_expires_even_when_only_a_helpers_own_store_changed() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let store = root.path().join("elsewhere-credentials");
        std::fs::write(&store, "").unwrap();
        std::fs::write(
            home.join(".gitconfig"),
            format!(
                "[credential]\n\thelper = store --file {}\n",
                store.display()
            ),
        )
        .unwrap();
        let start = 10 * LOGIN_EVIDENCE_LIFETIME_SECS;
        let refused_at = login_files_input_at(&home, start);
        std::fs::write(&store, "https://someone:planted@github.com\n").unwrap();
        assert_eq!(
            login_files_input_at(&home, start + 60),
            refused_at,
            "a store outside every stamped path cannot move the input"
        );
        assert_ne!(
            login_files_input_at(&home, start + LOGIN_EVIDENCE_LIFETIME_SECS),
            refused_at,
            "the refusal must expire within its lifetime"
        );
    }

    #[test]
    fn the_refusal_names_the_login_and_carries_its_mark() {
        let refusal = withheld_login_refusal(&GITHUB_CLI);
        assert!(refusal.starts_with("The operator's GitHub login (`gh`"));
        assert!(refusal.contains("`~/.config/gh` and `~/.git-credentials`"));
        assert!(refusal.contains(WITHHELD_LOGIN_MARK));
    }
}
