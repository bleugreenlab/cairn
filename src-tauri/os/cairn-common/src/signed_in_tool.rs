//! Command-line tools whose stored login acts as the operator, and the set of
//! them that no fenced run holds.
//!
//! A signed-in `gh` carries the operator's GitHub token with `repo` and
//! `workflow` scope: whoever holds it can push to any branch, edit workflows,
//! and merge outside Cairn's own landing and base-merge policy. Cairn's runner
//! and an agent whose fence is `allow` keep it; a fenced run does not.
//!
//! [`WITHHELD_FROM_FENCED_RUNS`] is the one answer to what is withheld. The
//! sandbox's fenced policies start from it (macOS denies the paths last in the
//! profile, every platform drops the environment names from the spawn), no
//! fence crossing reopens any of it, and the containment edge
//! `OperatorLoginReachable` measures it on every executor. A grant that lifts a
//! login for one run removes exactly one entry, and nothing else.

use std::path::{Path, PathBuf};

/// Which kind of macOS keychain item holds a login.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeychainClass {
    /// `security find-generic-password -s <service>`.
    Generic,
    /// `security find-internet-password -s <server>`.
    Internet,
}

/// One keychain item a tool keeps its login in, named by its service (or, for
/// an internet password, its server). Seatbelt cannot refuse one keychain
/// item, so these are what the containment probe asks about, never a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeychainItem {
    pub class: KeychainClass,
    pub service: &'static str,
}

/// A command-line tool whose stored login acts as the operator.
#[derive(Debug, PartialEq, Eq)]
pub struct SignedInTool {
    /// The account provider, as an `ExternalAccount` grant names it.
    pub provider: &'static str,
    /// The provider as a sentence names it.
    pub label: &'static str,
    /// The program that uses the login.
    pub tool: &'static str,
    /// Where the login is kept, relative to the OS user's home. Each is
    /// withheld as a whole subtree.
    pub home_paths: &'static [&'static str],
    /// Environment variables that carry a token for the tool.
    pub env: &'static [&'static str],
    /// Keychain items the tool or git's helper may keep the token in.
    pub keychain_items: &'static [KeychainItem],
    /// What the tool prints when it finds no login: the one sign of a withheld
    /// login on a platform that cannot refuse its files.
    pub not_signed_in: &'static [&'static str],
    /// Arguments that make the tool exit zero only when it finds a login,
    /// without reaching the network. It prints the token, which a probe
    /// discards unread.
    pub login_check: &'static [&'static str],
    /// The host git's credential helpers answer for with this login, whatever
    /// helper and store they use.
    pub credential_host: &'static str,
}

impl SignedInTool {
    /// [`Self::home_paths`] under `home`.
    pub fn paths_in(&self, home: &Path) -> Vec<PathBuf> {
        self.home_paths.iter().map(|rel| home.join(rel)).collect()
    }

    /// Whether `output` carries the tool's own report that it found no login.
    pub fn reports_not_signed_in(&self, output: &str) -> bool {
        self.not_signed_in.iter().any(|line| output.contains(line))
            || output.lines().any(|line| {
                line.trim_start()
                    .strip_prefix("fatal: could not read Username for '")
                    .and_then(|rest| rest.split_once("': "))
                    .and_then(|(url, _)| url::Url::parse(url).ok())
                    .is_some_and(|url| {
                        url.scheme() == "https" && url.host_str() == Some(self.credential_host)
                    })
            })
    }
}

/// The GitHub CLI, signed in as the operator. git's `gh auth git-credential`
/// helper and the `store` helper's `~/.git-credentials` hand out the same
/// token, so both are part of this login.
pub const GITHUB_CLI: SignedInTool = SignedInTool {
    provider: "github",
    label: "GitHub",
    tool: "gh",
    home_paths: &[".config/gh", ".git-credentials"],
    env: &[
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
    ],
    keychain_items: &[
        KeychainItem {
            class: KeychainClass::Generic,
            service: "gh:github.com",
        },
        KeychainItem {
            class: KeychainClass::Internet,
            service: "github.com",
        },
    ],
    not_signed_in: &[
        "You are not logged into any GitHub hosts",
        "To get started with GitHub CLI, please run:  gh auth login",
    ],
    login_check: &["auth", "token", "--hostname", "github.com"],
    credential_host: "github.com",
};

/// Every login a fenced run starts without.
pub const WITHHELD_FROM_FENCED_RUNS: &[&SignedInTool] = &[&GITHUB_CLI];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_github_login_resolves_under_a_home_and_names_its_tokens() {
        let paths = GITHUB_CLI.paths_in(Path::new("/Users/tester"));
        assert_eq!(
            paths,
            [
                PathBuf::from("/Users/tester/.config/gh"),
                PathBuf::from("/Users/tester/.git-credentials"),
            ]
        );
        assert!(GITHUB_CLI.env.contains(&"GH_TOKEN"));
        assert!(GITHUB_CLI.reports_not_signed_in(
            "You are not logged into any GitHub hosts. To log in, run: gh auth login"
        ));
        assert!(!GITHUB_CLI.reports_not_signed_in("github.com\n  ✓ Logged in to github.com"));
        assert!(WITHHELD_FROM_FENCED_RUNS.contains(&&GITHUB_CLI));
    }
}
