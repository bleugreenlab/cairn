use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeychainClass {
    Generic,
    Internet,
}

// WHY: Seatbelt cannot refuse one keychain item, so these feed the containment
// probe, never a sandbox rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeychainItem {
    pub class: KeychainClass,
    pub service: &'static str,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SignedInTool {
    pub provider: &'static str,
    pub label: &'static str,
    pub tool: &'static str,
    pub home_paths: &'static [&'static str],
    pub env: &'static [&'static str],
    pub keychain_items: &'static [KeychainItem],
    pub not_signed_in: &'static [&'static str],
    pub login_check: &'static [&'static str],
    pub credential_host: &'static str,
}

impl SignedInTool {
    pub fn paths_in(&self, home: &Path) -> Vec<PathBuf> {
        self.home_paths.iter().map(|rel| home.join(rel)).collect()
    }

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
