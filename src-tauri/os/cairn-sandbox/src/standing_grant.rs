use std::ffi::OsString;
use std::path::{Path, PathBuf};

use cairn_common::executor_protocol::{GrantWidening, SignedInAccount};
use cairn_common::signed_in_tool::{SignedInTool, WITHHELD_FROM_FENCED_RUNS};

use crate::SandboxPolicy;

impl SandboxPolicy {
    pub fn apply_grant_widening(
        &mut self,
        widening: &GrantWidening,
        home: &Path,
    ) -> Result<(), String> {
        widening.validate()?;
        let lifted = |tool: &SignedInTool| {
            widening
                .lifted_logins
                .iter()
                .any(|provider| provider == tool.provider)
        };
        let reads: Vec<PathBuf> = widening
            .home_reads
            .iter()
            .map(|read| home.join(read))
            .collect();
        for path in &reads {
            if let Some(tool) = crate::withheld_login::reached_by(self, home, path) {
                if !lifted(tool) {
                    return Err(crate::withheld_login_refusal(tool));
                }
            }
        }
        for path in reads {
            self.deny_read.retain(|denied| !denied.starts_with(&path));
            if !self.readable_extra.contains(&path) {
                self.readable_extra.push(path);
            }
        }
        for provider in &widening.lifted_logins {
            if let Some(tool) = cairn_common::standing_grant::withheld_provider(provider) {
                self.lift_login(tool);
            }
        }
        Ok(())
    }
}

impl SandboxPolicy {
    pub fn apply_grant_widening_here(&mut self, widening: &GrantWidening) -> Result<(), String> {
        let home = crate::withheld_login::os_home()
            .ok_or("this executor cannot name its account's home")?;
        widening.validate()?;
        if !widening.lifted_logins.is_empty() {
            widening
                .check_accounts(&signed_in_accounts_in(&home, |name| std::env::var_os(name)))?;
        }
        self.apply_grant_widening(widening, &home)
    }
}

pub fn signed_in_accounts() -> Vec<SignedInAccount> {
    match crate::withheld_login::os_home() {
        Some(home) => signed_in_accounts_in(&home, |name| std::env::var_os(name)),
        None => Vec::new(),
    }
}

fn signed_in_accounts_in(
    home: &Path,
    env: impl Fn(&str) -> Option<OsString>,
) -> Vec<SignedInAccount> {
    WITHHELD_FROM_FENCED_RUNS
        .iter()
        .map(|tool| observe(tool, home, &env))
        .collect()
}

fn observe(
    tool: &SignedInTool,
    home: &Path,
    env: &impl Fn(&str) -> Option<OsString>,
) -> SignedInAccount {
    let unobservable = |why: String| SignedInAccount {
        provider: tool.provider.to_string(),
        account: None,
        unobservable: Some(why),
    };
    if let Some(name) = tool
        .env
        .iter()
        .find(|name| env(name).is_some_and(|value| !value.is_empty()))
    {
        return unobservable(format!(
            "the environment variable {name} carries a token that overrides {}'s own configuration, so which account it acts as cannot be read",
            tool.tool
        ));
    }
    let config = match tool.provider {
        "github" => gh_config_dir(home, env).join("hosts.yml"),
        _ => {
            return unobservable(format!(
                "Cairn cannot read which account {} selects",
                tool.tool
            ))
        }
    };
    let text = match std::fs::read_to_string(&config) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return unobservable(format!("{} is not signed in here", tool.tool))
        }
        Err(error) => return unobservable(format!("{} is unreadable: {error}", config.display())),
    };
    match active_user(&text, tool.credential_host) {
        Some(account) => SignedInAccount {
            provider: tool.provider.to_string(),
            account: Some(account),
            unobservable: None,
        },
        None => unobservable(format!(
            "{} names no active `user:` for {}",
            config.display(),
            tool.credential_host
        )),
    }
}

fn gh_config_dir(home: &Path, env: &impl Fn(&str) -> Option<OsString>) -> PathBuf {
    if let Some(dir) = env("GH_CONFIG_DIR").filter(|dir| !dir.is_empty()) {
        return PathBuf::from(dir);
    }
    match env("XDG_CONFIG_HOME").filter(|dir| !dir.is_empty()) {
        Some(base) => PathBuf::from(base).join("gh"),
        None => home.join(".config/gh"),
    }
}

fn active_user(yaml: &str, host: &str) -> Option<String> {
    let unquote = |value: &str| {
        value
            .trim()
            .trim_matches('"')
            .trim_matches('\'')
            .to_string()
    };
    let mut in_host = false;
    let mut child_indent = None;
    for line in yaml.lines() {
        let content = line.trim();
        if content.is_empty() || content.starts_with('#') {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        if indent == 0 {
            in_host = content
                .strip_suffix(':')
                .is_some_and(|key| unquote(key) == host);
            child_indent = None;
            continue;
        }
        if !in_host || indent != *child_indent.get_or_insert(indent) {
            continue;
        }
        if let Some(value) = content.strip_prefix("user:") {
            let user = unquote(value);
            if !user.is_empty() {
                return Some(user);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_of<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<OsString> + 'a {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| OsString::from(value))
        }
    }

    #[test]
    fn the_active_user_is_read_and_never_a_users_entry() {
        let multi = "github.com:\n    users:\n        other:\n            user: other\n        bleugreen:\n    git_protocol: https\n    user: bleugreen\nghe.example.com:\n    user: someone\n";
        assert_eq!(
            active_user(multi, "github.com").as_deref(),
            Some("bleugreen")
        );
        let only_users =
            "github.com:\n    users:\n        bleugreen:\n            oauth_token: x\n";
        assert_eq!(active_user(only_users, "github.com"), None);
        assert_eq!(
            active_user("ghe.example.com:\n  user: a\n", "github.com"),
            None
        );
    }

    #[test]
    fn an_account_is_named_only_from_the_file_and_never_over_an_env_token() {
        let home = tempfile::tempdir().unwrap();
        let gh = home.path().join(".config/gh");
        std::fs::create_dir_all(&gh).unwrap();
        let none = env_of(&[]);
        let missing = &signed_in_accounts_in(home.path(), &none)[0];
        assert_eq!(missing.account, None);
        assert!(missing
            .unobservable
            .as_deref()
            .unwrap()
            .contains("not signed in"));
        std::fs::write(gh.join("hosts.yml"), "github.com:\n    user: bleugreen\n").unwrap();
        let found = &signed_in_accounts_in(home.path(), &none)[0];
        assert_eq!(found.provider, "github");
        assert_eq!(found.account.as_deref(), Some("bleugreen"));
        let token = env_of(&[("GH_TOKEN", "t")]);
        let overridden = &signed_in_accounts_in(home.path(), &token)[0];
        assert_eq!(overridden.account, None);
        assert!(overridden
            .unobservable
            .as_deref()
            .unwrap()
            .contains("GH_TOKEN"));
    }

    fn widening(reads: &[&str], logins: &[&str]) -> GrantWidening {
        GrantWidening {
            home_reads: reads.iter().map(|read| read.to_string()).collect(),
            lifted_logins: logins.iter().map(|login| login.to_string()).collect(),
            expected_accounts: logins
                .iter()
                .map(|login| (login.to_string(), "bleugreen".to_string()))
                .collect(),
        }
    }

    #[test]
    fn the_spawn_rechecks_the_granted_account_against_the_login_now() {
        let home = tempfile::tempdir().unwrap();
        let gh = home.path().join(".config/gh");
        std::fs::create_dir_all(&gh).unwrap();
        let granted = widening(&[], &["github"]);
        let none = env_of(&[]);
        std::fs::write(gh.join("hosts.yml"), "github.com:\n    user: bleugreen\n").unwrap();
        granted
            .check_accounts(&signed_in_accounts_in(home.path(), &none))
            .unwrap();
        std::fs::write(gh.join("hosts.yml"), "github.com:\n    user: someone\n").unwrap();
        let moved = granted
            .check_accounts(&signed_in_accounts_in(home.path(), &none))
            .unwrap_err();
        assert!(
            moved.contains("someone") && moved.contains("bleugreen"),
            "{moved}"
        );
        std::fs::write(gh.join("hosts.yml"), "github.com:\n    user: bleugreen\n").unwrap();
        let token = env_of(&[("GITHUB_TOKEN", "t")]);
        assert!(granted
            .check_accounts(&signed_in_accounts_in(home.path(), &token))
            .is_err());
        let mut unnamed = granted.clone();
        unnamed.expected_accounts.clear();
        assert!(unnamed.validate().is_err());
    }

    #[test]
    fn a_host_grant_lifts_ssh_off_the_denylist_for_reads_only() {
        let home = Path::new("/Users/tester");
        let mut policy = SandboxPolicy::for_run(
            Path::new("/work/wt"),
            &[],
            vec![home.join(".ssh"), home.join(".aws")],
        );
        let writable = policy.writable_extra.clone();
        policy
            .apply_grant_widening(&widening(&[".ssh"], &[]), home)
            .unwrap();
        assert_eq!(policy.deny_read, vec![home.join(".aws")]);
        assert_eq!(policy.readable_extra, vec![home.join(".ssh")]);
        assert_eq!(policy.writable_extra, writable);
        assert!(!policy.withheld_logins.is_empty());
    }

    #[test]
    fn a_refused_widening_leaves_the_policy_as_it_was() {
        let home = Path::new("/Users/tester");
        let before = SandboxPolicy::for_run(
            Path::new("/work/wt"),
            &[],
            vec![home.join(".ssh"), home.join(".aws")],
        );
        for reads in [
            &[".ssh", ".config/gh"][..],
            &[".config"],
            &[".git-credentials"],
        ] {
            let mut after = before.clone();
            let refused = after
                .apply_grant_widening(&widening(reads, &[]), home)
                .unwrap_err();
            assert!(
                refused.contains(crate::withheld_login::WITHHELD_LOGIN_MARK),
                "{reads:?}: {refused}"
            );
            assert_eq!(format!("{after:?}"), format!("{before:?}"), "{reads:?}");
        }
    }

    #[test]
    fn a_github_grant_is_exactly_lift_login() {
        let home = Path::new("/Users/tester");
        let base = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![home.join(".ssh")]);
        let mut granted = base.clone();
        granted
            .apply_grant_widening(&widening(&[], &["github"]), home)
            .unwrap();
        let mut lifted = base.clone();
        lifted.lift_login(&cairn_common::signed_in_tool::GITHUB_CLI);
        assert_eq!(granted.withheld_logins, lifted.withheld_logins);
        assert!(granted.withheld_logins.is_empty());
        assert_eq!(granted.deny_read, base.deny_read);
        assert_eq!(granted.readable_extra, base.readable_extra);
        assert_eq!(granted.writable_extra, base.writable_extra);
    }

    #[test]
    fn a_read_reaching_a_withheld_login_or_leaving_the_home_is_refused() {
        let Some(home) = crate::withheld_login::os_home() else {
            return;
        };
        let home = home.as_path();
        let mut policy = SandboxPolicy::for_run(Path::new("/work/wt"), &[], vec![]);
        let refused = policy
            .apply_grant_widening(&widening(&[".config"], &[]), home)
            .unwrap_err();
        assert!(
            refused.contains(crate::withheld_login::WITHHELD_LOGIN_MARK),
            "{refused}"
        );
        for bad in ["/etc", "../x", "", ".ssh/../.."] {
            assert!(
                policy
                    .apply_grant_widening(&widening(&[bad], &[]), home)
                    .is_err(),
                "{bad}"
            );
        }
        assert!(policy
            .apply_grant_widening(&widening(&[], &["aws"]), home)
            .is_err());
        policy
            .apply_grant_widening(&widening(&[".config/gh"], &["github"]), home)
            .unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_macos_profile_allows_the_grant_after_deny_read_and_keeps_the_floor_last() {
        let floor = crate::operator_credential::OperatorCredentialFloor::for_this_machine();
        let home = Path::new("/Users/tester");
        let mut policy = SandboxPolicy::for_run(
            Path::new("/work/wt"),
            &[],
            vec![home.join(".ssh"), home.join(".aws")],
        );
        policy
            .apply_grant_widening(&widening(&[".ssh"], &[]), home)
            .unwrap();
        let profile = crate::macos::sbpl_profile(&policy, &floor);
        let deny = profile.find("(deny file-read* ").unwrap();
        let allow = profile.find("/Users/tester/.ssh").unwrap();
        assert!(allow > deny, "{profile}");
        assert!(profile.ends_with(&floor.sbpl_rules()), "{profile}");
        assert!(
            profile.contains(&crate::screen_capture::sbpl_rule(&policy.violation_tag)),
            "a grant keeps the block on screen capture: {profile}"
        );
    }
}
