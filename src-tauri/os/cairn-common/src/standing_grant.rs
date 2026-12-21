use serde::{Deserialize, Serialize};

use crate::authorization::{AuthorityPlace, CanonicalEncoder};
use crate::signed_in_tool::{SignedInTool, WITHHELD_FROM_FENCED_RUNS};

pub const SSH_PROVIDER: &str = "ssh";
pub const SSH_HOME_READ: &str = ".ssh";
pub const MAX_LABEL_CHARS: usize = 48;
pub const MAX_REACHES: usize = 8;

const WIDENING_DOMAIN: &str = "cairn.grant.widening";
const WIDENING_ENCODING: u32 = 1;

pub fn validate_label(label: &str) -> Result<(), String> {
    let shape = "a grant label is lowercase letters, digits and hyphens, starting with a letter, at most 48 characters (`sgpd-rig`)";
    let mut chars = label.chars();
    let starts = chars.next().is_some_and(|c| c.is_ascii_lowercase());
    let rest = label
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if !starts
        || !rest
        || label.chars().count() > MAX_LABEL_CHARS
        || label.ends_with('-')
        || label.contains("--")
    {
        return Err(format!("`{label}` is not a grant label: {shape}"));
    }
    Ok(())
}

pub fn validate_host_account(account: &str) -> Result<(), String> {
    let refused = || {
        format!(
            "`{account}` is not a host login: name it as ssh takes it, `user@host` (`dev@bgcar`)"
        )
    };
    let (user, host) = account.split_once('@').ok_or_else(refused)?;
    let user_ok = !user.is_empty()
        && user
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    let host_ok = !host.is_empty()
        && !host.starts_with('-')
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'));
    if !user_ok || !host_ok || account.len() > 253 {
        return Err(refused());
    }
    Ok(())
}

pub fn withheld_tool(tool: &str) -> Option<&'static SignedInTool> {
    WITHHELD_FROM_FENCED_RUNS
        .iter()
        .copied()
        .find(|withheld| withheld.tool == tool || withheld.provider == tool)
}

pub fn withheld_provider(provider: &str) -> Option<&'static SignedInTool> {
    WITHHELD_FROM_FENCED_RUNS
        .iter()
        .copied()
        .find(|withheld| withheld.provider == provider)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReachAsk {
    Host {
        account: String,
    },
    Tool {
        tool: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrantLifetime {
    #[default]
    Always,
    Once,
}

impl GrantLifetime {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::Once => "once",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "holder", rename_all = "snake_case", deny_unknown_fields)]
pub enum GrantHolder {
    Project {
        project_id: String,
    },
    Run {
        project_id: String,
        run_id: String,
    },
    Thread {
        project_id: String,
        thread_id: String,
    },
    Issue {
        project_id: String,
        issue_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        under_thread: Option<String>,
    },
}

impl GrantHolder {
    pub fn key(&self) -> String {
        match self {
            Self::Project { project_id } => format!("project:{project_id}"),
            Self::Run { project_id, run_id } => format!("project:{project_id}/run:{run_id}"),
            Self::Thread {
                project_id,
                thread_id,
            } => format!("project:{project_id}/thread:{thread_id}"),
            Self::Issue {
                project_id,
                issue_id,
                ..
            } => issue_holder_key(project_id, issue_id),
        }
    }

    pub fn project_id(&self) -> &str {
        match self {
            Self::Project { project_id }
            | Self::Run { project_id, .. }
            | Self::Thread { project_id, .. }
            | Self::Issue { project_id, .. } => project_id,
        }
    }

    pub fn covers(&self, facts: &HolderFacts) -> bool {
        match self {
            Self::Project { project_id } => facts.project_id == *project_id,
            Self::Run { project_id, run_id } => {
                facts.project_id == *project_id && facts.run_id == *run_id
            }
            Self::Thread {
                project_id,
                thread_id,
            } => facts.project_id == *project_id && facts.thread_id.as_ref() == Some(thread_id),
            Self::Issue {
                project_id,
                issue_id,
                under_thread,
            } => {
                let Some(issue) = facts.issue.as_ref() else {
                    return false;
                };
                facts.project_id == *project_id
                    && issue.issue_id == *issue_id
                    && !issue.resolved
                    && under_thread.as_ref().is_none_or(|granter| {
                        issue
                            .parent_thread
                            .as_ref()
                            .is_some_and(|parent| parent.thread_id == *granter && parent.active)
                    })
            }
        }
    }
}

pub fn issue_holder_key(project_id: &str, issue_id: &str) -> String {
    format!("project:{project_id}/issue:{issue_id}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HolderIssue {
    pub issue_id: String,
    pub resolved: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_thread: Option<ParentThread>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParentThread {
    pub thread_id: String,
    pub active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HolderFacts {
    pub project_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue: Option<HolderIssue>,
}

// WHY: the executor's display name is not part of the binding: anyone who
// renames the executor controls it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GrantExecutor {
    pub runner_device_id: String,
    pub executor_id: String,
    pub device_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReachWidening {
    pub executor: GrantExecutor,
    #[serde(default)]
    pub home_reads: Vec<String>,
    #[serde(default)]
    pub lifted_logins: Vec<String>,
}

impl ReachWidening {
    pub fn fingerprint(&self) -> String {
        let mut encoder = CanonicalEncoder::new(WIDENING_DOMAIN, WIDENING_ENCODING);
        encoder.field("runner_device_id", &self.executor.runner_device_id);
        encoder.field("executor_id", &self.executor.executor_id);
        encoder.field("device_id", &self.executor.device_id);
        encoder.sequence("home_reads", &sorted(&self.home_reads));
        encoder.sequence("lifted_logins", &sorted(&self.lifted_logins));
        encoder.field("mode", "fenced");
        encoder.finish()
    }

    pub fn union<'a>(widenings: impl IntoIterator<Item = &'a ReachWidening>) -> Option<Self> {
        let mut widenings = widenings.into_iter();
        let mut merged = widenings.next()?.clone();
        for widening in widenings {
            if widening.executor != merged.executor {
                return None;
            }
            merged
                .home_reads
                .extend(widening.home_reads.iter().cloned());
            merged
                .lifted_logins
                .extend(widening.lifted_logins.iter().cloned());
        }
        merged.home_reads = sorted(&merged.home_reads);
        merged.home_reads.dedup();
        merged.lifted_logins = sorted(&merged.lifted_logins);
        merged.lifted_logins.dedup();
        Some(merged)
    }
}

fn sorted(values: &[String]) -> Vec<String> {
    let mut values = values.to_vec();
    values.sort();
    values
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReachKind {
    Host,
    Tool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResolvedReach {
    pub kind: ReachKind,
    pub provider: String,
    pub account: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    pub widening: ReachWidening,
}

impl ResolvedReach {
    pub fn place(&self) -> AuthorityPlace {
        AuthorityPlace::ExternalAccount {
            provider: self.provider.clone(),
            account_id: self.account.clone(),
        }
    }

    pub fn sentence(&self, machine: &str) -> String {
        match self.kind {
            ReachKind::Host => format!(
                "log in to `{}` from {machine}. This reads your `~/.ssh` (keys, config, known hosts), so commands can also reach any host those keys open.",
                self.account
            ),
            ReachKind::Tool => {
                let tool = self.tool.as_deref().unwrap_or(self.provider.as_str());
                let consequence = match self.provider.as_str() {
                    "github" => " This gives commands your GitHub token (repo and workflow scope): they can push to any branch, edit workflows and merge outside Cairn's landing policy.",
                    _ => " This gives commands the login that tool holds.",
                };
                let label = withheld_provider(&self.provider)
                    .map(|withheld| withheld.label)
                    .unwrap_or(self.provider.as_str());
                let over = if self.provider == "github" {
                    format!("use `{tool}` and git over https")
                } else {
                    format!("use `{tool}`")
                };
                format!(
                    "{over} as {} ({label}) on {machine}.{consequence}",
                    self.account
                )
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GrantAct {
    pub label: String,
    pub project_id: String,
    pub project_key: String,
    pub lifetime: GrantLifetime,
    pub holder: GrantHolder,
    pub machine: String,
    pub reach: Vec<ResolvedReach>,
    pub asker_node: String,
}

impl GrantAct {
    pub fn lifetime_line(&self) -> String {
        match self.lifetime {
            GrantLifetime::Always => format!(
                "Always: every agent in {} may use this until you revoke it.",
                self.project_key
            ),
            GrantLifetime::Once => format!("Once: for this one run of {}.", self.asker_node),
        }
    }

    pub fn headline(&self) -> String {
        format!("{} wants {}", self.project_key, self.label)
    }

    pub fn reach_lines(&self) -> Vec<String> {
        self.reach
            .iter()
            .map(|reach| reach.sentence(&self.machine))
            .collect()
    }

    pub fn widening(&self) -> Option<ReachWidening> {
        ReachWidening::union(self.reach.iter().map(|reach| &reach.widening))
    }

    pub fn target_identity(&self) -> String {
        format!("{}#{}", self.holder.key(), self.label)
    }

    pub fn executor(&self) -> Option<&GrantExecutor> {
        self.reach.first().map(|reach| &reach.widening.executor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn executor() -> GrantExecutor {
        GrantExecutor {
            runner_device_id: "runner".into(),
            executor_id: "local".into(),
            device_id: "77bcd7b1".into(),
        }
    }

    fn host() -> ReachWidening {
        ReachWidening {
            executor: executor(),
            home_reads: vec![SSH_HOME_READ.into()],
            lifted_logins: vec![],
        }
    }

    #[test]
    fn labels_and_host_logins_are_checked_for_shape() {
        for good in ["sgpd-rig", "github", "a1"] {
            assert!(validate_label(good).is_ok(), "{good}");
        }
        for bad in [
            "",
            "Rig",
            "-rig",
            "rig-",
            "r--g",
            "1rig",
            "rig rig",
            &"r".repeat(49),
        ] {
            assert!(validate_label(bad).is_err(), "{bad}");
        }
        assert!(validate_host_account("dev@bgcar").is_ok());
        assert!(validate_host_account("dev@bgsrv-mac.local").is_ok());
        for bad in [
            "bgcar",
            "@bgcar",
            "dev@",
            "dev@-oProxyCommand",
            "de v@x",
            "dev@x;rm",
        ] {
            assert!(validate_host_account(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_changed_widening_does_not_match_the_fingerprint() {
        let base = host();
        let mut reordered = base.clone();
        reordered.home_reads = vec![".ssh".into()];
        assert_eq!(base.fingerprint(), reordered.fingerprint());
        let mutations: Vec<fn(&mut ReachWidening)> = vec![
            |w| w.executor.runner_device_id = "other".into(),
            |w| w.executor.executor_id = "bgsrv-mac".into(),
            |w| w.executor.device_id = "other".into(),
            |w| w.home_reads.push(".aws".into()),
            |w| w.lifted_logins.push("github".into()),
        ];
        for mutate in mutations {
            let mut changed = base.clone();
            mutate(&mut changed);
            assert_ne!(changed.fingerprint(), base.fingerprint(), "{changed:?}");
        }
    }

    #[test]
    fn widenings_merge_only_on_one_machine() {
        let tool = ReachWidening {
            executor: executor(),
            home_reads: vec![],
            lifted_logins: vec!["github".into()],
        };
        let merged = ReachWidening::union([&host(), &tool]).unwrap();
        assert_eq!(merged.home_reads, vec![".ssh".to_string()]);
        assert_eq!(merged.lifted_logins, vec!["github".to_string()]);
        let mut elsewhere = tool.clone();
        elsewhere.executor.executor_id = "bgsrv-mac".into();
        assert!(ReachWidening::union([&host(), &elsewhere]).is_none());
    }

    #[test]
    fn a_holder_covers_its_project_or_its_one_run() {
        let facts = HolderFacts {
            project_id: "sgpd".into(),
            run_id: "run-1".into(),
            thread_id: None,
            issue: None,
        };
        assert!(GrantHolder::Project {
            project_id: "sgpd".into()
        }
        .covers(&facts));
        assert!(!GrantHolder::Project {
            project_id: "cairn".into()
        }
        .covers(&facts));
        let once = GrantHolder::Run {
            project_id: "sgpd".into(),
            run_id: "run-1".into(),
        };
        assert!(once.covers(&facts));
        assert!(!once.covers(&HolderFacts {
            run_id: "run-2".into(),
            ..facts
        }));
    }

    #[test]
    fn an_issue_holder_covers_its_open_issue_under_its_granting_thread() {
        let run = |run_id: &str, issue: Option<HolderIssue>| HolderFacts {
            project_id: "cairn".into(),
            run_id: run_id.into(),
            thread_id: None,
            issue,
        };
        let open = |parent: Option<(&str, bool)>| HolderIssue {
            issue_id: "issue-9612".into(),
            resolved: false,
            parent_thread: parent.map(|(thread_id, active)| ParentThread {
                thread_id: thread_id.into(),
                active,
            }),
        };
        let operator = GrantHolder::Issue {
            project_id: "cairn".into(),
            issue_id: "issue-9612".into(),
            under_thread: None,
        };
        let delegated = GrantHolder::Issue {
            project_id: "cairn".into(),
            issue_id: "issue-9612".into(),
            under_thread: Some("storage".into()),
        };
        assert_eq!(operator.key(), "project:cairn/issue:issue-9612");
        for run_id in ["run-1", "run-2"] {
            assert!(operator.covers(&run(run_id, Some(open(None)))));
            assert!(delegated.covers(&run(run_id, Some(open(Some(("storage", true)))))));
        }
        let mut other = open(None);
        other.issue_id = "issue-1".into();
        assert!(!operator.covers(&run("run-1", Some(other))));
        assert!(!operator.covers(&run("run-1", None)));
        let mut resolved = open(Some(("storage", true)));
        resolved.resolved = true;
        assert!(!operator.covers(&run("run-1", Some(resolved.clone()))));
        assert!(!delegated.covers(&run("run-1", Some(resolved))));
        assert!(!delegated.covers(&run("run-1", Some(open(Some(("ui", true)))))));
        assert!(!delegated.covers(&run("run-1", Some(open(Some(("storage", false)))))));
        assert!(!delegated.covers(&run("run-1", Some(open(None)))));
        assert!(!operator.covers(&HolderFacts {
            project_id: "sgpd".into(),
            ..run("run-1", Some(open(None)))
        }));
    }

    #[test]
    fn the_card_says_the_lifetime_first_and_what_each_reach_opens() {
        let act = GrantAct {
            label: "sgpd-rig".into(),
            project_id: "p".into(),
            project_key: "sgpd".into(),
            lifetime: GrantLifetime::Always,
            holder: GrantHolder::Project {
                project_id: "p".into(),
            },
            machine: "local".into(),
            reach: vec![ResolvedReach {
                kind: ReachKind::Host,
                provider: SSH_PROVIDER.into(),
                account: "dev@bgcar".into(),
                tool: None,
                widening: host(),
            }],
            asker_node: "cairn://p/sgpd/100/1/builder".into(),
        };
        assert_eq!(act.headline(), "sgpd wants sgpd-rig");
        assert_eq!(
            act.lifetime_line(),
            "Always: every agent in sgpd may use this until you revoke it."
        );
        assert_eq!(
            act.reach_lines(),
            ["log in to `dev@bgcar` from local. This reads your `~/.ssh` (keys, config, known hosts), so commands can also reach any host those keys open."]
        );
        assert!(withheld_tool("gh").is_some());
        assert!(withheld_tool("aws").is_none());
    }
}
