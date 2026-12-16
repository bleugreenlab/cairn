//! Standing grants of reach (tenet 1531): an agent asks once for a named reach
//! (a host it logs in to, a signed-in tool), the operator accepts it with one
//! verified press, and the holder's runs use it by citing its label.
//!
//! The request freezes one [`GrantAct`] at filing: the label, the holder, the
//! lifetime, the executor the reach lives on, and every resolved
//! [`ResolvedReach`] with its [`ReachWidening`]. The card's text, the material
//! projection the press signs and the minted `authority_grants` rows all derive
//! from that one stored act, and nothing is resolved again at accept or mint.
//! A minted row binds its widening by [`ReachWidening::fingerprint`], so a row
//! whose stored widening no longer fingerprints to what was signed covers
//! nothing.

use serde::{Deserialize, Serialize};

use crate::authorization::{AuthorityPlace, CanonicalEncoder};
use crate::signed_in_tool::{SignedInTool, WITHHELD_FROM_FENCED_RUNS};

/// The provider a host login is granted under: `ExternalAccount{ssh, user@host}`.
pub const SSH_PROVIDER: &str = "ssh";
/// The home-relative directory a host grant lifts from the read denylist.
pub const SSH_HOME_READ: &str = ".ssh";
/// How long a label may be.
pub const MAX_LABEL_CHARS: usize = 48;
/// How many reaches one grant may name.
pub const MAX_REACHES: usize = 8;

const WIDENING_DOMAIN: &str = "cairn.grant.widening";
const WIDENING_ENCODING: u32 = 1;

/// A label is the operator-facing name of a grant (`sgpd-rig`): lowercase
/// letters, digits and single hyphens, starting with a letter.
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

/// A host login an agent names: `user@host`, as ssh takes it. The host may be
/// a name from the operator's ssh config.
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

/// The withheld login a tool name resolves to (`gh` is GitHub's).
pub fn withheld_tool(tool: &str) -> Option<&'static SignedInTool> {
    WITHHELD_FROM_FENCED_RUNS
        .iter()
        .copied()
        .find(|withheld| withheld.tool == tool || withheld.provider == tool)
}

/// The withheld login a provider names.
pub fn withheld_provider(provider: &str) -> Option<&'static SignedInTool> {
    WITHHELD_FROM_FENCED_RUNS
        .iter()
        .copied()
        .find(|withheld| withheld.provider == provider)
}

/// What one reach an agent asks for names, before Cairn resolves it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReachAsk {
    /// Log in to `account` (`user@host`) with the operator's ssh keys.
    Host { account: String },
    /// Use a signed-in tool (`gh`) as the account its login selects. An
    /// `account` the agent names must equal the one the executor observes.
    Tool {
        tool: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account: Option<String>,
    },
}

/// Whether the grant is for the whole project until revoked, or for the
/// asking run alone. Chosen at filing and signed with the rest of the act.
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

/// Whose runs may cite a grant. Matched against facts read from the citing
/// run's own job at use time, never against anything the run wrote.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "holder", rename_all = "snake_case", deny_unknown_fields)]
pub enum GrantHolder {
    /// Every run in the project, its sub-agent tasks included.
    Project { project_id: String },
    /// The one run that asked (a `once` grant).
    Run { project_id: String, run_id: String },
    /// Every run acting for one thread, its sub-agent tasks included. A run
    /// that acts for no thread is not inside it.
    Thread {
        project_id: String,
        thread_id: String,
    },
    /// Every run of one issue, across its re-runs and fresh nodes, while the
    /// issue is unresolved. Each act is still the acting run's own.
    ///
    /// `under_thread` is set when a thread delegated the grant out of its own
    /// authority: the issue is then inside the holder only while that thread
    /// is its nearest thread ancestor and is active, so moving the issue away
    /// or closing the thread ends the grant at its next check. An operator's
    /// standing approval sets none.
    Issue {
        project_id: String,
        issue_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        under_thread: Option<String>,
    },
}

impl GrantHolder {
    /// The key one live label is unique under.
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

    /// Whether a run with these facts is inside the holder.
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

/// The holder key of an issue: `project:{p}/issue:{id}`.
pub fn issue_holder_key(project_id: &str, issue_id: &str) -> String {
    format!("project:{project_id}/issue:{issue_id}")
}

/// The issue a run belongs to, read from storage when the run asks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HolderIssue {
    pub issue_id: String,
    /// Whether the issue is resolved (merged, closed or done).
    pub resolved: bool,
    /// The issue's nearest thread ancestor, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_thread: Option<ParentThread>,
}

/// An issue's nearest thread ancestor and whether that thread is active.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParentThread {
    pub thread_id: String,
    pub active: bool,
}

/// Who a citing run is, read from its own job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HolderFacts {
    pub project_id: String,
    pub run_id: String,
    /// The thread the run acts for, when it acts for one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    /// The issue the run belongs to, when it belongs to one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue: Option<HolderIssue>,
}

/// The machine a reach lives on, by the identities the runner's registry
/// gives it. Its display name is not part of the binding: anyone who renames
/// the executor controls it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GrantExecutor {
    pub runner_device_id: String,
    pub executor_id: String,
    pub device_id: String,
}

/// What a cited grant adds to a fenced run's own policy, frozen at filing.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReachWidening {
    pub executor: GrantExecutor,
    /// Directories under the executor account's home that come off the read
    /// denylist and are allowed for reads (never writes): `.ssh` for a host.
    #[serde(default)]
    pub home_reads: Vec<String>,
    /// Withheld logins this run holds, by provider: `github` for `gh`.
    #[serde(default)]
    pub lifted_logins: Vec<String>,
}

impl ReachWidening {
    /// The digest a minted row binds. Covers the executor, the reads and the
    /// lifted logins, each list in sorted order, so any change to what the
    /// widening opens is a new grant and a new card.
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

    /// The union of several widenings on one executor; `None` when they name
    /// different machines, which one run cannot satisfy.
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

/// The two kinds a grant can name in this version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReachKind {
    Host,
    Tool,
}

/// One reach as Cairn resolved it at filing.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResolvedReach {
    pub kind: ReachKind,
    /// `ssh`, or the signed-in tool's provider (`github`).
    pub provider: String,
    /// The host login (`dev@bgcar`), or the account the tool's local
    /// configuration selects on the executor, as the executor asserted it.
    pub account: String,
    /// The program, for a tool (`gh`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    pub widening: ReachWidening,
}

impl ResolvedReach {
    /// The place a minted row names.
    pub fn place(&self) -> AuthorityPlace {
        AuthorityPlace::ExternalAccount {
            provider: self.provider.clone(),
            account_id: self.account.clone(),
        }
    }

    /// What this reach opens, in the operator's words.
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

/// The frozen act of a `grant` request: everything the card shows, the press
/// signs and acceptance mints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GrantAct {
    pub label: String,
    pub project_id: String,
    pub project_key: String,
    pub lifetime: GrantLifetime,
    pub holder: GrantHolder,
    /// The executor's display name when the request was filed, for the card.
    pub machine: String,
    pub reach: Vec<ResolvedReach>,
    /// The node that asked, for provenance and a `once` holder's wording.
    pub asker_node: String,
}

impl GrantAct {
    /// The first line of the card: the lifetime, before anything else, since
    /// the press offers no other choice than accepting or declining it.
    pub fn lifetime_line(&self) -> String {
        match self.lifetime {
            GrantLifetime::Always => format!(
                "Always: every agent in {} may use this until you revoke it.",
                self.project_key
            ),
            GrantLifetime::Once => format!("Once: for this one run of {}.", self.asker_node),
        }
    }

    /// The card's title: `<project> wants <label>`.
    pub fn headline(&self) -> String {
        format!("{} wants {}", self.project_key, self.label)
    }

    /// What each reach opens, one sentence each.
    pub fn reach_lines(&self) -> Vec<String> {
        self.reach
            .iter()
            .map(|reach| reach.sentence(&self.machine))
            .collect()
    }

    /// Every reach's widening as one, on the one executor they share.
    pub fn widening(&self) -> Option<ReachWidening> {
        ReachWidening::union(self.reach.iter().map(|reach| &reach.widening))
    }

    /// The request's target identity: one label under one holder.
    pub fn target_identity(&self) -> String {
        format!("{}#{}", self.holder.key(), self.label)
    }

    /// The executor every reach lives on.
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

    /// Any change to what a widening opens changes its fingerprint; the order
    /// lists arrived in does not.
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
        // Any run of the issue: a re-run and a fresh node alike.
        for run_id in ["run-1", "run-2"] {
            assert!(operator.covers(&run(run_id, Some(open(None)))));
            assert!(delegated.covers(&run(run_id, Some(open(Some(("storage", true)))))));
        }
        // Not another issue, nor a run with no issue.
        let mut other = open(None);
        other.issue_id = "issue-1".into();
        assert!(!operator.covers(&run("run-1", Some(other))));
        assert!(!operator.covers(&run("run-1", None)));
        // Not once resolved.
        let mut resolved = open(Some(("storage", true)));
        resolved.resolved = true;
        assert!(!operator.covers(&run("run-1", Some(resolved.clone()))));
        assert!(!delegated.covers(&run("run-1", Some(resolved))));
        // A delegated grant: not once the issue moved or the thread closed.
        assert!(!delegated.covers(&run("run-1", Some(open(Some(("ui", true)))))));
        assert!(!delegated.covers(&run("run-1", Some(open(Some(("storage", false)))))));
        assert!(!delegated.covers(&run("run-1", Some(open(None)))));
        // Not in another project.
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
