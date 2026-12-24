use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use serde_json::Value;

use super::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use crate::runs::branch::CommitRefusal;
use cairn_common::requests::{
    FencedCommandAcceptance, RequestAcceptance, RequestAttemptOutcome, RequestKind,
    UpstreamContributionAct, UpstreamContributionOpen,
};

pub const REGISTERED_KINDS: &[&str] = &[
    "rebuild",
    "lift_drain",
    "fenced_command",
    "secret_slot",
    "upstream_contribution",
    "create_thread",
    "search_upgrade",
    "grant",
    "create_bucket",
    "settings_change",
];

use cairn_common::identity::VerificationLevel;

#[derive(Debug, Clone, Copy)]
pub struct KindDefinition {
    pub name: &'static str,
    pub actor: &'static str,
    pub dependency: &'static str,
    pub verification_floor: VerificationLevel,
}

pub const DEFINITIONS: &[KindDefinition] = &[
    KindDefinition {
        name: "rebuild",
        actor: "devops.rebuild",
        dependency: "the macOS rebuild consumer, which only a macOS runner registers",
        verification_floor: RequestKind::Rebuild.verification_floor(),
    },
    KindDefinition {
        name: "lift_drain",
        actor: "execution.fleet",
        dependency: "cairn/6383 execution-owned generation-attributed FleetConfig drain adapter",
        verification_floor: RequestKind::LiftDrain.verification_floor(),
    },
    KindDefinition {
        name: "fenced_command",
        actor: super::fenced_command::ACTOR,
        dependency:
            "the fenced_command consumer, which dispatches through the fleet's operator-act path",
        verification_floor: RequestKind::FencedCommand.verification_floor(),
    },
    KindDefinition {
        name: "secret_slot",
        actor: super::secret_slot::ACTOR,
        dependency: "the secret_slot component, which publishes the card and answers it by supply",
        verification_floor: RequestKind::SecretSlot.verification_floor(),
    },
    KindDefinition {
        name: "upstream_contribution",
        actor: super::upstream_contribution::ACTOR,
        dependency: "the upstream_contribution consumer, which adopts a fork PR's tip and fast-forwards its head branch on origin",
        verification_floor: RequestKind::UpstreamContribution.verification_floor(),
    },
    KindDefinition {
        name: "create_thread",
        actor: super::create_thread::ACTOR,
        dependency: "the create_thread consumer, which births the accepted thread",
        verification_floor: RequestKind::CreateThread.verification_floor(),
    },
    KindDefinition {
        name: "search_upgrade",
        actor: super::search_upgrade::ACTOR,
        dependency: "the search_upgrade consumer, which every runner registers and which rebuilds the search index in process",
        verification_floor: RequestKind::SearchUpgrade.verification_floor(),
    },
    KindDefinition {
        name: "grant",
        actor: super::grant::ACTOR,
        dependency: "the grant consumer, which every runner registers and which mints the labelled rows the request froze",
        verification_floor: RequestKind::Grant.verification_floor(),
    },
    KindDefinition {
        name: "create_bucket",
        actor: super::create_bucket::ACTOR,
        dependency: "the create_bucket consumer, which every runner registers and which inserts the accepted bucket",
        verification_floor: RequestKind::CreateBucket.verification_floor(),
    },
    KindDefinition {
        name: "settings_change",
        actor: "settings",
        dependency: "the settings section adapter for the proposed change",
        verification_floor: RequestKind::SettingsChange.verification_floor(),
    },
];

pub fn definition(kind: &str) -> Result<&'static KindDefinition, String> {
    DEFINITIONS
        .iter()
        .find(|entry| entry.name == kind)
        .ok_or_else(|| {
            format!(
                "Unknown operator request kind '{kind}'; registered kinds: {}",
                REGISTERED_KINDS.join(", ")
            )
        })
}

pub(crate) use cairn_common::requests::ActorFacts;

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ExecutorTarget {
    pub uri: String,
    pub executor_id: String,
    pub drain_key: String,
}

#[doc(hidden)]
pub struct ConsumerReport {
    pub outcome: RequestAttemptOutcome,
    pub document: Value,
    pub settled: bool,
    pub built_commit: Option<String>,
}

#[async_trait]
#[doc(hidden)]
pub trait RequestConsumer: Send + Sync {
    fn kind(&self) -> &'static str;
    fn actor(&self) -> &'static str;
    // WHY: Hold this gate across claim and dispatch so recovery cannot reconcile a claim whose effect is still in flight.
    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        None
    }
    async fn availability(&self, orch: &Orchestrator) -> Result<(), String>;
    fn progress(&self, _orch: &Orchestrator) -> Option<String> {
        None
    }
    async fn facts(
        &self,
        orch: &Orchestrator,
        request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String>;
    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String>;
    async fn contains_commits(
        &self,
        orch: &Orchestrator,
        candidate: &str,
        required: &[String],
    ) -> Result<(), String>;
    async fn resolve_commit(
        &self,
        _orch: &Orchestrator,
        _revision: &str,
    ) -> Result<String, CommitRefusal> {
        Err(CommitRefusal::Unresolvable(format!(
            "{} takes no commits",
            self.kind()
        )))
    }
    async fn executor_target(
        &self,
        orch: &Orchestrator,
        uri: &str,
    ) -> Result<ExecutorTarget, String>;
    async fn verify_report(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String>;
    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String>;
    async fn cancel(
        &self,
        _orch: &Orchestrator,
        _context: &AcceptedRequestContext,
        _operator: &cairn_common::identity::PrincipalRef,
    ) -> Result<(), String> {
        Err(format!("{} has no bounded cancel", self.kind()))
    }
    async fn proceed(
        &self,
        _orch: &Orchestrator,
        _context: &AcceptedRequestContext,
        _operator: &cairn_common::identity::PrincipalRef,
    ) -> Result<(), String> {
        Err(format!("{} has no wait to end", self.kind()))
    }
}

#[derive(Default)]
pub struct RequestRegistry {
    adapters: RwLock<BTreeMap<&'static str, Arc<dyn RequestConsumer>>>,
    carry_gate: tokio::sync::Mutex<()>,
}

impl RequestRegistry {
    pub(crate) fn carry_gate(&self) -> &tokio::sync::Mutex<()> {
        &self.carry_gate
    }

    #[doc(hidden)]
    pub fn register(&self, adapter: Arc<dyn RequestConsumer>) -> Result<(), String> {
        let entry = definition(adapter.kind())?;
        if entry.actor != adapter.actor() {
            return Err(format!(
                "{} is registered to actor {}, not {}",
                entry.name,
                entry.actor,
                adapter.actor()
            ));
        }
        let mut adapters = self
            .adapters
            .write()
            .map_err(|_| "Operator request registry is unavailable")?;
        if adapters.contains_key(entry.name) {
            return Err(format!("{} already has a registered consumer", entry.name));
        }
        adapters.insert(entry.name, adapter);
        Ok(())
    }

    pub(crate) fn consumer(&self, kind: &str) -> Result<Arc<dyn RequestConsumer>, String> {
        let entry = definition(kind)?;
        self.adapters
            .read()
            .map_err(|_| "Operator request registry is unavailable")?
            .get(entry.name)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "{} is UNAVAILABLE: requires {}",
                    entry.name, entry.dependency
                )
            })
    }

    pub fn unavailable_reason(&self, kind: &str) -> Option<String> {
        self.consumer(kind).err()
    }
}

pub(crate) fn act_digest(
    kind: RequestKind,
    target: Option<&str>,
    fenced: Option<&FencedCommandAcceptance>,
    contribution: Option<&UpstreamContributionAct>,
    open: Option<&UpstreamContributionOpen>,
) -> cairn_common::authorization::ActDigest {
    if kind == RequestKind::SettingsChange {
        return cairn_common::requests::settings_draft_digest(target.unwrap_or(""));
    }
    cairn_common::authorization::ActDigest::of(kind.as_str(), |encoder| {
        encoder.field("target", target.unwrap_or(""));
        if let Some(open) = open {
            let UpstreamContributionOpen {
                upstream_full_name,
                base_ref,
                base_sha,
                origin_repository,
                head_branch,
                head_sha,
                head_tree,
                fork_ref_before,
                title,
                title_sha256,
                draft,
                github_account_id,
                github_login: _,
                review_verdict_uri,
                check_observations,
                contribution_check_observations,
                authorship,
                stack,
            } = open;
            encoder.field("contribution_act", "open");
            encoder.field("upstream_full_name", upstream_full_name);
            encoder.field("base_ref", base_ref);
            encoder.field("base_sha", base_sha);
            encoder.field("origin_repository", origin_repository);
            encoder.field("head_branch", head_branch);
            encoder.field("head_sha", head_sha);
            encoder.field("head_tree", head_tree);
            match fork_ref_before {
                Some(before) => encoder.field("fork_ref_before", before),
                None => encoder.field("fork_ref_absent", ""),
            }
            encoder.field("title", title);
            encoder.field("title_sha256", title_sha256);
            encoder.field("draft", if *draft { "true" } else { "false" });
            encoder.field("github_account_id", &github_account_id.to_string());
            encoder.field("review_verdict_uri", review_verdict_uri);
            encoder.sequence("check_observations", check_observations);
            if !contribution_check_observations.is_empty() {
                let observations: Vec<_> = contribution_check_observations
                    .iter()
                    .map(|entry| {
                        serde_json::to_string(&entry).expect("serializable check evidence")
                    })
                    .collect();
                encoder.sequence("contribution_check_observations", &observations);
            }
            encoder.field("body_sha256", &authorship.body_sha256);
            let segments: Vec<String> = authorship
                .segments
                .iter()
                .map(|segment| serde_json::to_string(segment).unwrap_or_default())
                .collect();
            encoder.sequence("body_segments", &segments);
            if let Some(stack) = stack {
                encoder.field(
                    "stack",
                    &serde_json::to_string(stack).expect("serializable stack binding"),
                );
            }
        }
        if let Some(act) = contribution {
            let UpstreamContributionAct {
                act,
                upstream_full_name,
                pr_number,
                origin_repository,
                head_ref,
                expected_old,
                new_head,
                new_tree,
                refspec,
                prior_branch_head,
                title,
                body,
                in_reply_to,
                thread_root,
                github_account_id,
            } = act;
            encoder.field("contribution_act", act.as_str());
            encoder.field("upstream_full_name", upstream_full_name);
            encoder.field("pr_number", &pr_number.to_string());
            encoder.field("origin_repository", origin_repository);
            encoder.field("head_ref", head_ref);
            encoder.field("expected_old", expected_old);
            encoder.field("new_head", new_head.as_deref().unwrap_or(""));
            encoder.field("new_tree", new_tree.as_deref().unwrap_or(""));
            encoder.field("refspec", refspec.as_deref().unwrap_or(""));
            encoder.field(
                "prior_branch_head",
                prior_branch_head.as_deref().unwrap_or(""),
            );
            if let Some(title) = title {
                encoder.field("title", title);
            }
            if let Some(body) = body {
                encoder.field("body_sha256", &body.body_sha256);
                let segments: Vec<String> = body
                    .segments
                    .iter()
                    .map(|segment| serde_json::to_string(segment).unwrap_or_default())
                    .collect();
                encoder.sequence("body_segments", &segments);
            }
            if let Some(reply) = in_reply_to {
                encoder.field("in_reply_to", &reply.key());
            }
            if let Some(root) = thread_root {
                encoder.field("thread_root", &root.to_string());
            }
            if let Some(account) = github_account_id {
                encoder.field("github_account_id", &account.to_string());
            }
        }
        if let Some(fenced) = fenced {
            let (act, witness) = (&fenced.act, &fenced.witness);
            encoder.field("executor_id", &act.executor_id);
            encoder.field("device_id", &act.device_id);
            encoder.field("project_id", &act.project_id);
            encoder.field("branch", &act.branch);
            encoder.field("commit", &act.commit);
            encoder.field("cwd", &act.cwd);
            encoder.field("command", &act.command);
            encoder.field("timeout_ms", &act.timeout_ms.to_string());
            encoder.field("node", &act.node);
            encoder.field(
                "connection_generation",
                &witness.connection_generation.to_string(),
            );
            encoder.field("executor_build_id", &witness.executor_build_id);
            encoder.field("boot_generation", &witness.boot_generation);
            encoder.field("floor_fingerprint", &witness.floor_fingerprint);
            encoder.field(
                "floor_measured_at_unix_ms",
                &witness.floor_measured_at_unix_ms.to_string(),
            );
            encoder.field("scratch_head", fenced.scratch_head.as_deref().unwrap_or(""));
            if let Some(declared) = &act.declaration {
                encoder.field(
                    "declaration",
                    &serde_json::to_string(declared).unwrap_or_default(),
                );
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contribution() -> UpstreamContributionAct {
        UpstreamContributionAct {
            act: cairn_common::requests::ContributionAct::Update,
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            origin_repository: "bleugreen/omlx".into(),
            head_ref: "refs/heads/perf/x".into(),
            expected_old: "a".repeat(40),
            new_head: Some("b".repeat(40)),
            new_tree: Some("c".repeat(40)),
            refspec: Some(format!("{}:refs/heads/perf/x", "b".repeat(40))),
            prior_branch_head: Some("d".repeat(40)),
            title: None,
            body: None,
            in_reply_to: None,
            thread_root: None,
            github_account_id: None,
        }
    }

    #[test]
    fn each_follow_up_field_binds_its_own_digest() {
        use cairn_common::requests::{
            ContributionAct, ContributionAuthorship, ReplyKind, ReplyTarget,
        };
        let kind = RequestKind::UpstreamContribution;
        let digest =
            |act: &UpstreamContributionAct| act_digest(kind, Some("t"), None, Some(act), None);
        let mut comment = contribution();
        comment.act = ContributionAct::Comment;
        comment.new_head = None;
        comment.new_tree = None;
        comment.refspec = None;
        comment.prior_branch_head = None;
        comment.body = Some(ContributionAuthorship {
            body_sha256: "1".repeat(64),
            segments: vec![segment(
                cairn_common::requests::SegmentPart::AgentPart,
                None,
            )],
        });
        comment.in_reply_to = Some(ReplyTarget {
            kind: ReplyKind::ReviewComment,
            id: 7,
        });
        comment.thread_root = Some(5);
        comment.github_account_id = Some(42);
        let mutations: Vec<fn(&mut UpstreamContributionAct)> = vec![
            |a| a.title = Some("Retitled".into()),
            |a| a.body.as_mut().unwrap().body_sha256 = "2".repeat(64),
            |a| a.body.as_mut().unwrap().segments[0].sha256 = "3".repeat(64),
            |a| a.in_reply_to.as_mut().unwrap().id = 8,
            |a| a.in_reply_to.as_mut().unwrap().kind = ReplyKind::IssueComment,
            |a| a.thread_root = Some(6),
            |a| a.github_account_id = Some(43),
            |a| a.body = None,
        ];
        for mutate in mutations {
            let mut changed = comment.clone();
            mutate(&mut changed);
            assert_ne!(digest(&changed), digest(&comment), "{changed:?}");
        }
    }

    #[test]
    fn the_contribution_digest_binds_every_field() {
        let kind = RequestKind::UpstreamContribution;
        let base = contribution();
        let digest =
            |act: &UpstreamContributionAct| act_digest(kind, Some("t"), None, Some(act), None);
        let mutations: Vec<fn(&mut UpstreamContributionAct)> = vec![
            |a| a.act = cairn_common::requests::ContributionAct::Adopt,
            |a| a.upstream_full_name = "other/omlx".into(),
            |a| a.pr_number = 5781,
            |a| a.origin_repository = "other/fork".into(),
            |a| a.head_ref = "refs/heads/perf/y".into(),
            |a| a.expected_old = "e".repeat(40),
            |a| a.new_head = Some("e".repeat(40)),
            |a| a.new_tree = Some("e".repeat(40)),
            |a| a.refspec = Some("+x:refs/heads/perf/x".into()),
            |a| a.prior_branch_head = None,
        ];
        let UpstreamContributionAct { .. } = base.clone();
        assert_eq!(mutations.len(), 10);
        for mutate in mutations {
            let mut changed = base.clone();
            mutate(&mut changed);
            assert_ne!(digest(&changed), digest(&base), "{changed:?}");
        }
        assert_ne!(
            digest(&base),
            act_digest(kind, Some("t"), None, None, None),
            "an acceptance without its act binds nothing it could push"
        );
        assert_eq!(
            act_digest(RequestKind::Rebuild, None, None, None, None),
            act_digest(RequestKind::Rebuild, None, None, None, None)
        );
    }

    fn segment(
        part: cairn_common::requests::SegmentPart,
        author: Option<cairn_common::requests::SegmentAuthor>,
    ) -> cairn_common::requests::BodySegment {
        cairn_common::requests::BodySegment {
            part,
            sha256: "1".repeat(64),
            author,
        }
    }

    fn open() -> UpstreamContributionOpen {
        use cairn_common::requests::{SegmentAuthor, SegmentPart};
        UpstreamContributionOpen {
            upstream_full_name: "jundot/omlx".into(),
            base_ref: "main".into(),
            base_sha: "a".repeat(40),
            origin_repository: "bleugreen/omlx".into(),
            head_branch: "cairn/12-prefill".into(),
            head_sha: "b".repeat(40),
            head_tree: "c".repeat(40),
            fork_ref_before: Some("d".repeat(40)),
            title: "Prefill".into(),
            title_sha256: "2".repeat(64),
            draft: false,
            github_account_id: 42,
            github_login: "bleugreen".into(),
            review_verdict_uri: "cairn://p/omlx/3/1/reviewer/verdict".into(),
            check_observations: vec!["7".into()],
            contribution_check_observations: [("lint".into(), Some("9".into()))].into(),
            authorship: cairn_common::requests::ContributionAuthorship {
                body_sha256: "3".repeat(64),
                segments: vec![
                    segment(
                        SegmentPart::AgentPart,
                        Some(SegmentAuthor::Contribution { id: "c1".into() }),
                    ),
                    segment(
                        SegmentPart::Field {
                            name: "tldr".into(),
                            required: true,
                        },
                        Some(SegmentAuthor::Supply {
                            event_id: "s1".into(),
                        }),
                    ),
                ],
            },
            stack: None,
        }
    }

    #[test]
    fn the_open_digest_binds_every_field_but_the_login() {
        use cairn_common::requests::{SegmentAuthor, SegmentPart};
        let kind = RequestKind::UpstreamContribution;
        let base = open();
        let digest =
            |act: &UpstreamContributionOpen| act_digest(kind, Some("t"), None, None, Some(act));
        let mutations: Vec<fn(&mut UpstreamContributionOpen)> = vec![
            |o| o.upstream_full_name = "other/omlx".into(),
            |o| o.base_ref = "dev".into(),
            |o| o.base_sha = "e".repeat(40),
            |o| o.origin_repository = "other/fork".into(),
            |o| o.head_branch = "cairn/13-other".into(),
            |o| o.head_sha = "e".repeat(40),
            |o| o.head_tree = "e".repeat(40),
            |o| o.fork_ref_before = None,
            |o| o.title = "Other".into(),
            |o| o.title_sha256 = "4".repeat(64),
            |o| o.draft = true,
            |o| o.github_account_id = 43,
            |o| o.review_verdict_uri = "cairn://p/omlx/3/1/reviewer/verdict?v=2".into(),
            |o| o.check_observations.push("8".into()),
            |o| {
                o.contribution_check_observations
                    .insert("lint".into(), Some("10".into()));
            },
            |o| o.authorship.body_sha256 = "5".repeat(64),
            |o| o.authorship.segments[1].sha256 = "6".repeat(64),
            |o| {
                o.authorship.segments[1].part = SegmentPart::Field {
                    name: "tldr".into(),
                    required: false,
                }
            },
            |o| {
                o.authorship.segments[1].author =
                    Some(SegmentAuthor::Contribution { id: "s1".into() })
            },
            |o| o.authorship.segments[0].author = None,
            |o| o.authorship.segments.pop().map(drop).unwrap_or(()),
            |o| {
                o.stack = Some(cairn_common::requests::StackBinding {
                    depends_on: 12,
                    dependency_head: "f".repeat(40),
                    review_last: 2,
                    choice: Some(cairn_common::requests::StackChoice::Stack),
                    evidence: cairn_common::requests::DependencyEvidence::Conflict,
                    standing: cairn_common::requests::DependencyStanding::Open,
                })
            },
        ];
        let UpstreamContributionOpen { .. } = base.clone();
        assert_eq!(mutations.len(), 22);
        for mutate in mutations {
            let mut changed = base.clone();
            mutate(&mut changed);
            assert_ne!(digest(&changed), digest(&base), "{changed:?}");
        }
        let mut relabelled = base.clone();
        relabelled.github_login = "renamed".into();
        assert_eq!(digest(&relabelled), digest(&base));
        assert_ne!(
            digest(&base),
            act_digest(kind, Some("t"), None, None, None),
            "an acceptance without its open act binds nothing it could open"
        );
    }

    #[test]
    fn earlier_acceptances_keep_their_bytes() {
        let update = serde_json::to_value(contribution()).unwrap();
        assert!(update.get("upstreamContributionOpen").is_none());
        let facts = cairn_common::requests::ActorFacts {
            document: serde_json::json!({}),
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
            upstream_contribution: Some(contribution()),
            upstream_contribution_open: None,
        };
        let encoded = serde_json::to_string(&facts).unwrap();
        assert!(!encoded.contains("upstreamContributionOpen"), "{encoded}");
        let reread: cairn_common::requests::ActorFacts = serde_json::from_str(&encoded).unwrap();
        assert_eq!(serde_json::to_string(&reread).unwrap(), encoded);
        assert_eq!(
            act_digest(
                RequestKind::UpstreamContribution,
                Some("t"),
                None,
                Some(&contribution()),
                None
            )
            .unsalted_hex(),
            UPDATE_DIGEST
        );
    }

    const UPDATE_DIGEST: &str = "d3ccfce667fc58faba99ea79020041b68217ac8c004ee75974aff7649f0f1855";

    #[test]
    fn unknown_kind_names_the_closed_registry() {
        let error = definition("shell").unwrap_err();
        for name in REGISTERED_KINDS {
            assert!(error.contains(name));
        }
    }
}
