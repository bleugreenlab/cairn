//! Landing readiness: one dry run of the landing validation a merge would run,
//! so a surface never offers a merge that landing would refuse.
//!
//! Readiness is a list of named refusal sources ([`RefusalSource`]), each
//! judged by the same predicate the merge path uses for it. The dry run reads;
//! it never publishes held commits, journals a merge attempt, takes a store
//! lock, or launches a check.

use super::merge::{
    enforce_human_base_merge_policy, load_stored_base_merge_policy, resolve_project_default_branch,
    unsettled_approval_refusal, BaseMergeGate,
};
use cairn_core::execution::checks_status::{
    landing_check_read, lane_existence, LandingCheckRead, LaneExistence, NodeCheckState,
    NodeCheckStatus, WaveCadence,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::context::resolve_merge_mr_context_for_job;
use cairn_core::merge_requests::helpers::read_main_checkout_for_default_merge;
use cairn_core::models::{MergeableState, PrState};
use cairn_core::runs::batches::held::{blocking_rows, PrBarrier};
use cairn_db::models::HumanBaseMergePolicyReadState;
use std::path::Path;

/// Whether landing would accept a merge right now.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LandingReadiness {
    pub mergeable: bool,
    /// Why landing would refuse right now; empty exactly when `mergeable`.
    pub refusals: Vec<String>,
    /// What landing still does itself at merge time that may refuse then: gate
    /// checks with no verdict at this head, the human approval ceremony.
    pub notes: Vec<String>,
    /// GitHub has not computed the open pull request's mergeability yet
    /// (normal for about a minute after a push or a base advance). A reader
    /// asks again until it settles; each ask re-reads the projection, which
    /// re-polls GitHub.
    pub settling: bool,
    /// The pull request this answer judged, so a reader holding it can tell
    /// which `db-change` frames (naming a job, a project, or a source branch)
    /// can have moved it.
    pub scope: Option<ReadinessScope>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadinessScope {
    pub job_id: String,
    pub project_id: String,
    pub source_branch: String,
}

/// Every gate landing applies, in the order the dry run reports them. A new
/// landing precondition is a new source here, judged by the predicate the
/// merge path itself uses. A branch preview is never one: it is evidence on
/// the PR card and gates nothing (`docs/previews.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalSource {
    /// The pull request is open and not a draft.
    PullRequest,
    /// The source branch holds no commit the pull request does not carry.
    HeldCommits,
    /// The provably-human base-merge policy can be read and admits the merge.
    BaseMergePolicy,
    /// A default-branch landing needs a clean project checkout.
    MainCheckout,
    /// The change merges cleanly onto its base.
    Conflicts,
    /// No gate check has a real failure at this head.
    GateChecks,
}

const SOURCES: [RefusalSource; 6] = [
    RefusalSource::PullRequest,
    RefusalSource::HeldCommits,
    RefusalSource::BaseMergePolicy,
    RefusalSource::MainCheckout,
    RefusalSource::Conflicts,
    RefusalSource::GateChecks,
];

#[derive(Debug, Clone, PartialEq, Eq)]
enum Finding {
    Refuses(String),
    Notes(String),
}

/// What the pull request projection says about the change.
#[derive(Debug, Clone)]
struct PullRequestFacts {
    state: PrState,
    is_draft: bool,
    mergeable: MergeableState,
    /// Why `mergeable` is UNKNOWN, when Cairn rather than GitHub is the one
    /// that could not judge it.
    unknown_reason: Option<String>,
}

/// Everything landing would judge, read without moving anything.
#[derive(Debug, Clone)]
struct LandingFacts {
    /// `refuse_merge` of the source branch's held-commit barrier, read rather
    /// than drained.
    held: Result<(), String>,
    base_gate: BaseMergeGate,
    /// The earlier approved merge still being reconciled, when the base gate
    /// requires approval.
    unsettled_approval: Result<Option<String>, String>,
    /// The checkout gate read without healing, when the merge lands on the
    /// default branch: a refusal, or a note for a stale index the merge heals.
    main_checkout: Option<Result<Option<String>, String>>,
    /// The current base-conflict diagnostic for the source head.
    base_conflict: Option<String>,
    /// The node's check lanes; `None` when the ledger could not be read.
    checks: Option<Vec<NodeCheckStatus>>,
    /// The source branch's head, which the approval ceremony judges checks at.
    head: Option<String>,
}

#[derive(Debug, Clone)]
struct ReadinessInputs {
    pull_request: PullRequestFacts,
    /// `None` when the pull request is not open: nothing would land.
    landing: Option<LandingFacts>,
}

fn assess(inputs: &ReadinessInputs) -> LandingReadiness {
    let mut refusals = Vec::new();
    let mut notes = Vec::new();
    for source in SOURCES {
        for finding in findings(source, inputs) {
            match finding {
                Finding::Refuses(refusal) => refusals.push(refusal),
                Finding::Notes(note) => notes.push(note),
            }
        }
    }
    LandingReadiness {
        mergeable: refusals.is_empty(),
        refusals,
        notes,
        settling: inputs.landing.is_some()
            && inputs.pull_request.mergeable == MergeableState::Unknown,
        scope: None,
    }
}

fn findings(source: RefusalSource, inputs: &ReadinessInputs) -> Vec<Finding> {
    let pull_request = &inputs.pull_request;
    if source == RefusalSource::PullRequest {
        return pull_request_findings(pull_request);
    }
    let Some(landing) = &inputs.landing else {
        return Vec::new();
    };
    match source {
        RefusalSource::PullRequest => unreachable!("judged above"),
        RefusalSource::HeldCommits => landing
            .held
            .clone()
            .err()
            .map(Finding::Refuses)
            .into_iter()
            .collect(),
        RefusalSource::BaseMergePolicy => base_policy_findings(landing),
        RefusalSource::MainCheckout => match &landing.main_checkout {
            Some(Err(refusal)) => vec![Finding::Refuses(refusal.clone())],
            Some(Ok(Some(note))) => vec![Finding::Notes(note.clone())],
            Some(Ok(None)) | None => Vec::new(),
        },
        RefusalSource::Conflicts => conflict_findings(pull_request, landing),
        RefusalSource::GateChecks => gate_check_findings(
            landing.checks.as_deref(),
            requires_approval(&landing.base_gate).then_some(landing.head.as_deref()),
        ),
    }
}

fn pull_request_findings(pull_request: &PullRequestFacts) -> Vec<Finding> {
    let refusal = match pull_request.state {
        PrState::Open if pull_request.is_draft => "This pull request is a draft",
        PrState::Open => return Vec::new(),
        PrState::Merged => "This pull request is already merged",
        PrState::Closed => "This pull request is closed",
        PrState::Unpublished => "No pull request is open for this change yet",
    };
    vec![Finding::Refuses(refusal.to_string())]
}

fn requires_approval(gate: &BaseMergeGate) -> bool {
    matches!(gate, BaseMergeGate::RequiresHumanApproval { .. })
}

fn base_policy_findings(landing: &LandingFacts) -> Vec<Finding> {
    match &landing.base_gate {
        BaseMergeGate::Unavailable(refusal) => vec![Finding::Refuses(refusal.clone())],
        BaseMergeGate::RequiresHumanApproval { .. } => {
            let mut findings = vec![Finding::Notes(
                "Merging into the base branch asks the selected approval phone first".to_string(),
            )];
            match &landing.unsettled_approval {
                Ok(None) => {}
                Ok(Some(previous)) => {
                    findings.push(Finding::Refuses(unsettled_approval_refusal(previous)))
                }
                Err(error) => findings.push(Finding::Refuses(format!(
                    "Refusing to merge: whether an earlier approved merge is still being \
                     reconciled could not be read ({error})."
                ))),
            }
            findings
        }
        BaseMergeGate::NotApplicable | BaseMergeGate::Disabled => Vec::new(),
    }
}

/// The projection's mergeability already folds GitHub's bit and the store's
/// conflict probe together (`refresh::published_mergeable`); UNKNOWN is held to
/// the same bar as CONFLICTING, as every merge surface has.
fn conflict_findings(pull_request: &PullRequestFacts, landing: &LandingFacts) -> Vec<Finding> {
    let mut findings = Vec::new();
    match pull_request.mergeable {
        MergeableState::Mergeable => {}
        MergeableState::Conflicting => findings.push(Finding::Refuses(
            "This branch has conflicts that must be resolved".to_string(),
        )),
        MergeableState::Unknown => {
            findings.push(Finding::Refuses(match &pull_request.unknown_reason {
                Some(reason) => {
                    format!("Whether this branch merges cleanly is not known yet: {reason}")
                }
                None => "Whether this branch merges cleanly is not known yet".to_string(),
            }))
        }
    }
    if let Some(diagnostic) = &landing.base_conflict {
        findings.push(Finding::Refuses(format!(
            "This branch conflicts with its base: {diagnostic}"
        )));
    }
    findings
}

/// What one gate lane says about landing at the current head.
enum GateLane {
    /// Passed at this head, or does not apply to it.
    Clear,
    /// A real failure: a red verdict, not a run that ended without one.
    Failed,
    /// Passed only at an earlier head of this branch.
    PassedEarlier,
    /// No verdict at this head, and why.
    NoVerdict(String),
}

fn gate_lane(lane: &NodeCheckStatus) -> GateLane {
    match lane_existence(lane, WaveCadence::default()) {
        None => GateLane::Clear,
        Some(LaneExistence::Complete) if lane.state == NodeCheckState::Failed => GateLane::Failed,
        Some(LaneExistence::Complete) if lane.verified_on.is_some() => GateLane::PassedEarlier,
        Some(LaneExistence::Complete) => GateLane::Clear,
        Some(existence) => GateLane::NoVerdict(existence.describe()),
    }
}

/// Why each gate lane does not clear a submitted head: a red verdict, a pass
/// only at an earlier head, or no verdict yet. An agent lands a
/// submission-gated change only once every gate lane passed at the head it
/// submitted, so all three refuse there, where readiness only notes the last
/// two.
pub(super) fn submitted_gate_refusals(lanes: &[NodeCheckStatus], head: &str) -> Vec<String> {
    let head = &head[..head.len().min(12)];
    lanes
        .iter()
        .filter(|lane| lane.policy == "gate")
        .filter_map(|lane| {
            let name = &lane.name;
            match gate_lane(lane) {
                GateLane::Clear => None,
                GateLane::Failed => Some(format!("gate check '{name}' failed at {head}")),
                GateLane::PassedEarlier => Some(format!(
                    "gate check '{name}' passed only at an earlier head, not at {head}"
                )),
                GateLane::NoVerdict(why) => Some(format!(
                    "gate check '{name}' has no verdict at {head} ({why})"
                )),
            }
        })
        .collect()
}

/// The gate lanes' findings. A red verdict refuses: landing's combined-tree
/// gate reuses the verdicts recorded for a tree, so when the landed tree is the
/// head's tree the failure is the one landing would meet. A lane with no
/// verdict is only a note, because landing runs it at merge. When the base gate
/// requires approval (`approval_head` is `Some`), the ceremony asks the phone
/// only once every gate lane passed on the head, so its own judgement
/// ([`super::human_approval::gate_checks`]) refuses too.
fn gate_check_findings(
    checks: Option<&[NodeCheckStatus]>,
    approval_head: Option<Option<&str>>,
) -> Vec<Finding> {
    let mut findings = Vec::new();
    match checks {
        None => findings.push(Finding::Notes(
            "The check ledger could not be read; landing runs the gate checks at merge".to_string(),
        )),
        Some(lanes) => {
            for lane in lanes.iter().filter(|lane| lane.policy == "gate") {
                let name = &lane.name;
                findings.extend(match gate_lane(lane) {
                    GateLane::Clear => None,
                    GateLane::Failed => Some(Finding::Refuses(match &lane.verified_on {
                        None => format!("Gate check '{name}' failed at this head"),
                        Some(earlier) => format!(
                            "Gate check '{name}' failed at {}, an earlier head of this branch",
                            short(&earlier.head)
                        ),
                    })),
                    GateLane::PassedEarlier => Some(Finding::Notes(format!(
                        "Gate check '{name}' passed only at an earlier head; landing runs it at \
                         merge"
                    ))),
                    GateLane::NoVerdict(why) => Some(Finding::Notes(format!(
                        "Gate check '{name}' has no verdict at this head ({why}); landing runs \
                         it at merge"
                    ))),
                });
            }
        }
    }
    let Some(head) = approval_head else {
        return findings;
    };
    if findings
        .iter()
        .any(|finding| matches!(finding, Finding::Refuses(_)))
    {
        return findings;
    }
    let blocking = match head {
        Some(head) => super::human_approval::gate_checks(checks, head).blocking,
        None => Some("the source branch head could not be read".to_string()),
    };
    if let Some(blocking) = blocking {
        findings.push(Finding::Refuses(format!(
            "The approval phone is asked only once every gate check has passed: {blocking}"
        )));
    }
    findings
}

fn short(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

/// Dry-run landing validation for the pull request `job_id` owns: whether
/// [`super::merge_pr_for_job`] would refuse right now, and why.
///
/// Each refusal source is judged by the merge path's own predicate: the merge
/// request context and pull request projection, the held-commit barrier's
/// `refuse_merge` (over the held rows as they stand, since the dry run never
/// drains them), the base-merge policy gate and its unsettled-approval guard,
/// the default-branch checkout assertion, the store's conflict verdicts, and
/// the node's gate check lanes. Gate lanes are judged at the current head:
/// landing's combined-tree gate (`verify_review_tree`) keys its verdicts by
/// tree, so it reuses these verdicts when the landed tree is the head's tree
/// and runs any lane that has none.
///
/// It reads only: no held commit is published, no merge attempt journaled, no
/// store lock held, no check launched, and the project checkout is classified
/// but never repaired (the merge heals a stale index). The checkout read shells
/// out to git, so it runs on the blocking pool, overlapping the database and
/// store reads rather than holding an async worker. The source and base
/// coordinates are resolved once for the conflict diagnostic, the gate lanes
/// and the approval head together ([`landing_check_read`]).
pub async fn landing_readiness(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<LandingReadiness, String> {
    let db = cairn_core::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let merge_context = resolve_merge_mr_context_for_job(&db, job_id).await?;
    let scope = ReadinessScope {
        job_id: job_id.to_string(),
        project_id: merge_context.project_id.clone(),
        source_branch: merge_context.source_branch.clone(),
    };
    let snapshot = super::refresh::pr_snapshot_for_job(orch, job_id, None).await?;
    let pull_request = PullRequestFacts {
        state: snapshot.cache.state.clone(),
        is_draft: snapshot.cache.is_draft,
        mergeable: snapshot.cache.mergeable.clone(),
        unknown_reason: snapshot.mergeability_unknown_reason(),
    };
    if pull_request.state != PrState::Open {
        return Ok(LandingReadiness {
            scope: Some(scope),
            ..assess(&ReadinessInputs {
                pull_request,
                landing: None,
            })
        });
    }

    let (project_id, source) = (&merge_context.project_id, &merge_context.source_branch);
    let held = PrBarrier {
        notes: Vec::new(),
        still_held: blocking_rows(&orch.db.local, project_id, source).await,
    }
    .refuse_merge();

    let repo_path = &merge_context.mr.repo_path;
    let resolved_default =
        resolve_project_default_branch(orch, project_id, &merge_context.default_branch).await?;
    let crosses_base = merge_context.target_branch == resolved_default;
    let main_checkout = crosses_base.then(|| {
        let git = orch.services.git.clone();
        let (repo_path, resolved_default) = (repo_path.to_string(), resolved_default.clone());
        tokio::task::spawn_blocking(move || {
            read_main_checkout_for_default_merge(&*git, &repo_path, &resolved_default)
        })
    });
    let base_gate = match load_stored_base_merge_policy(&db, project_id).await {
        Ok(stored) => enforce_human_base_merge_policy(
            &HumanBaseMergePolicyReadState::from_stored(&stored),
            crosses_base,
        ),
        Err(refusal) => BaseMergeGate::Unavailable(refusal),
    };
    let unsettled_approval = if requires_approval(&base_gate) {
        super::human_approval::unsettled_attempt_for(&db, &merge_context.mr.mr_id).await
    } else {
        Ok(None)
    };
    let LandingCheckRead {
        statuses: checks,
        base_conflict,
        head: resolved_head,
    } = landing_check_read(orch, job_id).await;
    let head = if requires_approval(&base_gate) {
        match resolved_head {
            Some((branch, head)) if branch == *source => Some(head),
            _ => {
                let store = cairn_core::internal::jj::project_store_dir(
                    &orch.config_dir,
                    Path::new(repo_path),
                );
                cairn_vcs::resolve_coordinate(&store, source).await.ok()
            }
        }
    } else {
        None
    };
    let main_checkout = match main_checkout {
        None => None,
        Some(read) => Some(read.await.unwrap_or_else(|error| {
            Err(format!(
                "Refusing to merge: the project checkout's status could not be read ({error})."
            ))
        })),
    };

    Ok(LandingReadiness {
        scope: Some(scope),
        ..assess(&ReadinessInputs {
            pull_request,
            landing: Some(LandingFacts {
                held,
                base_gate,
                unsettled_approval,
                main_checkout,
                base_conflict,
                checks,
                head,
            }),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::execution::checks_status::VerifiedHead;

    fn lane(name: &str, policy: &str, state: NodeCheckState) -> NodeCheckStatus {
        cairn_core::execution::checks_status::test_status(name, policy, "review", state)
    }

    pub(super) fn open_with(checks: Vec<NodeCheckStatus>) -> ReadinessInputs {
        ReadinessInputs {
            pull_request: PullRequestFacts {
                state: PrState::Open,
                is_draft: false,
                mergeable: MergeableState::Mergeable,
                unknown_reason: None,
            },
            landing: Some(LandingFacts {
                held: Ok(()),
                base_gate: BaseMergeGate::Disabled,
                unsettled_approval: Ok(None),
                main_checkout: Some(Ok(None)),
                base_conflict: None,
                checks: Some(checks),
                head: None,
            }),
        }
    }

    #[test]
    fn clean_inputs_are_mergeable() {
        let readiness = assess(&open_with(vec![
            lane("api", "gate", NodeCheckState::Passed),
            lane("lint", "advisory", NodeCheckState::Passed),
            lane("docs", "gate", NodeCheckState::NotApplicable),
        ]));
        assert_eq!(
            readiness,
            LandingReadiness {
                mergeable: true,
                refusals: Vec::new(),
                notes: Vec::new(),
                settling: false,
                scope: None,
            }
        );
    }

    /// UNKNOWN mergeability refuses, but says it will settle on its own so the
    /// card keeps asking instead of waiting for an unrelated invalidation.
    #[test]
    fn unknown_mergeability_refuses_and_is_settling() {
        let mut inputs = open_with(Vec::new());
        inputs.pull_request.mergeable = MergeableState::Unknown;
        let readiness = assess(&inputs);
        assert!(!readiness.mergeable);
        assert!(readiness.settling);
        assert_eq!(
            readiness.refusals,
            vec!["Whether this branch merges cleanly is not known yet".to_string()]
        );
        assert!(!assess(&open_with(Vec::new())).settling);
        inputs.pull_request.unknown_reason = Some("provider heads differ: x".into());
        assert_eq!(
            assess(&inputs).refusals,
            vec![
                "Whether this branch merges cleanly is not known yet: provider heads differ: x"
                    .to_string()
            ]
        );
    }

    #[test]
    fn a_failing_gate_check_refuses_by_name() {
        let readiness = assess(&open_with(vec![
            lane("api", "gate", NodeCheckState::Failed),
            lane("lint", "gate", NodeCheckState::Passed),
        ]));
        assert!(!readiness.mergeable);
        assert_eq!(
            readiness.refusals,
            vec!["Gate check 'api' failed at this head".to_string()]
        );
    }

    #[test]
    fn a_gate_failure_recorded_at_an_earlier_head_still_refuses() {
        let mut earlier = lane("api", "gate", NodeCheckState::Failed);
        earlier.verified_on = Some(VerifiedHead {
            head: "ab".repeat(20),
            base: "base".into(),
        });
        let readiness = assess(&open_with(vec![earlier]));
        assert!(!readiness.mergeable);
        assert!(readiness.refusals[0].contains("an earlier head"));
    }

    #[test]
    fn an_infrastructure_failed_or_pending_gate_lane_is_a_note() {
        let mut died = lane("api", "gate", NodeCheckState::Failed);
        died.failure_kind = Some("infrastructure".into());
        for no_verdict in [
            died,
            lane("api", "gate", NodeCheckState::Pending),
            lane("api", "gate", NodeCheckState::Running),
        ] {
            let readiness = assess(&open_with(vec![no_verdict.clone()]));
            assert!(readiness.mergeable, "{no_verdict:?}: {readiness:?}");
            assert!(readiness.refusals.is_empty());
            assert_eq!(readiness.notes.len(), 1, "{readiness:?}");
            assert!(
                readiness.notes[0].starts_with("Gate check 'api' has no verdict at this head"),
                "{readiness:?}"
            );
        }
    }

    #[test]
    fn an_advisory_failing_check_is_ignored() {
        let readiness = assess(&open_with(vec![
            lane("lint", "advisory", NodeCheckState::Failed),
            lane("api", "gate", NodeCheckState::Passed),
        ]));
        assert!(readiness.mergeable);
        assert!(readiness.refusals.is_empty());
        assert!(readiness.notes.is_empty());
    }

    #[test]
    fn approval_landings_refuse_a_gate_lane_without_a_green_verdict() {
        let mut inputs = open_with(vec![lane("api", "gate", NodeCheckState::Pending)]);
        let landing = inputs.landing.as_mut().unwrap();
        landing.base_gate = BaseMergeGate::RequiresHumanApproval {
            enrollment_id: "phone".into(),
        };
        landing.head = Some("cd".repeat(20));
        let readiness = assess(&inputs);
        assert!(!readiness.mergeable);
        assert_eq!(readiness.refusals.len(), 1, "{readiness:?}");
        assert!(readiness.refusals[0].contains("approval phone"));
    }

    #[test]
    fn every_landing_refusal_source_is_reported() {
        let mut inputs = open_with(vec![lane("api", "gate", NodeCheckState::Failed)]);
        inputs.pull_request.is_draft = true;
        inputs.pull_request.mergeable = MergeableState::Conflicting;
        let landing = inputs.landing.as_mut().unwrap();
        landing.held = Err("held".into());
        landing.base_gate = BaseMergeGate::Unavailable("policy".into());
        landing.main_checkout = Some(Err("dirty".into()));
        landing.base_conflict = Some("src/lib.rs".into());
        let readiness = assess(&inputs);
        assert_eq!(
            readiness.refusals,
            vec![
                "This pull request is a draft".to_string(),
                "held".to_string(),
                "policy".to_string(),
                "dirty".to_string(),
                "This branch has conflicts that must be resolved".to_string(),
                "This branch conflicts with its base: src/lib.rs".to_string(),
                "Gate check 'api' failed at this head".to_string(),
            ]
        );
    }

    /// Readiness runs on every pull-request render, so over the stale index an
    /// interrupted repair leaves it names the state without resetting the
    /// user's checkout, and does not block the merge that will heal it.
    #[test]
    fn readiness_reads_a_stale_index_without_healing_it() {
        let checkout = cairn_core::merge_requests::testing::StaleCheckout::new();
        let index = checkout.git(&["write-tree"]);
        let status = checkout.git(&["status", "--porcelain"]);
        let files = std::fs::read_to_string(Path::new(checkout.path()).join("landed.txt")).unwrap();
        assert_ne!(status, "");

        let mut inputs = open_with(Vec::new());
        inputs.landing.as_mut().unwrap().main_checkout =
            Some(read_main_checkout_for_default_merge(
                &cairn_core::internal::services::RealGitClient,
                checkout.path(),
                "main",
            ));
        let readiness = assess(&inputs);

        assert!(readiness.mergeable, "{readiness:?}");
        assert_eq!(
            readiness.notes,
            vec![
                "Your checkout's files are behind main after a Cairn landing; Cairn updates \
                  them when you merge"
                    .to_string()
            ]
        );
        assert_eq!(checkout.git(&["write-tree"]), index);
        assert_eq!(checkout.git(&["status", "--porcelain"]), status);
        assert_eq!(
            std::fs::read_to_string(Path::new(checkout.path()).join("landed.txt")).unwrap(),
            files
        );
        assert_eq!(checkout.git(&["rev-parse", "HEAD"]), checkout.tip);
        assert_eq!(checkout.git(&["symbolic-ref", "--short", "HEAD"]), "main");
    }

    /// The frontend refreshes an answer only for frames naming the job, project
    /// or branch it reports; an answer without its scope would take the
    /// unknown-scope fallback on every frame.
    #[tokio::test(flavor = "current_thread")]
    async fn a_readiness_answer_names_the_pull_request_it_judged() {
        use crate::actions::test_support::{migrated_db, test_orchestrator};
        let orch = test_orchestrator(
            migrated_db().await,
            cairn_core::internal::services::testing::MockGitClient::new(),
        );
        orch.db
            .local
            .execute_script(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                   VALUES ('proj-s', 'default', 'P', 'projs', '/repo', 'main', 1, 1);
                 INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                   VALUES ('issue-s', 'proj-s', 1, 'Issue', 'active', 1, 1);
                 INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                   VALUES ('mr-s', 'job-s', 'proj-s', 'issue-s', 'A change', 'agent/projs-1-builder', 'main', 'closed', 1, 1);",
            )
            .await
            .unwrap();
        let readiness = landing_readiness(&orch, "job-s").await.unwrap();
        assert_eq!(
            readiness.refusals,
            vec!["This pull request is closed".to_string()]
        );
        assert_eq!(
            serde_json::to_value(&readiness).unwrap()["scope"],
            serde_json::json!({
                "jobId": "job-s",
                "projectId": "proj-s",
                "sourceBranch": "agent/projs-1-builder",
            })
        );
    }

    #[test]
    fn a_pull_request_that_is_not_open_refuses_for_that_alone() {
        let readiness = assess(&ReadinessInputs {
            pull_request: PullRequestFacts {
                state: PrState::Merged,
                is_draft: false,
                mergeable: MergeableState::Unknown,
                unknown_reason: None,
            },
            landing: None,
        });
        assert_eq!(
            readiness.refusals,
            vec!["This pull request is already merged".to_string()]
        );
    }
}
