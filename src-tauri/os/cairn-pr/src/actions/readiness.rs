use super::merge::{
    enforce_human_base_merge_policy, load_stored_base_merge_policy, resolve_project_default_branch,
    unsettled_approval_refusal, BaseMergeGate,
};
use cairn_core::execution::checks_status::{
    gate_lane, is_gate_policy, landing_check_read, GateLane, LandingCheckRead, NodeCheckStatus,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::context::resolve_merge_mr_context_for_job;
use cairn_core::merge_requests::helpers::read_main_checkout_for_default_merge;
use cairn_core::models::{MergeableState, PrState};
use cairn_core::runs::batches::held::{blocking_rows, PrBarrier};
use cairn_core_base::storage::LocalDb;
use cairn_db::{models::HumanBaseMergePolicyReadState, turso::params};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LandingReadiness {
    pub mergeable: bool,
    pub refusals: Vec<String>,
    pub notes: Vec<String>,
    pub recheck_in_ms: Option<i64>,
    pub scope: Option<ReadinessScope>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadinessScope {
    pub job_id: String,
    pub project_id: String,
    pub source_branch: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalSource {
    PullRequest,
    HeldCommits,
    BaseMergePolicy,
    MainCheckout,
    Conflicts,
    GateChecks,
}

const SOONEST_RECHECK_MS: i64 = 1_000;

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

#[derive(Debug, Clone)]
struct PullRequestFacts {
    state: PrState,
    is_draft: bool,
    mergeable: MergeableState,
    unknown_reason: Option<String>,
    snapshot_expires_in_ms: i64,
}

#[derive(Debug, Clone)]
struct LandingFacts {
    held: Result<(), String>,
    base_gate: BaseMergeGate,
    unsettled_approval: Result<Option<String>, String>,
    main_checkout: Option<Result<Option<String>, String>>,
    base_conflict: Option<String>,
    checks: Option<Vec<NodeCheckStatus>>,
    head: Option<String>,
}

#[derive(Debug, Clone)]
struct ReadinessInputs {
    pull_request: PullRequestFacts,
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
        // WHY: nothing announces GitHub settling mergeability; a read past the snapshot's expiry
        // finds it, and an earlier one is answered from the same snapshot.
        recheck_in_ms: (inputs.landing.is_some()
            && inputs.pull_request.mergeable == MergeableState::Unknown)
            .then(|| {
                inputs
                    .pull_request
                    .snapshot_expires_in_ms
                    .max(SOONEST_RECHECK_MS)
            }),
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

pub(super) use cairn_core::execution::checks_status::submitted_gate_refusals;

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
            for lane in lanes.iter().filter(|lane| is_gate_policy(&lane.policy)) {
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

async fn active_command_note(
    owning_db: &LocalDb,
    requests_db: &LocalDb,
    issue_id: &str,
    source_branch: &str,
) -> cairn_core_base::storage::DbResult<Option<String>> {
    let Some(issue_uri) = owning_db
        .query_opt_text(
            "SELECT 'cairn://p/' || p.key || '/' || i.number FROM issues i
             JOIN projects p ON p.id=i.project_id WHERE i.id=?1",
            params![issue_id],
        )
        .await?
    else {
        return Ok(None);
    };
    let handles = cairn_db::storage::requests::active_fenced_command_handles(
        requests_db,
        &issue_uri,
        source_branch,
    )
    .await?;
    Ok(match handles.as_slice() {
        [] => None,
        [handle] => Some(format!(
            "An approved command ({handle}) is still running on this branch; merging now won't wait for its result."
        )),
        many => Some(format!(
            "{} approved commands ({}) are still running on this branch; merging now won't wait for their results.",
            many.len(),
            many.join(", ")
        )),
    })
}

pub async fn landing_readiness(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<LandingReadiness, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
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
        snapshot_expires_in_ms: snapshot.expires_at.map_or(0, |expires_at| {
            expires_at * 1_000 - chrono::Utc::now().timestamp_millis()
        }),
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
    let main_checkout = (crosses_base && merge_context.mr.is_local).then(|| {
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
                let store =
                    cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(repo_path));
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

    let mut readiness = LandingReadiness {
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
    };
    if let Some(issue_id) = merge_context.issue_id.as_deref() {
        match active_command_note(&db, &orch.db.local, issue_id, source).await {
            Ok(note) => readiness.notes.extend(note),
            Err(error) => log::warn!("Could not read active commands for {job_id}: {error}"),
        }
    }
    Ok(readiness)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::execution::checks_status::{NodeCheckState, VerifiedHead};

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
                snapshot_expires_in_ms: 15_000,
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

    #[tokio::test(flavor = "current_thread")]
    async fn approved_command_notes_follow_the_current_unsettled_attempts() {
        use crate::actions::test_support::migrated_db;
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('p', 'default', 'P', 'projs', '/repo', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('i', 'p', 1, 'Issue', 'active', 1, 1);
             INSERT INTO request_cohorts (id, workspace_id, kind, state, created_at, updated_at)
                 VALUES ('accepted','default','fenced_command','accepted',1,1),
                        ('acting','default','fenced_command','acting',1,1),
                        ('settled','default','fenced_command','acting',1,1),
                        ('declined','default','fenced_command','declined',1,1),
                        ('other-issue','default','fenced_command','acting',1,1),
                        ('other-branch','default','fenced_command','acting',1,1),
                        ('other-kind','default','rebuild','acting',1,1);
             INSERT INTO authorization_events
                 (id,scope_key,place_kind,action,scope_json,summary,outcome,reason,principal_json,audience_json,workspace_id,decided_at)
                 SELECT id,'test','test','test','{}','test','direct','test','{}','[]','default',1
                 FROM request_cohorts;
             INSERT INTO request_attempts
                 (id,cohort_id,authorization_event_id,acceptance_json,state,updated_at,settled)
                 SELECT id,id,id,'{}',CASE WHEN id='accepted' THEN 'accepted' ELSE 'acting' END,1,id='settled'
                 FROM request_cohorts WHERE id!='declined';
             INSERT INTO requests
                 (id,workspace_id,kind,target,target_identity,cohort_id,state,created_at,updated_at,current_attempt,number)
                 SELECT id,'default',kind,json_object(
                     'node',CASE WHEN id='other-issue' THEN 'cairn://p/projs/10/1/builder' ELSE 'cairn://p/PROJS/1/1/builder' END,
                     'branch',CASE WHEN id='other-branch' THEN 'other' ELSE 'source' END
                 ),id,id,state,1,1,CASE WHEN id='declined' THEN NULL ELSE id END,rowid+10
                 FROM request_cohorts;",
        )
        .await
        .unwrap();

        let note = || active_command_note(&db, &db, "i", "source");
        let mut readiness = assess(&open_with(vec![]));
        readiness.notes.extend(note().await.unwrap());
        assert!(readiness.mergeable);
        assert_eq!(readiness.notes, ["2 approved commands (cairn://requests/11, cairn://requests/12) are still running on this branch; merging now won't wait for their results."]);

        for (id, handle) in [("accepted", "12"), ("acting", "11")] {
            db.execute(
                "UPDATE request_attempts SET settled=1 WHERE id=?1",
                params![id],
            )
            .await
            .unwrap();
            assert_eq!(
                note().await.unwrap().unwrap(),
                format!("An approved command (cairn://requests/{handle}) is still running on this branch; merging now won't wait for its result.")
            );
            db.execute(
                "UPDATE request_attempts SET settled=0 WHERE id=?1",
                params![id],
            )
            .await
            .unwrap();
        }
        db.execute("UPDATE requests SET number=NULL WHERE id='acting'", ())
            .await
            .unwrap();
        assert!(note()
            .await
            .unwrap()
            .unwrap()
            .contains("cairn://requests/acting"));

        db.execute("UPDATE request_attempts SET settled=1", ())
            .await
            .unwrap();
        assert_eq!(note().await.unwrap(), None);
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
                recheck_in_ms: None,
                scope: None,
            }
        );
    }

    #[test]
    fn unknown_mergeability_refuses_and_is_read_again_when_its_snapshot_expires() {
        let mut inputs = open_with(Vec::new());
        inputs.pull_request.mergeable = MergeableState::Unknown;
        let readiness = assess(&inputs);
        assert!(!readiness.mergeable);
        assert_eq!(readiness.recheck_in_ms, Some(15_000));
        assert_eq!(
            readiness.refusals,
            vec!["Whether this branch merges cleanly is not known yet".to_string()]
        );
        assert_eq!(assess(&open_with(Vec::new())).recheck_in_ms, None);
        inputs.pull_request.snapshot_expires_in_ms = -4;
        assert_eq!(assess(&inputs).recheck_in_ms, Some(SOONEST_RECHECK_MS));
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
                &cairn_core_base::services::RealGitClient,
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

    // WHY: an answer without its scope takes the frontend's unknown-scope fallback
    // and refreshes on every db-change frame.
    #[tokio::test(flavor = "current_thread")]
    async fn a_readiness_answer_names_the_pull_request_it_judged() {
        use crate::actions::test_support::{migrated_db, test_orchestrator};
        let orch = test_orchestrator(
            migrated_db().await,
            cairn_core_base::services::testing::MockGitClient::new(),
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
                snapshot_expires_in_ms: 15_000,
            },
            landing: None,
        });
        assert_eq!(
            readiness.refusals,
            vec!["This pull request is already merged".to_string()]
        );
    }
}
