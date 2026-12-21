use cairn_core::internal::orchestrator::merge_queue::ingress;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::context::MergeMrContext;
use cairn_db::models::HumanBaseMergePolicyReadState;
use cairn_db::storage::merge_queue::{EntryPrecondition, VerifiedPrecondition, WithdrawReason};
use cairn_db::storage::{LocalDb, RowExt};

use super::merge::{load_stored_base_merge_policy, MergePrecondition};
use super::PrResolutionAttribution;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Requester {
    Queued,
    RemoteCheckIn,
    Operator,
    Direct,
}

pub(super) fn requester(attribution: Option<&PrResolutionAttribution>) -> Requester {
    match attribution {
        Some(a) if a.actor_kind == "agent" => Requester::Queued,
        Some(a) if a.actor_kind == "internal" && a.surface == "recipe-merge-action" => {
            Requester::Queued
        }
        Some(a) if a.is_remote_check_in() => Requester::RemoteCheckIn,
        Some(a) if matches!(a.actor_kind, "operator-ui" | "operator-remote") => Requester::Operator,
        _ => Requester::Direct,
    }
}

const REMOTE_REQUESTER_PREFIX: &str = "remote-client:";

fn requester_ref(attribution: &PrResolutionAttribution) -> String {
    match attribution.actor_identity.as_deref() {
        Some(identity) if attribution.is_remote_check_in() => {
            format!("{REMOTE_REQUESTER_PREFIX}{identity}")
        }
        Some(identity) => identity.to_owned(),
        None => attribution.surface.to_owned(),
    }
}

pub(super) fn remote_queue_requester(authorization: &str) -> Option<PrResolutionAttribution> {
    let appearance = authorization
        .strip_prefix("merge:")?
        .strip_prefix(REMOTE_REQUESTER_PREFIX)?;
    let mut values = serde_json::Deserializer::from_str(appearance)
        .into_iter::<cairn_common::identity::AppearanceSnapshot>();
    let snapshot = values.next()?.ok()?;
    if !appearance.get(values.byte_offset()..)?.starts_with(';') {
        return None;
    }
    let mut attribution = PrResolutionAttribution::remote_client(&snapshot).ok()?;
    attribution.surface = "remote-client-check-in";
    Some(attribution)
}

pub(super) enum Route {
    Land,
    Answered(Result<String, String>),
}

pub(super) async fn route(
    orch: &Orchestrator,
    db: &LocalDb,
    merge_context: &MergeMrContext,
    resolved_default: &str,
    attribution: Option<&PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
) -> Route {
    let requester = requester(attribution);
    let remote_check_in = requester == Requester::RemoteCheckIn;
    let refuse = |reason: String| {
        Route::Answered(Err(format!("Not checked in to the merge queue: {reason}.")))
    };
    let Some(issue_id) = merge_context.issue_id.as_deref() else {
        return if remote_check_in {
            refuse("the pull request belongs to no issue".into())
        } else {
            Route::Land
        };
    };
    match requester {
        Requester::Direct => Route::Land,
        Requester::Operator => {
            if attribution.is_some_and(|a| a.actor_kind == "operator-remote")
                && merge_context.target_branch == resolved_default
            {
                match remote_check_in_gate(db, &merge_context.project_id).await {
                    Ok(super::merge::BaseMergeGate::Disabled) => {}
                    _ => return Route::Land,
                }
            }
            ingress::withdraw_issue_logged(
                orch,
                &merge_context.project_id,
                issue_id,
                ingress::EntryMatch::Branch(&merge_context.source_branch),
                WithdrawReason::OperatorDirectMerge,
            )
            .await;
            Route::Land
        }
        Requester::Queued | Requester::RemoteCheckIn => {
            if merge_context.target_branch != resolved_default {
                return if remote_check_in {
                    refuse(format!(
                        "the pull request does not target `{resolved_default}`"
                    ))
                } else {
                    Route::Land
                };
            }
            if remote_check_in {
                match remote_check_in_gate(db, &merge_context.project_id).await {
                    Ok(super::merge::BaseMergeGate::RequiresHumanApproval { .. }) => {
                        return Route::Land
                    }
                    Ok(super::merge::BaseMergeGate::Disabled) => {}
                    Ok(super::merge::BaseMergeGate::Unavailable(reason)) | Err(reason) => {
                        return refuse(reason)
                    }
                    Ok(super::merge::BaseMergeGate::NotApplicable) => unreachable!(),
                }
            }
            let open = match ingress::queue_open(orch, &merge_context.project_id).await {
                Ok(open) => open,
                Err(why) if remote_check_in => return refuse(why),
                Err(why) => {
                    log::debug!(
                        "merge of {}: the merge queue is not open, landing directly: {why}",
                        merge_context.source_branch
                    );
                    return Route::Land;
                }
            };
            let attribution = attribution.expect("a queued requester has an attribution");
            Route::Answered(
                check_in(
                    orch,
                    db,
                    merge_context,
                    resolved_default,
                    &open,
                    attribution,
                    precondition,
                )
                .await
                .map_err(|refusal| {
                    format!("Not checked in to the merge queue: {refusal}. Nothing was written.")
                }),
            )
        }
    }
}

async fn remote_check_in_gate(
    db: &LocalDb,
    project_id: &str,
) -> Result<super::merge::BaseMergeGate, String> {
    let stored = load_stored_base_merge_policy(db, project_id).await?;
    Ok(super::merge::enforce_human_base_merge_policy(
        &HumanBaseMergePolicyReadState::from_stored(&stored),
        true,
    ))
}

async fn check_in(
    orch: &Orchestrator,
    db: &LocalDb,
    merge_context: &MergeMrContext,
    resolved_default: &str,
    open: &ingress::OpenQueue,
    attribution: &PrResolutionAttribution,
    precondition: Option<MergePrecondition>,
) -> Result<String, String> {
    let issue_id = merge_context
        .issue_id
        .as_deref()
        .ok_or("the pull request belongs to no issue")?;
    let authorized = ingress::authorize(orch, db, &merge_context.project_id, issue_id).await?;
    if attribution.is_remote_check_in()
        && authorized.submission.head.branch != merge_context.source_branch
    {
        return Err("the current submission belongs to a different source branch".into());
    }
    let head = authorized.head().to_string();
    ingress::branch_gates_clear(orch, &authorized, &open.queue_lanes).await?;
    let mut authorization = authorized.merge_authorization(&requester_ref(attribution));
    let precondition = match precondition {
        None => None,
        Some(MergePrecondition::PinBump) => {
            let stored = load_stored_base_merge_policy(db, &merge_context.project_id).await?;
            let inputs = super::pin_bump::collect_inputs(
                orch,
                db,
                merge_context,
                resolved_default,
                HumanBaseMergePolicyReadState::from_stored(&stored),
            )
            .await;
            let evidence = super::pin_bump::pin_bump_gate(&inputs, &head)?;
            authorization.push_str(&format!(
                ";pinBump:{}@{}",
                evidence.tool, evidence.to_version
            ));
            Some(VerifiedPrecondition {
                kind: EntryPrecondition::PinBump,
                base_sha: evidence.base_commit,
            })
        }
    };
    let outcome =
        ingress::check_in_authorized(orch, db, &authorized, authorization, None, precondition)
            .await
            .map_err(|refused| refused.to_string())?;
    Ok(ingress::checked_in_reply(&outcome, &head))
}

#[derive(Clone, Copy)]
pub enum WithdrawalActor<'a> {
    Operator,
    Job(&'a str),
}

pub async fn withdraw_pr_for_job(
    orch: &Orchestrator,
    job_id: &str,
    actor: WithdrawalActor<'_>,
    preview: bool,
) -> Result<String, String> {
    use cairn_core::merge_requests::context::{load_mr_branches, try_resolve_mr_context_for_job};
    use cairn_core_base::routing::routing_db_for_id;

    let db = routing_db_for_id(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let context = try_resolve_mr_context_for_job(&db, job_id)
        .await?
        .ok_or("No pull request is recorded for this node.")?;
    let (source_branch, _) = load_mr_branches(&db, &context.mr_id)
        .await?
        .ok_or("The pull request is no longer recorded.")?;
    let issue_id = context
        .issue_id
        .as_deref()
        .ok_or("The pull request belongs to no issue.")?;
    let project_id = &context.project_id;
    authorize_withdrawal(&db, project_id, issue_id, Some(&context.job_id), actor).await?;
    let reason = match actor {
        WithdrawalActor::Operator => WithdrawReason::OperatorRequested,
        WithdrawalActor::Job(_) => WithdrawReason::FilerRequested,
    };
    let Some(entry) = ingress::matching_active_entry(
        &db,
        project_id,
        issue_id,
        ingress::EntryMatch::Branch(&source_branch),
    )
    .await?
    else {
        return Ok(
            "No active merge-queue entry matches this pull request. Nothing was withdrawn.".into(),
        );
    };
    withdraw_entry(orch, &db, &entry, reason, preview).await
}

async fn authorize_withdrawal(
    db: &LocalDb,
    project_id: &str,
    issue_id: &str,
    owner_job_id: Option<&str>,
    actor: WithdrawalActor<'_>,
) -> Result<(), String> {
    let WithdrawalActor::Job(caller) = actor else {
        return Ok(());
    };
    let allowed = db
        .query_opt(
            "SELECT 1 FROM issues i JOIN jobs j ON j.id = ?1
         WHERE i.id = ?2 AND i.project_id = ?3
           AND (j.id = ?4 OR j.id = i.parent_job_id OR j.thread_id = i.parent_thread_id)",
            cairn_db::turso::params![
                caller,
                issue_id,
                project_id,
                owner_job_id.map_or(cairn_db::turso::Value::Null, |id| {
                    cairn_db::turso::Value::Text(id.to_string())
                })
            ],
            |row| row.i64(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .is_some();
    if !allowed {
        return Err("Only the operator, the issue's current parent, or the pull request's owning job can withdraw it.".into());
    }
    Ok(())
}

pub async fn withdraw_queue_issue(
    orch: &Orchestrator,
    project: &str,
    issue_number: i32,
    actor: WithdrawalActor<'_>,
    preview: bool,
) -> Result<String, String> {
    use cairn_db::storage::merge_queue;
    let project_db = orch.db.for_project(project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&project_db, project).await?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project_id)
        .await
        .map_err(|error| error.to_string())?;
    let issue_id = db
        .query_opt(
            "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2",
            cairn_db::turso::params![project_id.as_str(), i64::from(issue_number)],
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or("No such issue in this project.")?;
    let entry = merge_queue::active_entry_for_issue(&db, &issue_id)
        .await
        .map_err(|error| error.to_string())?;
    let owner_job_id = match entry.as_ref().and_then(|entry| entry.submission_id.as_deref()) {
        Some(submission_id) => db.query_opt(
            "SELECT job_id FROM pr_submissions WHERE id = ?1 AND issue_id = ?2 AND project_id = ?3",
            cairn_db::turso::params![submission_id, issue_id.as_str(), project_id.as_str()],
            |row| row.text(0),
        ).await.map_err(|error| error.to_string())?,
        None => None,
    };
    authorize_withdrawal(&db, &project_id, &issue_id, owner_job_id.as_deref(), actor).await?;
    let Some(entry) = entry else {
        return Ok("No active merge-queue entry matches this issue. Nothing was withdrawn.".into());
    };
    withdraw_entry(orch, &db, &entry, WithdrawReason::FilerRequested, preview).await
}

async fn withdraw_entry(
    orch: &Orchestrator,
    db: &LocalDb,
    entry: &cairn_db::storage::merge_queue::QueueEntry,
    reason: WithdrawReason,
    preview: bool,
) -> Result<String, String> {
    use cairn_core::internal::orchestrator::merge_queue::check_in;
    use cairn_db::storage::merge_queue::{self, Withdrawal};
    let outcome = if preview {
        merge_queue::assess_withdrawal(db, &entry.id)
            .await
            .map_err(|error| error.to_string())?
    } else {
        check_in::withdraw(orch, &entry.project_id, &entry.id, reason).await?
    };
    match outcome {
        Withdrawal::Withdrawn { live_batch } => {
            let mut summary = if preview {
                format!(
                    "Would withdraw merge-queue entry {} and release the branch freeze.",
                    entry.id
                )
            } else {
                format!(
                    "Withdrew merge-queue entry {} and released the branch freeze.",
                    entry.id
                )
            };
            if let Some(batch) = live_batch {
                let impact = if preview {
                    "Would invalidate"
                } else {
                    "Invalidated"
                };
                summary.push_str(&format!(
                    " {impact} batch {batch} and {} its abort.",
                    if preview { "schedule" } else { "scheduled" }
                ));
            }
            Ok(summary)
        }
        Withdrawal::Publishing { batch_id } => Ok(format!(
            "Publication was already admitted for batch {batch_id}. No change was made."
        )),
        Withdrawal::AlreadyInactive(_) | Withdrawal::Unknown => {
            Ok("This merge-queue entry is no longer active. Nothing was withdrawn.".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actions::test_support::{migrated_db, test_orchestrator};
    use cairn_core_base::services::testing::MockGitClient;
    use cairn_db::storage::merge_queue as queue;
    use cairn_db::storage::pr_submissions::{self, NewSubmission};
    use cairn_workflow::models::{
        ExecutionSnapshot, RecipeFile, RecipeSnapshot, TriggerContext, TriggerType,
    };

    const PROJECT: &str = "proj-pr-node";
    const ISSUE: &str = "issue-pr-node";

    fn build_snapshot() -> String {
        let recipe = RecipeFile::from_yaml(include_str!(
            "../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
        ))
        .unwrap()
        .into_recipe(Some("default".into()), None);
        ExecutionSnapshot::new(
            RecipeSnapshot {
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            TriggerContext {
                issue_id: Some(ISSUE.into()),
                project_id: PROJECT.into(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
        .to_json()
        .unwrap()
    }

    async fn submit(db: &LocalDb, head: &str) {
        let new = NewSubmission {
            project_id: PROJECT.into(),
            issue_id: ISSUE.into(),
            execution_id: "exec-pr-node".into(),
            job_id: "builder-job".into(),
            node_id: "builder".into(),
            merge_request_id: "mr-pr-node".into(),
            pr_number: None,
            branch: "agent/proj-3-builder".into(),
            head_oid: head.into(),
            base_oid: None,
            artifact_id: "create-pr".into(),
            artifact_version: 1,
            publish_attempt_id: None,
            carried_from: None,
            now_ms: 1,
        };
        db.write(move |conn| {
            let new = new.clone();
            Box::pin(async move { pr_submissions::submit_conn(conn, &new).await.map(drop) })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reviewless_head_checks_in_on_its_requester_and_a_reviewed_one_needs_its_verdict() {
        let db = migrated_db().await;
        cairn_core::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job(&db).await;
        let orch = test_orchestrator(db, MockGitClient::new());
        let db = &orch.db.local;
        db.execute(
            "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
            (r#"{"version":1,"state":"disabled"}"#, PROJECT),
        )
        .await
        .unwrap();

        let missing = ingress::authorize(&orch, db, PROJECT, ISSUE)
            .await
            .unwrap_err();
        assert!(
            missing.contains("no head of this change has been submitted"),
            "{missing}"
        );

        submit(db, "h1").await;
        let authorized = ingress::authorize(&orch, db, PROJECT, ISSUE)
            .await
            .expect("a recipe with no review authorizes on the requester");
        assert!(authorized.approval().is_none());
        let authorization = authorized.merge_authorization("cairn://p/proj/3/1/builder");
        assert_eq!(
            authorization,
            "merge:cairn://p/proj/3/1/builder;reviewless:exec-pr-node"
        );
        let outcome =
            ingress::check_in_authorized(&orch, db, &authorized, authorization.clone(), None, None)
                .await
                .unwrap();
        let entry = queue::get_entry(db, outcome.entry_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.authorization_ref, authorization);

        db.execute(
            "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-pr-node'",
            (build_snapshot(),),
        )
        .await
        .unwrap();
        let refused = ingress::authorize(&orch, db, PROJECT, ISSUE)
            .await
            .unwrap_err();
        assert!(
            refused.contains("No review verdict was recorded for head `h1`"),
            "{refused}"
        );

        assert!(
            withdraw_queue_issue(&orch, "proj", 3, WithdrawalActor::Job("unrelated"), false)
                .await
                .unwrap_err()
                .contains("owning job")
        );
        let preview =
            withdraw_queue_issue(&orch, "proj", 3, WithdrawalActor::Job("builder-job"), true)
                .await
                .unwrap();
        assert!(preview.contains("Would withdraw"), "{preview}");
        assert_eq!(
            queue::get_entry(db, &entry.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            queue::EntryState::Queued
        );
        let withdrawn = withdraw_queue_issue(&orch, "proj", 3, WithdrawalActor::Operator, false)
            .await
            .unwrap();
        assert!(withdrawn.starts_with("Withdrew"), "{withdrawn}");
        let entry = queue::get_entry(db, &entry.id).await.unwrap().unwrap();
        assert_eq!(entry.state, queue::EntryState::Withdrawn);
        assert_eq!(entry.state_reason.as_deref(), Some("filer_requested"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn remote_merge_and_check_in_cannot_land_without_the_phone() {
        use super::super::merge::{check_in_pr_for_remote_operator, merge_pr_for_operator};
        use cairn_common::identity::*;

        let db = migrated_db().await;
        cairn_core::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job(&db).await;
        let orch = test_orchestrator(db, MockGitClient::new());
        let db = &orch.db.local;
        db.execute(
            "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
            (
                r#"{"version":1,"state":"enabled","approval_enrollment_id":"cae_phone"}"#,
                PROJECT,
            ),
        )
        .await
        .unwrap();
        let verification = VerificationRecord::new(
            VerificationMethod::EnrolledDeviceCredential,
            VerificationStatus::Verified,
            Some("cairn-remote-gui".into()),
            Some("remote-test".into()),
            Some("1".into()),
            Some(CredentialRef::new("remote-client:remote-test").unwrap()),
            VerificationStrength::new("device_holder_proof").unwrap(),
            1,
            vec![ProofAlgorithm::P256EcdsaSha256],
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(
            PrincipalRef::Machine {
                device_id: "minting-desktop".into(),
            },
            AppearanceEvidence::new(
                AppearanceTransport::RemoteClient,
                Address::Device {
                    enrollment_id: "remote-test".into(),
                },
                verification,
                1,
                None,
            )
            .unwrap(),
            vec![],
            None,
        )
        .unwrap();

        let mut queue_actor = PrResolutionAttribution::remote_client(&appearance).unwrap();
        queue_actor.surface = "remote-client-check-in";
        let queue_authorization = format!(
            "merge:{};reviewless:exec-pr-node",
            requester_ref(&queue_actor)
        );
        assert_eq!(
            remote_queue_requester(&queue_authorization),
            Some(queue_actor)
        );

        for check_in in [false, true] {
            let refused = if check_in {
                check_in_pr_for_remote_operator(&orch, "builder-job", &appearance).await
            } else {
                let actor = PrResolutionAttribution::remote_client(&appearance).unwrap();
                merge_pr_for_operator(&orch, "builder-job", None, Some(actor)).await
            };
            assert!(refused.is_err(), "{refused:?}");
            let decisions = db
                .query_all(
                    "SELECT authority_decision_json, human_appearance_json FROM merge_attempt_events
                     WHERE merge_request_id = 'mr-pr-node' AND state = 'approval_required'
                       AND EXISTS (
                           SELECT 1 FROM merge_attempt_events e
                           WHERE e.attempt_id = merge_attempt_events.attempt_id
                             AND e.sequence = 1
                             AND e.state IN ('policy_unavailable', 'failed')
                       )",
                    (),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(decisions.len(), if check_in { 2 } else { 1 }, "{refused:?}");
            for (decision, phone) in decisions {
                let actor: serde_json::Value = serde_json::from_str(&decision).unwrap();
                assert_eq!(actor["legacyActorKind"], "operator-remote");
                let requester: AppearanceSnapshot =
                    serde_json::from_str(actor["legacyActorIdentity"].as_str().unwrap()).unwrap();
                assert_eq!(requester, appearance);
                assert!(phone.is_none());
            }
        }
        assert!(queue::active_entry_for_issue(db, ISSUE)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            db.query_opt_text(
                "SELECT status FROM merge_requests WHERE id = 'mr-pr-node'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("open")
        );
    }

    #[test]
    fn agents_and_recipes_queue_the_operator_lands_and_the_rest_are_unchanged() {
        let agent = PrResolutionAttribution::agent("cairn://p/x/1/1/builder".into());
        let recipe = PrResolutionAttribution::internal("recipe-merge-action", "run-1");
        let other = PrResolutionAttribution::internal("something-else", "run-1");
        let operator = PrResolutionAttribution::operator_ui();
        assert_eq!(requester(Some(&agent)), Requester::Queued);
        assert_eq!(requester(Some(&recipe)), Requester::Queued);
        assert_eq!(requester(Some(&operator)), Requester::Operator);
        assert_eq!(requester(Some(&other)), Requester::Direct);
        assert_eq!(requester(None), Requester::Direct);
    }
}
