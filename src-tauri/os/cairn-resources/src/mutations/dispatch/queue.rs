//! Queue acts retain the operator approval boundary and are restricted to the
//! authenticated asking thread's own slice.
use super::super::{build_failure, target_resource_for_request};
use cairn_common::authorization::{
    ActDigest, AuthorityAction, AuthorityDecision, AuthorityMutation, AuthorityPlace,
    AuthorityRequest, AuthorityScope,
};
use cairn_core::authorization::prepare::Prepared;
use cairn_core::internal::execution::queue;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

/// The thread asking for a queue act.
pub(crate) struct Asker {
    pub thread_id: String,
    pub thread_name: String,
}

/// Why no thread can ask.
enum NoAsker {
    /// No run, or a page: the write handler's own refusals apply, and the
    /// operator's path is Settings → Queue.
    Unauthenticated,
    /// A run that acts for no thread.
    NoThread,
    /// A project service's run, even one acting for a thread: unattended
    /// code, which the card ("alpha asks") does not describe.
    Service,
}

const NO_THREAD: &str = "Refused: queue acts across threads are a thread's to ask for, and \
     this run acts for no thread. Nothing changed.";

const SERVICE: &str = "Refused: a project service may not ask for queue acts, even acting for \
     a thread. The operator's card says a thread asked, and a grant to that thread does not \
     cover unattended code moving or starting work on a loop. Nothing changed.";

/// Why `request` cannot ask for a queue act as a thread, whichever thread it
/// would resolve to: no run (a page's row write included), or a project
/// service's run.
fn excluded(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<NoAsker> {
    let no_run = request
        .run_id
        .as_deref()
        .filter(|run| !run.is_empty())
        .is_none();
    if no_run || request.row_write_origin().is_some() {
        return Some(NoAsker::Unauthenticated);
    }
    // Checked before the thread resolves: a delegated service run would
    // otherwise resolve to the thread it acts for and match that thread's
    // grant. Excluded on security's ruling (cairn/5942).
    if request
        .run_id
        .as_deref()
        .is_some_and(|run| orch.project_services.runs.get(run).is_some())
    {
        return Some(NoAsker::Service);
    }
    None
}

/// The thread a queue grant would bind for `request`, by id: what holds an
/// `ActingThread` grant when it is revoked (cairn/5998). The same exclusions
/// as [`asker`], then the run's own job's thread.
pub(crate) async fn asking_thread_id(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<String> {
    if excluded(orch, request).is_some() {
        return None;
    }
    super::threads::run_thread_id(orch, request).await
}

async fn asker(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
) -> Result<Asker, NoAsker> {
    if let Some(refusal) = excluded(orch, request) {
        return Err(refusal);
    }
    super::threads::acting_thread(orch, request, project)
        .await
        .map(|(thread_id, thread_name)| Asker {
            thread_id,
            thread_name,
        })
        .ok_or(NoAsker::NoThread)
}

#[derive(Debug, PartialEq, Eq)]
enum Act {
    Move(usize),
    Park,
    Unpark,
    Unpin(Vec<String>),
}

fn parse(payload: &serde_json::Value) -> Result<(Vec<String>, Act), String> {
    let object = payload.as_object().filter(|o| o.len() == 1)
        .ok_or("Send exactly one of {move:{execution:ID,position:1}}, {park:{execution:ID}}, {unpark:{execution:ID}}, {unpin:[issue numbers]}.")?;
    let (name, value) = object.iter().next().unwrap();

    if name == "unpin" {
        let numbers = value.as_array().filter(|v| !v.is_empty()).ok_or(
            "unpin requires a nonempty list of issue numbers, for example {unpin:[8214]}.",
        )?;
        let mut ids = Vec::new();
        for number in numbers {
            let number = number
                .as_u64()
                .filter(|n| *n > 0)
                .ok_or("unpin requires positive issue numbers.")?;
            let number = number.to_string();
            if ids.contains(&number) {
                return Err("Name each issue only once.".into());
            }
            ids.push(number);
        }
        return Ok((ids, Act::Unpin(Vec::new())));
    }
    let expected = if name == "move" { 2 } else { 1 };
    let entry = value
        .as_object()
        .filter(|o| o.len() == expected)
        .ok_or("A queue action names one execution; move also requires a 1-based position.")?;
    let id = entry
        .get("execution")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or("Queue actions require execution:ID.")?
        .to_string();
    let act = match name.as_str() {
        "move" => {
            let position = entry
                .get("position")
                .and_then(|v| v.as_u64())
                .filter(|n| *n > 0)
                .and_then(|n| usize::try_from(n).ok())
                .ok_or("move.position must be a positive 1-based position.")?;
            Act::Move(position)
        }
        "park" => Act::Park,
        "unpark" => Act::Unpark,
        _ => return Err("Unknown queue action; use move, park, unpark or unpin.".into()),
    };
    Ok((vec![id], act))
}

async fn request_for(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    payload: &serde_json::Value,
) -> Result<(AuthorityRequest, Vec<String>, Act), String> {
    let (mut ids, mut act) = parse(payload)?;
    let asker = asker(orch, request, project).await.map_err(|reason| match reason {
        NoAsker::Unauthenticated => "Denied: queue actions require an authenticated thread; the operator uses Settings → Queue.".to_string(),
        NoAsker::NoThread => NO_THREAD.to_string(),
        NoAsker::Service => SERVICE.to_string(),
    })?;

    let db = orch.db.for_project(project).await;
    let project_id =
        cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, project).await?;
    let state = queue::read(orch).await?;
    if matches!(act, Act::Unpin(_)) {
        let mut resolved = Vec::new();
        let mut memberships = Vec::new();
        for number in &ids {
            let issue_id = db
                .query_text(
                    "SELECT id FROM issues WHERE project_id=?1 AND number=?2",
                    (project_id.clone(), number.clone()),
                )
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("Issue {project}/{number} was not found."))?;
            let issue_id_for_query = issue_id.clone();
            let protected = orch.db.local.read(move |conn| {
                let issue_id = issue_id_for_query.clone();
                Box::pin(async move {
                    let mut rows = conn.query(
                        "SELECT q.execution_id, q.membership_id FROM run_queue q JOIN queue_position_locks l ON l.execution_id=q.execution_id AND l.membership_id=q.membership_id WHERE q.issue_id=?1",
                        [issue_id.as_str()]).await?;
                    let mut ids = Vec::<(String, String)>::new();
                    while let Some(row) = rows.next().await? { ids.push((cairn_core::internal::storage::RowExt::text(&row, 0)?,cairn_core::internal::storage::RowExt::text(&row, 1)?)); }
                    Ok(ids)
                })
            }).await.map_err(|e| e.to_string())?;
            if protected.len() != 1 {
                return Err(format!("Issue {project}/{number} must name exactly one currently pinned execution; found {}.", protected.len()));
            }
            resolved.push(protected[0].0.clone());
            memberships.push(protected[0].1.clone());
        }
        ids = resolved;
        act = Act::Unpin(memberships);
    }
    for id in &ids {
        let item = state
            .item(id)
            .ok_or("Execution is not in this runner's queue.")?;
        if item.thread_id.as_deref() != Some(&asker.thread_id) {
            return Err(
                "Refused: an agent may act only on executions in its own thread's slice.".into(),
            );
        }
        if matches!(act, Act::Move(_)) && item.parked {
            return Err("Execution is parked; unpark it before moving it.".into());
        }
    }
    let verb = match &act {
        Act::Move(_) => "move",
        Act::Park => "park",
        Act::Unpark => "unpark",
        Act::Unpin(_) => "unpin",
    };
    let mut summary = format!("{verb} execution {}", ids.join(", "));
    if let Act::Move(position) = act {
        summary.push_str(&format!(" to position {position}"));
    }
    summary.push_str(&format!(" ({} asks)", asker.thread_name));
    let authority = AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::ExecutionQueue {
                workspace_id: cairn_core::authorization::WORKSPACE_ID.into(),
            },
            AuthorityAction::Write,
        ),
        AuthorityMutation::Update,
        summary,
    )
    .with_acting_thread(&asker.thread_id)
    .with_act(ActDigest::of(&format!("queue.{verb}"), |encoder| {
        encoder.sequence("executions", &ids);
        if let Act::Unpin(memberships) = &act {
            encoder.sequence("memberships", memberships);
        }
        if let Act::Move(position) = act {
            encoder.sequence("positions", &[position.to_string()]);
        }
    }));
    Ok((authority, ids, act))
}

pub(crate) async fn queue_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<Prepared> {
    if item.mode != ChangeMode::Patch {
        return None;
    }
    let CairnResource::ProjectQueue { project } = target_resource_for_request(orch, request, item)
        .await
        .ok()?
    else {
        return None;
    };
    let payload = item.payload.as_ref()?;
    Some(match request_for(orch, request, &project, payload).await {
        Ok((authority, _, _)) => Prepared::Authority(authority),
        Err(error) => Prepared::Refused(error),
    })
}

async fn authorize(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    authority: &AuthorityRequest,
) -> Result<(), String> {
    let actor = cairn_core::authorization::resolve_actor(orch, request)
        .await
        .ok_or("Denied: queue actions require an authenticated run.")?;
    let (decision, _) = cairn_core::authorization::authorize_recorded(&actor, authority).await?;
    match decision {
        AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. } => Ok(()),
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => Err(
            cairn_core::authorization::refusal_message(authority, reason),
        ),
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let (CairnResource::ProjectQueue { project }, ChangeMode::Patch) = (resource, item.mode) else {
        return Ok(None);
    };
    let fail = |error: String| build_failure(index, item, error);
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| fail("Queue action payload required.".into()))?;
    let (authority, ids, act) = request_for(orch, request, project, payload)
        .await
        .map_err(fail)?;
    if dry_run {
        return Ok(Some(format!("Would {}", authority.summary)));
    }
    authorize(orch, request, &authority).await.map_err(fail)?;

    let asker = asker(orch, request, project)
        .await
        .map_err(|_| fail(NO_THREAD.into()))?;
    let db = orch.db.for_project(project).await;
    let project_id =
        cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, project)
            .await
            .map_err(fail)?;
    let actor = cairn_core::authorization::resolve_actor(orch, request)
        .await
        .ok_or_else(|| fail("Denied: queue actions require an authenticated run.".into()))?;
    use cairn_core::internal::execution::placement::protection::{Actor, Mutation};
    let mutation = match act {
        Act::Move(position) => Mutation::Move {
            execution_id: ids[0].clone(),
            position,
        },
        Act::Park => Mutation::Park {
            execution_id: ids[0].clone(),
            parked: true,
        },
        Act::Unpark => Mutation::Park {
            execution_id: ids[0].clone(),
            parked: false,
        },
        Act::Unpin(memberships) => Mutation::Unpin {
            execution_ids: ids.clone(),
            membership_ids: Some(memberships),
        },
    };
    queue::apply_override(
        orch,
        Actor {
            provenance: serde_json::to_value(&actor.principal).map_err(|e| fail(e.to_string()))?,
            project_id: Some(project_id),
            thread_id: Some(asker.thread_id),
        },
        mutation,
    )
    .await
    .map_err(fail)?;
    Ok(Some(authority.summary))
}

#[cfg(test)]
mod payload_tests {
    use super::{parse, Act};
    use serde_json::json;

    #[test]
    fn each_action_is_one_execution_and_move_requires_a_positive_position() {
        assert_eq!(
            parse(&json!({"move":{"execution":"e","position":1}})).unwrap(),
            (vec!["e".into()], Act::Move(1))
        );
        assert_eq!(
            parse(&json!({"park":{"execution":"e"}})).unwrap(),
            (vec!["e".into()], Act::Park)
        );
        assert_eq!(
            parse(&json!({"unpark":{"execution":"e"}})).unwrap(),
            (vec!["e".into()], Act::Unpark)
        );
        assert_eq!(
            parse(&json!({"unpin":[1,2]})).unwrap(),
            (vec!["1".into(), "2".into()], Act::Unpin(Vec::new()))
        );
        assert_eq!(
            parse(&json!({"unpin":8214})).unwrap_err(),
            "unpin requires a nonempty list of issue numbers, for example {unpin:[8214]}."
        );
        for payload in [
            json!({"unpin":[]}),
            json!({"unpin":[1,1]}),
            json!({"unpin":[0]}),
            json!({"unpin":["1"]}),
            json!({"move":{"execution":"e","position":0}}),
            json!({"move":{"execution":"e","position":-1}}),
            json!({"move":{"execution":"e","position":1},"park":{"execution":"e"}}),
            json!({"order":["e"]}),
            json!({"park":{"execution":""}}),
        ] {
            assert!(parse(&payload).is_err(), "{payload}");
        }
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    use cairn_common::authorization::{
        AuthorityConstraintSet, AuthorityLifetimeKind, AuthorityProvenance,
    };
    use cairn_core::authorization::{issue_grant, resolve_actor, GrantIssue};
    use cairn_core::internal::execution::placement::{
        projection::Owner,
        scorer::{combine, ComparisonEvidence, SCORER, VERSION},
    };
    use cairn_core::internal::execution::queue::testing::{seed_execution, seed_job, seed_project};
    use serde_json::{json, Value};

    fn item(payload: Value) -> ChangeItem {
        ChangeItem {
            target: "cairn://p/p/queue".into(),
            mode: ChangeMode::Patch,
            payload: Some(payload),
        }
    }

    async fn grant(orch: &Orchestrator, request: &McpCallbackRequest, payload: &Value) {
        let (authority, _, _) = request_for(orch, request, "p", payload).await.unwrap();
        let actor = resolve_actor(orch, request).await.unwrap();
        issue_grant(
            &orch.db.local,
            GrantIssue {
                constraints: AuthorityConstraintSet::for_approval(
                    &authority,
                    authority.bind_act().as_ref(),
                    AuthorityLifetimeKind::Standing,
                )
                .unwrap(),
                request: authority,
                principal: actor.principal,
                audience: actor.audience,
                lifetime: AuthorityLifetimeKind::Standing,
                request_id: None,
                turn_id: None,
                session_id: None,
                expires_at: None,
                provenance: AuthorityProvenance {
                    issuer: "operator_prompt".into(),
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    }

    async fn apply(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        payload: Value,
    ) -> ResourceMutationResult<Option<String>> {
        dispatch(
            orch,
            request,
            0,
            &item(payload),
            false,
            &CairnResource::ProjectQueue {
                project: "p".into(),
            },
        )
        .await
    }

    #[tokio::test]
    async fn thread_queue_dispatch_resolves_named_protection_and_records_real_evidence() {
        let orch = crate::test_support::test_orchestrator(
            cairn_core::internal::storage::migrated_test_db("thread-queue-protection.db").await,
        );
        let db = &orch.db.local;
        cairn_core::threads::db_store::use_test_path(
            "queue-dispatch-own",
            orch.config_dir.join("queue-thread.db"),
        );
        seed_project(db).await;
        for (number, id) in [(1, "a"), (2, "b"), (3, "foreign")] {
            seed_execution(db, number, id).await;
        }
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('queue-dispatch-own','p','queue-dispatch-own',1,1),('queue-dispatch-other','p','queue-dispatch-other',1,1);
             UPDATE issues SET parent_thread_id='queue-dispatch-own' WHERE id IN ('i-a','i-b');
             UPDATE issues SET parent_thread_id='queue-dispatch-other' WHERE id='i-foreign';",
        )
        .await
        .unwrap();
        seed_job(db, "a", "asking", "pending").await;
        db.execute_script(
            "UPDATE jobs SET thread_id='queue-dispatch-own',node_name='Thread',uri_segment='thread' WHERE id='asking';
             UPDATE runs SET issue_id='i-a',project_id='p' WHERE id='r-asking';"
        ).await.unwrap();
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            // Deliberately forged display context: the run's job owns authority.
            thread_id: Some("queue-dispatch-other".into()),
            cwd: "/tmp".into(),
            run_id: Some("r-asking".into()),
            tool: "write".into(),
            payload: json!({"actor":"operator","thread_id":"queue-dispatch-other"}),
            tool_use_id: None,
            origin: None,
        };
        queue::read(&orch).await.unwrap();
        // The visible reason follows only this execution's current membership.
        db.execute_script(
            "INSERT INTO queue_placements(id,execution_id,membership_id,status,reason)
             SELECT 'resource-applied','a',membership_id,'applied','Ranked by pairwise v1'
             FROM run_queue WHERE execution_id='a';
             UPDATE queue_placement_jobs SET state='completed';
             UPDATE queue_placement_jobs SET id='resource-insertion',state='pending'
             WHERE kind='insertion' AND execution_id='a'
               AND membership_id=(SELECT membership_id FROM run_queue WHERE execution_id='a');",
        )
        .await
        .unwrap();
        for state in ["pending", "leased", "completed"] {
            db.execute(
                "UPDATE queue_placement_jobs SET state=?1 WHERE id='resource-insertion'",
                [state],
            )
            .await
            .unwrap();
            let view = crate::queue::view(&orch).await.unwrap();
            let a = view
                .items
                .iter()
                .find(|row| row.item.execution_id == "a")
                .unwrap();
            assert_eq!(
                a.placement_reason.as_deref(),
                Some(if state == "completed" {
                    "Ranked by pairwise v1"
                } else {
                    "ranking pending"
                })
            );
            let b = view
                .items
                .iter()
                .find(|row| row.item.execution_id == "b")
                .unwrap();
            assert_eq!(b.placement_reason, None);
            assert!(crate::queue::render(&view).contains(a.placement_reason.as_ref().unwrap()));
        }
        db.execute_script(
            "UPDATE queue_placement_jobs SET state='pending',membership_id='old-membership'
             WHERE id='resource-insertion';",
        )
        .await
        .unwrap();
        let view = crate::queue::view(&orch).await.unwrap();
        assert_eq!(
            view.items
                .iter()
                .find(|row| row.item.execution_id == "a")
                .unwrap()
                .placement_reason
                .as_deref(),
            Some("Ranked by pairwise v1")
        );
        db.execute_script(
            "UPDATE queue_placement_jobs SET kind='rescore',
             membership_id=(SELECT membership_id FROM run_queue WHERE execution_id='a')
             WHERE id='resource-insertion';",
        )
        .await
        .unwrap();
        let view = crate::queue::view(&orch).await.unwrap();
        assert_eq!(
            view.items
                .iter()
                .find(|row| row.item.execution_id == "a")
                .unwrap()
                .placement_reason
                .as_deref(),
            Some("Ranked by pairwise v1")
        );
        let foreign = json!({"move":{"execution":"foreign","position":1}});
        let error = apply(&orch, &request, foreign).await.unwrap_err();
        assert!(error.error.contains("own thread"), "{}", error.error);
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap(),
            Some(0)
        );

        // Put A before B without assuming the baseline's tie-breaking order.
        let move_a = json!({"move":{"execution":"a","position":1}});
        assert!(
            apply(&orch, &request, move_a.clone()).await.is_err(),
            "own-thread ownership alone must not bypass operator approval"
        );
        grant(&orch, &request, &move_a).await;
        apply(&orch, &request, move_a).await.unwrap();

        let owner = Owner {
            project_id: "p".into(),
            thread_id: Some("queue-dispatch-own".into()),
        };
        let snapshot = queue::placement_snapshot(&orch, &owner).await.unwrap();
        let a = &snapshot.texts["a"];
        let b = &snapshot.texts["b"];
        let (outcome, sums, margin, reason) = combine([0.8, 0.1, 0.1], [0.1, 0.8, 0.1]);
        let evidence = ComparisonEvidence {
            scorer: SCORER.into(),
            version: VERSION,
            context_version: snapshot.context.version.clone(),
            a: a.issue_id.clone(),
            b: b.issue_id.clone(),
            a_text_hash: a.text_hash.clone(),
            b_text_hash: b.text_hash.clone(),
            forward_input: snapshot.context.render(a, b),
            reverse_input: snapshot.context.render(b, a),
            forward: json!({"probabilities":[0.8,0.1,0.1]}),
            reverse: json!({"probabilities":[0.1,0.8,0.1]}),
            mapped_sums: Some(sums),
            margin: Some(margin),
            outcome,
            reason: reason.into(),
        };
        db.execute(
            "INSERT INTO queue_comparisons
             (id,project_id,owner_key,execution_id,membership_id,issue_a,issue_b,
              text_hash_a,text_hash_b,context_version,scorer,scorer_version,payload)
             SELECT 'actual-a-before-b','p',owner_key,execution_id,membership_id,
              ?1,?2,?3,?4,?5,?6,?7,?8 FROM run_queue WHERE execution_id='a'",
            cairn_db::turso::params![
                evidence.a.clone(),
                evidence.b.clone(),
                evidence.a_text_hash.clone(),
                evidence.b_text_hash.clone(),
                evidence.context_version.clone(),
                evidence.scorer.clone(),
                i64::from(evidence.version),
                serde_json::to_string(&evidence).unwrap()
            ],
        )
        .await
        .unwrap();

        let move_b = json!({"move":{"execution":"b","position":1}});
        grant(&orch, &request, &move_b).await;
        apply(&orch, &request, move_b).await.unwrap();
        let expected_actor =
            serde_json::to_value(resolve_actor(&orch, &request).await.unwrap().principal).unwrap();
        let audit: Value = serde_json::from_str(&db.query_text(
            "SELECT actor_json FROM queue_overrides WHERE execution_id='b' AND operation='move'", ()
        ).await.unwrap().unwrap()).unwrap();
        assert_eq!(audit, expected_actor);
        assert_eq!(audit["run_id"], "r-asking");
        let contradicted: Vec<String> = serde_json::from_str(&db.query_text(
            "SELECT comparison_ids_json FROM queue_overrides WHERE execution_id='b' AND operation='move'", ()
        ).await.unwrap().unwrap()).unwrap();
        assert_eq!(contradicted, vec!["actual-a-before-b"]);

        let unpin_a = json!({"unpin":[1]});
        grant(&orch, &request, &unpin_a).await;
        apply(&orch, &request, unpin_a.clone()).await.unwrap();
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM queue_position_locks WHERE execution_id='a'",
                ()
            )
            .await
            .unwrap(),
            Some(0)
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM queue_position_locks WHERE execution_id='b'",
                ()
            )
            .await
            .unwrap(),
            Some(1)
        );
        assert!(apply(&orch, &request, unpin_a)
            .await
            .unwrap_err()
            .error
            .contains("found 0"));

        // Two current protected memberships of one issue must not be guessed at.
        db.execute_script(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,lifecycle,released_at)
               VALUES('b-peer','recipe-default','i-b','p','running',1,2,'pending',1);",
        )
        .await
        .unwrap();
        queue::read(&orch).await.unwrap();
        let pin_peer = json!({"move":{"execution":"b-peer","position":1}});
        grant(&orch, &request, &pin_peer).await;
        apply(&orch, &request, pin_peer).await.unwrap();
        let before = db
            .query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
            .await
            .unwrap();
        assert!(apply(&orch, &request, json!({"unpin":[2]}))
            .await
            .unwrap_err()
            .error
            .contains("found 2"));
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap(),
            before
        );

        // A prepared approval is not ownership: dispatch resolves the new parent.
        let move_peer = json!({"move":{"execution":"b-peer","position":2}});
        grant(&orch, &request, &move_peer).await;
        let stale_actor = cairn_core::internal::execution::placement::protection::Actor {
            provenance: expected_actor.clone(),
            project_id: Some("p".into()),
            thread_id: Some("queue-dispatch-own".into()),
        };
        let membership = db
            .query_text(
                "SELECT membership_id FROM run_queue WHERE execution_id='b-peer'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        let protected_before = db
            .query_text(
                "SELECT json_array(execution_id,project_id,owner_key,membership_id,actor_json,created_at,payload) FROM queue_position_locks WHERE execution_id='b-peer'",
                (),
            )
            .await
            .unwrap();
        db.execute_script(
            "UPDATE issues SET parent_thread_id='queue-dispatch-other' WHERE id='i-b';",
        )
        .await
        .unwrap();
        // Bypass dispatch with authority captured before reparenting: the shared
        // primitive must refresh ownership under its queue lock before any write.
        use cairn_core::internal::execution::placement::protection::Mutation;
        for mutation in [
            Mutation::Move {
                execution_id: "b-peer".into(),
                position: 2,
            },
            Mutation::Unpin {
                execution_ids: vec!["b-peer".into()],
                membership_ids: Some(vec![membership.clone()]),
            },
        ] {
            let error = queue::apply_override(&orch, stale_actor.clone(), mutation)
                .await
                .unwrap_err();
            assert!(error.contains("own project's thread slice"), "{error}");
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                    .await
                    .unwrap(),
                before
            );
            assert_eq!(
                db.query_text(
                    "SELECT json_array(execution_id,project_id,owner_key,membership_id,actor_json,created_at,payload) FROM queue_position_locks WHERE execution_id='b-peer'",
                    ()
                )
                .await
                .unwrap(),
                protected_before
            );
            assert_eq!(
                db.query_text(
                    "SELECT membership_id FROM run_queue WHERE execution_id='b-peer'",
                    ()
                )
                .await
                .unwrap(),
                Some(membership.clone())
            );
        }
        assert!(apply(&orch, &request, move_peer)
            .await
            .unwrap_err()
            .error
            .contains("own thread"));
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap(),
            before
        );
    }
}
