//! A reviewed artifact written through the artifact write handler wakes the
//! node that reviews it, exactly once, whoever wrote it. These drive the
//! engine's review edge through the callback surface, so they sit with the
//! handler; the review topology is core's test-utils fixture.

use cairn_core::internal::orchestrator::attention_push::latest_push_fingerprint;
use cairn_core::internal::orchestrator::attention_push::stamp_delivered;
use cairn_core::internal::orchestrator::attention_push::Wake;
use cairn_core::internal::orchestrator::lifecycle::review_push_testing::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::{LocalDb, RowExt};

/// Who edits the child's plan: the parent coordinator's run, the builder's own
/// run, or the desktop operator, whose request carries no run.
enum PlanEditor {
    Parent,
    Builder,
    Operator,
}

/// The review fixture with a parent: issue `i-rev` hangs from coordinator
/// `j-coord` (on its own issue, with run `r-coord`) through the parent edge,
/// `j-watch` subscribes to it as a second watcher, and builder `j-prod` holds
/// an unconfirmed plan that both have already been told about and read.
async fn seed_reviewed_plan() -> Orchestrator {
    let orch = seed_plan_under_parent().await;
    run_review_push(&orch).await;
    for recipient in ["j-coord", "j-watch"] {
        let told = pending(&orch, recipient).await;
        assert_eq!(told.len(), 1, "{recipient} is told of the builder's plan");
        stamp_delivered(&orch.db.local, &[told[0].id.clone()], "ev-read")
            .await
            .unwrap();
    }
    orch
}

/// Patch the plan through the artifact write door as `editor`. The caller runs
/// the readiness edge, so two edits can land before any push for the first.
async fn edit_plan_as(orch: &Orchestrator, editor: PlanEditor) {
    let run_id = match editor {
        PlanEditor::Parent => Some("r-coord".to_string()),
        PlanEditor::Builder => Some("r-prod".to_string()),
        PlanEditor::Operator => None,
    };
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().to_string(),
        run_id,
        tool: "write".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    crate::handlers::comments_artifacts::write_artifact_change(
        orch,
        &request,
        "prj",
        7,
        1,
        "builder",
        None,
        Some("plan"),
        &serde_json::json!({"content": "Do it, and keep the merge gated on the base."}),
        true,
        false,
        None,
    )
    .await
    .expect("the plan patch is stored");
}

async fn plan_head_writer(db: &LocalDb) -> Option<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT written_by_job_id FROM artifacts
                      WHERE job_id = 'j-prod' AND output_name = 'plan'
                      ORDER BY version DESC LIMIT 1",
                    (),
                )
                .await?;
            rows.next().await?.unwrap().opt_text(0)
        })
    })
    .await
    .unwrap()
}

/// A reviewer that writes into its child's artifact made the new reviewable
/// state, so it is not woken with "ready for review" about its own edit. Every
/// other watcher still is.
#[tokio::test]
async fn the_parent_that_edits_its_childs_artifact_is_not_told_of_its_own_edit() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Parent).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await.as_deref(),
        Some("j-coord"),
        "the version records the job whose run wrote it"
    );
    assert!(
        pending(&orch, "j-coord").await.is_empty(),
        "the editing parent gets no review push for its own edit"
    );
    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(watcher.len(), 1, "the other watcher is told of the edit");
    assert!(watcher[0].wake.wakes_idle());
    assert_eq!(watcher[0].content_ref, "cairn://p/prj/7/1/builder/plan");
}

/// The builder revising its own artifact is the case the review push exists
/// for: the parent is woken as it always was.
#[tokio::test]
async fn the_builder_revising_its_own_artifact_still_wakes_the_parent() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Builder).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await.as_deref(),
        Some("j-prod")
    );
    for recipient in ["j-coord", "j-watch"] {
        assert_eq!(
            pending(&orch, recipient).await.len(),
            1,
            "{recipient} is woken for the builder's revision"
        );
    }
    assert!(pending(&orch, "j-prod").await.is_empty());
}

/// The builder revises its plan and, before any push for that revision exists,
/// the parent patches one sentence. The head is the parent's, but the change
/// since the parent was last told is not all its own: it has not been shown
/// the builder's revision, so it is woken (to read the head, which holds both).
#[tokio::test]
async fn a_parent_edit_over_an_unseen_builder_revision_still_wakes_the_parent() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Builder).await;
    edit_plan_as(&orch, PlanEditor::Parent).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await.as_deref(),
        Some("j-coord")
    );
    let parent = pending(&orch, "j-coord").await;
    assert_eq!(
        parent.len(),
        1,
        "the parent hears of the builder's revision it never saw"
    );
    assert_eq!(parent[0].content_ref, "cairn://p/prj/7/1/builder/plan");
    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
}

/// The operator editing from the desktop is a different principal from the
/// parent, even when the edit is made on its behalf: the parent did not make
/// the change and must hear of it.
#[tokio::test]
async fn an_operator_edit_from_the_desktop_still_wakes_the_parent() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Operator).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await,
        None,
        "a write with no agent run records no writer"
    );
    for recipient in ["j-coord", "j-watch"] {
        assert_eq!(
            pending(&orch, recipient).await.len(),
            1,
            "{recipient} is woken for the operator's edit"
        );
    }
}

const PLAN_URI: &str = "cairn://p/prj/7/1/builder/plan";

/// A builder that messages its parent and revises its handed-off artifact in
/// one turn wakes the parent once, in either order: the review rides along
/// with the message, and the one delivery names the artifact. A watcher the
/// builder did not message is still woken.
#[tokio::test]
async fn an_update_messaged_in_the_same_turn_rides_along_with_the_message() {
    for message_first in [true, false] {
        let orch = seed_reviewed_plan().await;
        builder_turn(&orch).await;
        let direct = if message_first {
            let key = builder_messages_parent(&orch, "m-turn", 200).await;
            edit_plan_as(&orch, PlanEditor::Builder).await;
            key
        } else {
            edit_plan_as(&orch, PlanEditor::Builder).await;
            builder_messages_parent(&orch, "m-turn", 200).await
        };
        run_review_push(&orch).await;

        assert_eq!(
            waking_keys(&orch, "j-coord").await,
            vec![direct],
            "the message is the parent's only wake (message first: {message_first})"
        );
        let delivery = pending(&orch, "j-coord").await;
        let review = delivery
            .iter()
            .find(|push| push.key == REVIEW_KEY)
            .expect("the update is still delivered to the parent");
        assert_eq!(review.wake, Wake::Passive);
        assert_eq!(
            review.content_ref, PLAN_URI,
            "the delivery that carries the message names the updated artifact"
        );
        assert_eq!(
            delivery.len(),
            2,
            "the message and the update, nothing else"
        );

        let watcher = pending(&orch, "j-watch").await;
        assert_eq!(watcher.len(), 1);
        assert_eq!(
            watcher[0].wake,
            Wake::Wake,
            "an unmessaged watcher is woken"
        );
    }
}

/// A builder that silently changes its PR is what a reviewer most needs to
/// hear about: with no message in the turn that made the change (including
/// one sent in an earlier turn), the parent is woken once.
#[tokio::test]
async fn an_update_without_a_message_in_its_turn_wakes_the_parent_once() {
    let orch = seed_reviewed_plan().await;
    let earlier = builder_messages_parent(&orch, "m-earlier", 50).await;
    stamp_delivered(
        &orch.db.local,
        &[pending(&orch, "j-coord").await[0].id.clone()],
        "ev-earlier",
    )
    .await
    .unwrap();
    builder_turn(&orch).await;
    edit_plan_as(&orch, PlanEditor::Builder).await;
    run_review_push(&orch).await;

    assert!(!waking_keys(&orch, "j-coord").await.contains(&earlier));
    assert_eq!(waking_keys(&orch, "j-coord").await, vec![REVIEW_KEY]);
    let parent = pending(&orch, "j-coord").await;
    assert_eq!(parent.len(), 1);
    assert_eq!(parent[0].content_ref, PLAN_URI);
}

/// The parent has already started the turn the message woke (the message is
/// delivered) when the builder's update lands: the update waits for the
/// parent's next tool boundary or resume and does not start a turn of its own.
#[tokio::test]
async fn an_update_landing_mid_turn_on_the_message_starts_no_second_turn() {
    let orch = seed_reviewed_plan().await;
    builder_turn(&orch).await;
    builder_messages_parent(&orch, "m-turn", 200).await;
    let message = pending(&orch, "j-coord").await;
    stamp_delivered(&orch.db.local, &[message[0].id.clone()], "ev-parent-turn")
        .await
        .unwrap();
    edit_plan_as(&orch, PlanEditor::Builder).await;
    run_review_push(&orch).await;

    assert!(
        waking_keys(&orch, "j-coord").await.is_empty(),
        "nothing pending wakes the parent again"
    );
    let parent = pending(&orch, "j-coord").await;
    assert_eq!(parent.len(), 1, "the update is still owed to the parent");
    assert_eq!(parent[0].key, REVIEW_KEY);
    assert_eq!(parent[0].wake, Wake::Passive);
}

/// Use the artifact writer's actual declared contract, rather than inserting an
/// unconfirmed row that an ungated writer could never produce.
async fn gated_output_fixture(name: &str, policy: &str) -> (Orchestrator, String) {
    let db = test_db().await;
    seed(&db, "initial").await;
    let yaml = cairn_core::internal::execution::report_resolution::REPORT_RECIPE_YAML
        .replace("artifactType: summary", &format!("artifactType: {name}"))
        .replace("confirmPolicy: user", &format!("confirmPolicy: {policy}"));
    let recipe = cairn_core::models::RecipeFile::from_yaml(&yaml)
        .unwrap()
        .into_recipe(None, Some("p-rev".into()));
    let worker = recipe
        .nodes
        .iter()
        .find(|node| node.node_type == cairn_core::models::RecipeNodeType::Agent)
        .unwrap()
        .id
        .clone();
    let snapshot = cairn_core::models::ExecutionSnapshot::new(
        cairn_core::models::RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        cairn_core::models::TriggerContext {
            issue_id: Some("i-rev".into()),
            project_id: "p-rev".into(),
            trigger_type: cairn_core::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    db.execute(
        "UPDATE executions SET snapshot=?1 WHERE id='e-rev'",
        (snapshot.to_json().unwrap(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id=?1, branch=NULL WHERE id='j-prod'",
        (worker,),
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
           VALUES('review-thread','p-rev','reviews','active','none',1,1);
         UPDATE issues SET parent_thread_id='review-thread', parent_issue_id=NULL, parent_job_id=NULL WHERE id='i-rev';",
    )
    .await
    .unwrap();
    let owner = cairn_core::threads::ensure_thread_session(&db, "review-thread")
        .await
        .unwrap();
    (test_orchestrator(db), owner)
}

async fn write_declared_review_output(orch: &Orchestrator, name: &str, task: Option<&str>) {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        run_id: Some("r-prod".into()),
        tool: "write".into(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    crate::handlers::comments_artifacts::write_artifact_change(
        orch,
        &request,
        "prj",
        7,
        1,
        "builder",
        task,
        Some(name),
        &if task.is_some() {
            serde_json::json!({"content": "Measured result"})
        } else {
            serde_json::json!({"result": "Measured result"})
        },
        false,
        false,
        None,
    )
    .await
    .expect("declared output is written through the real artifact door");
}

async fn review_row_count(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM attention_pushes WHERE key='review:cairn://p/prj/7'",
                        (),
                    )
                    .await?;
                rows.next().await?.unwrap().i64(0)
            })
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn gated_report_and_arbitrary_declared_output_wake_thread_then_confirmation_stays_quiet() {
    for name in ["report", "measurement-summary"] {
        let (orch, owner) = gated_output_fixture(name, "user").await;
        write_declared_review_output(&orch, name, None).await;
        run_review_push(&orch).await;
        let first = pending(&orch, &owner).await;
        assert_eq!(
            first.len(),
            1,
            "{name}: the thread that can confirm is told"
        );
        assert_eq!(first[0].key, REVIEW_KEY);
        assert_eq!(first[0].wake, Wake::Wake);
        assert_eq!(
            first[0].content_ref,
            format!("cairn://p/prj/7/1/builder/{name}")
        );
        assert!(pending(&orch, "j-prod").await.is_empty());
        // Other explicit subscribers may also receive this review. Deliver all
        // copies before confirmation so a new receipt cannot hide in coalescing.
        for recipient in [owner.as_str(), "j-watch"] {
            let rows = pending(&orch, recipient).await;
            let ids = rows.iter().map(|p| p.id.clone()).collect::<Vec<_>>();
            stamp_delivered(&orch.db.local, &ids, "ev-output-read")
                .await
                .unwrap();
        }
        let before = review_row_count(&orch).await;
        let operator = cairn_core::internal::execution::checkpoints::Confirmer::Operator(
            cairn_common::identity::PrincipalRef::Machine {
                device_id: "test-desktop".into(),
            },
        );
        cairn_core::internal::execution::checkpoints::confirm_gated_artifact(
            &orch, "j-prod", &operator, None,
        )
        .await
        .expect("the operator confirms the declared output");
        run_review_push(&orch).await;
        assert_eq!(
            review_row_count(&orch).await,
            before,
            "{name}: confirmation mints no review"
        );
        assert!(pending(&orch, &owner).await.is_empty());
    }
}

#[tokio::test]
async fn user_gated_orphan_does_not_wake_an_unrelated_subscriber() {
    let (orch, owner) = gated_output_fixture("report", "user").await;
    orch.db
        .local
        .execute(
            "UPDATE issues SET parent_thread_id=NULL WHERE id='i-rev'",
            (),
        )
        .await
        .unwrap();
    write_declared_review_output(&orch, "report", None).await;
    run_review_push(&orch).await;
    assert_eq!(
        review_row_count(&orch).await,
        0,
        "only the operator can confirm this orphan"
    );
    assert!(pending(&orch, &owner).await.is_empty());
    assert!(pending(&orch, "j-watch").await.is_empty());
}

#[tokio::test]
async fn auto_node_output_and_task_return_are_confirmed_and_never_reviewable() {
    let (orch, owner) = gated_output_fixture("report", "auto").await;
    write_declared_review_output(&orch, "report", None).await;
    orch.db.local.execute_script(
        "INSERT INTO jobs(id,project_id,issue_id,execution_id,parent_job_id,status,uri_segment,node_name,created_at,updated_at)
           VALUES('j-task-return','p-rev','i-rev','e-rev','j-prod','complete','probe','probe',1,1);"
    ).await.unwrap();
    write_declared_review_output(&orch, "return", Some("probe")).await;
    let flags = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(
            "SELECT confirmed FROM artifacts WHERE job_id IN ('j-prod','j-task-return')", ()
        ).await?;
                let mut flags = Vec::new();
                while let Some(row) = rows.next().await? {
                    flags.push(row.i64(0)?);
                }
                Ok::<_, cairn_core::internal::storage::DbError>(flags)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        flags,
        vec![1, 1],
        "both real writers persist ungated output confirmed"
    );
    // Older delegated returns were stored unconfirmed despite having no gate.
    orch.db
        .local
        .execute(
            "UPDATE artifacts SET confirmed=0 WHERE job_id='j-task-return'",
            (),
        )
        .await
        .unwrap();
    assert!(
        !has_reviewable_artifact(&orch.db.local, "prj", 7, "j-task-return")
            .await
            .unwrap(),
        "an unconfirmed historical return is not a confirmation gate"
    );
    run_review_push(&orch).await;
    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    assert_eq!(review_row_count(&orch).await, 0);
    assert!(pending(&orch, &owner).await.is_empty());
}

#[tokio::test]
async fn pending_report_head_is_rearmed_once_across_two_boots_even_after_delivery() {
    let (orch, owner) = gated_output_fixture("report", "user").await;
    write_declared_review_output(&orch, "report", None).await;
    write_declared_review_output(&orch, "report", None).await;
    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    let first = pending(&orch, &owner).await;
    assert_eq!(first.len(), 1, "only the pending chain head is offered");
    assert_eq!(first[0].content_ref, "cairn://p/prj/7/1/builder/report");
    assert_eq!(first[0].wake, Wake::Wake);
    let fingerprint = latest_push_fingerprint(&orch.db.local, &owner, REVIEW_KEY)
        .await
        .unwrap()
        .flatten()
        .unwrap();
    assert!(fingerprint.starts_with("artifact:2:"), "{fingerprint}");
    for recipient in [owner.as_str(), "j-watch"] {
        let ids = pending(&orch, recipient)
            .await
            .into_iter()
            .map(|p| p.id)
            .collect::<Vec<_>>();
        stamp_delivered(&orch.db.local, &ids, "ev-boot-one")
            .await
            .unwrap();
    }
    let before = review_row_count(&orch).await;
    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    assert!(
        pending(&orch, &owner).await.is_empty(),
        "the delivered fingerprint survives the next boot"
    );
    assert_eq!(review_row_count(&orch).await, before);
}

#[tokio::test]
async fn user_gated_report_routes_to_its_node_parent() {
    let (orch, thread_owner) = gated_output_fixture("report", "user").await;
    orch.db
        .local
        .execute(
            "UPDATE issues SET parent_thread_id=NULL, parent_issue_id='i-watch-parent', parent_job_id='j-watch' WHERE id='i-rev'",
            (),
        )
        .await
        .unwrap();
    write_declared_review_output(&orch, "report", None).await;
    run_review_push(&orch).await;
    let reviews = pending(&orch, "j-watch").await;
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].wake, Wake::Wake);
    assert_eq!(reviews[0].content_ref, "cairn://p/prj/7/1/builder/report");
    assert!(pending(&orch, &thread_owner).await.is_empty());
    assert!(pending(&orch, "j-prod").await.is_empty());
}
