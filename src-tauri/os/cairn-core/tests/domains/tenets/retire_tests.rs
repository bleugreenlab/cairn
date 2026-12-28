use cairn_core_base::services::testing::CapturingEmitter;
use cairn_core_base::storage::LocalDb;
use cairn_tenets::testing::*;
use cairn_tenets::*;

const CHANNELS: &str = "t-channels";
const REASON: &str = "a finished merge report, not a rule";

async fn sessions(name: &str) -> LocalDb {
    let db = fixture(name).await;
    db.execute_script(
        "INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
           VALUES ('j-channels', 't-channels', 'p', 'thread', 'thread', 'running', 1, 1, 'thread');
         INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
           VALUES ('r-design', 'j-design', 'p', 'live', 1, 1);
         INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
           VALUES ('r-channels', 'j-channels', 'p', 'live', 1, 1);",
    )
    .await
    .unwrap();
    db
}

async fn approved(db: &LocalDb, statement: &str, structure: Structure) -> i64 {
    let number = propose_structured(
        db,
        &CapturingEmitter::new(),
        10,
        &design(),
        proposal(statement),
        structure,
    )
    .await
    .unwrap()
    .number;
    answer_with(db, number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    number
}

fn under(parent: i64) -> Structure {
    Structure {
        parent: Some(Some(parent)),
        ..Structure::default()
    }
}

async fn retire_as(db: &LocalDb, number: i64, thread: &str, reason: &str) -> Result<i64, String> {
    propose_retirement(
        db,
        &CapturingEmitter::new(),
        40,
        PROJECT,
        number,
        thread,
        &design().principal,
        reason,
    )
    .await
}

async fn numbers(db: &LocalDb, filter: TenetFilter) -> Vec<i64> {
    list(db, PROJECT, &filter)
        .await
        .unwrap()
        .iter()
        .map(|view| view.row.number)
        .collect()
}

async fn with_status(db: &LocalDb, status: &str) -> Vec<i64> {
    numbers(db, status_filter(Some(status)).unwrap()).await
}

async fn tree_numbers(db: &LocalDb, parent: TreeParent) -> Vec<i64> {
    tree(db, PROJECT, parent, 0, None)
        .await
        .unwrap()
        .nodes
        .iter()
        .map(|node| node.number)
        .collect()
}

async fn orientation_roots(db: &LocalDb) -> Vec<i64> {
    db.query_all(
        cairn_core::internal::orchestrator::session::PROJECT_ROOTS_SQL,
        (PROJECT.to_string(), 31_i64),
        |row| cairn_core_base::storage::RowExt::i64(row, 0),
    )
    .await
    .unwrap()
}

async fn messages(db: &LocalDb) -> Vec<String> {
    db.query_all("SELECT content FROM messages ORDER BY rowid", (), |row| {
        cairn_core_base::storage::RowExt::text(row, 0)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_retirement_waits_for_the_operator_and_no_leaves_the_tenet_in_force() {
    let db = sessions("tenet-retire-waits.db").await;
    let number = approved(&db, "Old report.", Structure::default()).await;
    let revision = retire_as(&db, number, CHANNELS, "  a finished\nreport ")
        .await
        .unwrap();

    let pending = view(&db, number).await;
    assert_eq!(pending.row.status, TenetStatus::Approved);
    let waiting = pending.rewording.unwrap();
    assert!(waiting.proposed_retire);
    assert_eq!(waiting.statement, "Old report.");
    assert_eq!(waiting.reason.as_deref(), Some("a finished report"));
    assert_eq!(waiting.by_thread_id.as_deref(), Some(CHANNELS));
    assert_eq!(with_status(&db, "pending").await, vec![number]);
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 1);
    assert_eq!(tree_numbers(&db, TreeParent::Unfiled).await, vec![number]);
    assert!(retire_as(&db, number, DESIGN, REASON)
        .await
        .unwrap_err()
        .contains("already awaits the operator"));
    assert!(
        answer_with(&db, number, at_revision(Verdict::Yes, human(), 1))
            .await
            .unwrap_err()
            .contains("a retirement of tenet"),
        "an answer to another revision never retires"
    );

    let answered = answer_with(&db, number, at_revision(Verdict::No, human(), revision))
        .await
        .unwrap();
    assert_eq!(answered.tenet.status, TenetStatus::Approved);
    assert!(answered.wake.is_some() && answered.requester_wake.is_some());
    let kept = view(&db, number).await;
    assert!(kept.rewording.is_none());
    assert!(kept.retirement().is_none());
    assert_eq!(
        kept.revisions.last().unwrap().state,
        RevisionState::Declined
    );
    assert_eq!(kept.row.verdict, Some(Verdict::Yes));
    assert_eq!(tree_numbers(&db, TreeParent::Unfiled).await, vec![number]);
    assert!(with_status(&db, "retired").await.is_empty());
}

#[tokio::test]
async fn yes_and_your_call_retire_and_take_the_tenet_out_of_every_active_view() {
    for (index, verdict) in [Verdict::Yes, Verdict::YourCall].into_iter().enumerate() {
        let db = sessions(&format!("tenet-retire-{index}.db")).await;
        let number = approved(
            &db,
            "Old report.",
            Structure {
                root: Some(true),
                governs: Some(vec![Governs {
                    kind: GovernsKind::Crate,
                    target: "cairn-core".into(),
                }]),
                ..Structure::default()
            },
        )
        .await;
        let governs = || TenetFilter {
            governs: Some("cairn-core".into()),
            ..TenetFilter::default()
        };
        assert_eq!(tree_numbers(&db, TreeParent::Root).await, vec![number]);
        assert_eq!(orientation_roots(&db).await, vec![number]);
        assert_eq!(numbers(&db, governs()).await, vec![number]);

        let revision = retire_as(&db, number, CHANNELS, REASON).await.unwrap();
        let answered = answer_with(&db, number, at_revision(verdict, human(), revision))
            .await
            .unwrap();
        assert_eq!(answered.tenet.status, TenetStatus::Retired);
        assert_eq!(
            (answered.wake.as_deref(), answered.requester_wake.as_deref()),
            (Some("j-design"), Some("j-channels")),
            "the proposer and the requester each hear the verdict"
        );

        assert!(tree_numbers(&db, TreeParent::Root).await.is_empty());
        assert!(orientation_roots(&db).await.is_empty());
        assert!(tree_numbers(&db, TreeParent::Unfiled).await.is_empty());
        assert!(numbers(&db, governs()).await.is_empty());
        assert!(with_status(&db, "approved").await.is_empty());
        assert!(with_status(&db, "pending").await.is_empty());
        assert_eq!(with_status(&db, "retired").await, vec![number]);
        assert_eq!(with_status(&db, "log").await, vec![number]);

        let retired = view(&db, number).await;
        assert_eq!(
            retired.row.verdict,
            Some(Verdict::Yes),
            "its own verdict stands"
        );
        let retirement = retired.retirement().unwrap();
        assert_eq!(retirement.verdict, Some(verdict));
        assert_eq!(retirement.reason.as_deref(), Some(REASON));
        let views = vec![retired.clone()];
        assert_eq!(
            evidence::candidates::approved_as_of(&views, 19).len(),
            0,
            "not yet approved"
        );
        db.execute(
            "UPDATE tenet_revisions SET answered_at = 60 WHERE proposed_retire = 1",
            (),
        )
        .await
        .unwrap();
        let views = vec![view(&db, number).await];
        assert_eq!(evidence::candidates::approved_as_of(&views, 50).len(), 1);
        assert_eq!(evidence::candidates::approved_as_of(&views, 60).len(), 0);

        assert!(retire_as(&db, number, DESIGN, REASON)
            .await
            .unwrap_err()
            .contains("already retired"));
        assert!(amend_as(&db, number, DESIGN, reworded("Again.", "retry"))
            .await
            .unwrap_err()
            .contains("is retired"));
        amend_as(&db, number, DESIGN, added("Postscript.", "note"))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_proposer_retiring_its_own_tenet_is_told_once() {
    let db = sessions("tenet-retire-own.db").await;
    let number = approved(&db, "Old report.", Structure::default()).await;
    let before = messages(&db).await.len();
    let revision = retire_as(&db, number, DESIGN, REASON).await.unwrap();
    let answered = answer_with(&db, number, at_revision(Verdict::Yes, human(), revision))
        .await
        .unwrap();
    assert_eq!(answered.wake.as_deref(), Some("j-design"));
    assert_eq!(answered.requester_wake, None);
    let sent = messages(&db).await;
    assert_eq!(sent.len(), before + 1);
    assert!(
        sent[before].contains("your request to retire"),
        "{}",
        sent[before]
    );
    assert!(sent[before].contains(REASON));
}

#[tokio::test]
async fn retiring_a_parent_unfiles_its_children_and_asks_for_their_review() {
    let db = sessions("tenet-retire-children.db").await;
    let parent = approved(&db, "Parent.", Structure::default()).await;
    let child = approved(&db, "Child.", under(parent)).await;
    let grandchild = approved(&db, "Grandchild.", under(child)).await;
    let pending = propose_structured(
        &db,
        &CapturingEmitter::new(),
        10,
        &design(),
        proposal("Pending child."),
        under(parent),
    )
    .await
    .unwrap()
    .number;
    let revision = retire_as(&db, parent, DESIGN, REASON).await.unwrap();
    assert_eq!(
        view(&db, parent)
            .await
            .tree
            .cascade_impact
            .unwrap()
            .affected_children,
        vec![child],
        "the operator sees which children a yes unfiles"
    );
    let answered = answer_with(&db, parent, at_revision(Verdict::Yes, human(), revision))
        .await
        .unwrap();
    assert_eq!(answered.cascade_wakes, vec!["j-design".to_string()]);

    let unfiled = view(&db, child).await;
    assert_eq!(unfiled.tree.place.placement, Placement::Unfiled);
    assert_eq!(
        unfiled
            .tree
            .place
            .needs_subtree_review
            .unwrap()
            .cause_number,
        parent
    );
    assert_eq!(
        (
            unfiled.row.structure.parent_tenet_id,
            unfiled.row.structure.placed_at,
            unfiled.row.structure.placed_by_thread_id
        ),
        (None, None, None),
        "an unfiled child no longer counts as placed"
    );
    let below = view(&db, grandchild).await.tree.place;
    assert_eq!(below.parent_number, Some(child));
    assert!(below.needs_subtree_review.is_none(), "only direct children");
    let waiting = view(&db, pending).await;
    assert_eq!(waiting.row.structure.parent_tenet_id, None);
    assert!(waiting.tree.place.needs_subtree_review.is_none());
    assert_eq!(tree_numbers(&db, TreeParent::Unfiled).await, vec![child]);
}

#[tokio::test]
async fn the_requester_or_the_proposer_withdraws_a_waiting_retirement() {
    let db = fixture("tenet-retire-withdraw.db").await;
    db.execute_script(
        "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('t-third', 'p', 'third', 'active', 'none', 1, 1);",
    )
    .await
    .unwrap();
    let emitter = CapturingEmitter::new();
    let number = approved(&db, "Rule.", Structure::default()).await;
    for withdrawer in [CHANNELS, DESIGN] {
        let revision = retire_as(&db, number, CHANNELS, REASON).await.unwrap();
        withdraw(&db, &emitter, 50, PROJECT, number, "t-third")
            .await
            .unwrap_err();
        let withdrawn = withdraw(&db, &emitter, 50, PROJECT, number, withdrawer)
            .await
            .unwrap();
        assert_eq!(withdrawn.rewording, Some(revision));
        assert!(withdrawn.retirement);
        let kept = view(&db, number).await;
        assert_eq!(kept.row.status, TenetStatus::Approved);
        assert!(kept.rewording.is_none());
    }
    withdraw(&db, &emitter, 50, PROJECT, number, CHANNELS)
        .await
        .unwrap_err();
}

#[tokio::test]
async fn one_change_waits_at_a_time() {
    let db = fixture("tenet-retire-conflicts.db").await;
    let emitter = CapturingEmitter::new();
    let number = approved(&db, "Rule.", Structure::default()).await;
    amend_as(&db, number, DESIGN, reworded("Rule, sharper.", "sharper"))
        .await
        .unwrap();
    assert!(retire_as(&db, number, CHANNELS, REASON)
        .await
        .unwrap_err()
        .contains("a rewording or Root change"));
    withdraw(&db, &emitter, 50, PROJECT, number, DESIGN)
        .await
        .unwrap();

    retire_as(&db, number, CHANNELS, REASON).await.unwrap();
    let waits = "a retirement of tenet #1 awaits the operator";
    assert!(
        amend_as(&db, number, DESIGN, reworded("Rule, sharper.", "sharper"))
            .await
            .unwrap_err()
            .contains(waits)
    );
    let promote = Restructure {
        structure: Structure {
            root: Some(true),
            ..Structure::default()
        },
        reason: Some("the top".into()),
        ..Restructure::default()
    };
    assert!(restructure(
        &db,
        &emitter,
        50,
        PROJECT,
        number,
        DESIGN,
        &design().principal,
        promote
    )
    .await
    .unwrap_err()
    .contains(waits));
    amend_as(&db, number, DESIGN, added("More.", "note"))
        .await
        .unwrap();
    assert!(
        view(&db, number).await.rewording.unwrap().proposed_retire,
        "a rationale amendment leaves the retirement waiting"
    );

    let successor = propose_ok(
        &db,
        &design(),
        Proposal {
            supersedes: vec![number],
            ..proposal("A better rule.")
        },
    )
    .await
    .number;
    answer_with(&db, successor, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let superseded = view(&db, number).await;
    assert_eq!(superseded.row.status, TenetStatus::Superseded);
    assert!(superseded.rewording.is_none());
}

#[tokio::test]
async fn only_an_approved_tenet_is_retired_and_only_with_a_reason() {
    let db = fixture("tenet-retire-refusals.db").await;
    let emitter = CapturingEmitter::new();
    let number = approved(&db, "Rule.", Structure::default()).await;
    for reason in ["", "  \n", &"x".repeat(MAX_REASON_CHARS + 1)] {
        assert!(retire_as(&db, number, DESIGN, reason)
            .await
            .unwrap_err()
            .contains("reason"));
    }
    retire_as(&db, number, DESIGN, &"x".repeat(MAX_REASON_CHARS))
        .await
        .unwrap();

    let proposed = propose_ok(&db, &design(), proposal("Pending."))
        .await
        .number;
    let declined = propose_ok(&db, &design(), proposal("Declined."))
        .await
        .number;
    answer_with(&db, declined, by(Verdict::No, human()))
        .await
        .unwrap();
    let withdrawn = propose_ok(&db, &design(), proposal("Withdrawn."))
        .await
        .number;
    withdraw(&db, &emitter, 30, PROJECT, withdrawn, DESIGN)
        .await
        .unwrap();
    let old = approved(&db, "Old.", Structure::default()).await;
    let new = propose_ok(
        &db,
        &design(),
        Proposal {
            supersedes: vec![old],
            ..proposal("New.")
        },
    )
    .await
    .number;
    answer_with(&db, new, by(Verdict::Yes, human()))
        .await
        .unwrap();
    for (tenet, expected) in [
        (proposed, "withdraws it with `{withdraw:true}`"),
        (declined, "is declined"),
        (withdrawn, "is withdrawn"),
        (old, "is superseded"),
        (999, "no tenet #999"),
    ] {
        let refused = retire_as(&db, tenet, DESIGN, REASON).await.unwrap_err();
        assert!(refused.contains(expected), "#{tenet}: {refused}");
    }
}

async fn answer_with(
    db: &cairn_core_base::storage::LocalDb,
    number: i64,
    answer: cairn_tenets::Answer,
) -> Result<cairn_tenets::Answered, String> {
    cairn_tenets::testing::answer_with(
        db,
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
        number,
        answer,
    )
    .await
}
