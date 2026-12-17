//! Tenet storage and policy, tested without the resource surface. Tests that
//! read a tenet back through `cairn://` (amendments, dismissals) live in
//! cairn-resources' `tests/main/from_core/tenets.rs`.

pub use super::testing::*;
use super::*;
use cairn_common::identity::PrincipalRef;
use cairn_core_base::run_context::AuthenticatedAgent;
use cairn_core_base::services::testing::CapturingEmitter;
const CHANNELS: &str = "t-channels";
fn with_rationale(statement: &str, rationale: &str) -> Proposal {
    Proposal {
        rationale: Some(rationale.into()),
        ..proposal(statement)
    }
}
fn successor(statement: &str, supersedes: i64) -> Proposal {
    successors(statement, &[supersedes])
}
fn successors(statement: &str, supersedes: &[i64]) -> Proposal {
    Proposal {
        supersedes: supersedes.to_vec(),
        ..proposal(statement)
    }
}
fn machine() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "dev42".into(),
    }
}
/// Numbers are allocated inside the insert's own transaction, so proposals
/// racing each other still take distinct, gapless numbers. Looped, from OS
/// threads.
///
/// Kept small on purpose: a few racers already collide on an unguarded
/// allocation in the first round, while more of them only measure how fast a
/// loaded host drains write conflicts, which can exhaust the production retry
/// budget without saying anything about the numbering.
#[test]
fn concurrent_proposals_take_distinct_gapless_numbers() {
    const RACERS: i64 = 3;
    let runtime = cairn_core_base::storage::race_runtime();
    let db = runtime.block_on(fixture("tenets-concurrency.db"));
    let who = design();
    for round in 0..5_i64 {
        let emitter = CapturingEmitter::new();
        let (rt, db, who, sink) = (&runtime, &db, &who, &emitter);
        let mut numbers = cairn_core_base::storage::race_on_threads((0..RACERS).map(|i| {
            move || {
                rt.block_on(propose(
                    db,
                    sink,
                    10,
                    who,
                    proposal(&format!("question {round} {i}")),
                ))
                .unwrap()
                .number
            }
        }));
        numbers.sort_unstable();
        assert_eq!(
            numbers,
            (RACERS * round + 1..=RACERS * round + RACERS).collect::<Vec<i64>>(),
            "round {round}"
        );
        assert_eq!(
            emitter.events_named("db-change").len(),
            RACERS as usize,
            "every proposal announces itself"
        );
        assert!(emitter
            .events_named("db-change")
            .iter()
            .all(|event| event["table"] == "tenets"));
    }
}
#[tokio::test]
async fn a_proposal_is_refused_when_its_statement_is_blank_or_too_long() {
    let db = fixture("tenets-validation.db").await;
    let who = design();
    let emitter = CapturingEmitter::new();
    let refuse = |p: Proposal| {
        let db = &db;
        let who = &who;
        let emitter = &emitter;
        async move { propose(db, emitter, 10, who, p).await.unwrap_err() }
    };

    refuse(proposal("   ")).await;
    refuse(proposal(&"x".repeat(MAX_STATEMENT_CHARS + 1))).await;
    refuse(with_rationale(
        "Short.",
        &"y".repeat(MAX_RATIONALE_CHARS + 1),
    ))
    .await;

    assert!(
        emitter.captured().is_empty(),
        "a refused proposal writes nothing"
    );
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 0);
}
/// A statement at the cap with a rationale at its bound is accepted, and both
/// read back; a blank rationale is no rationale.
#[tokio::test]
async fn a_statement_and_rationale_at_their_caps_are_proposed_and_read_back() {
    let db = fixture("tenets-rationale.db").await;
    let statement = "s".repeat(MAX_STATEMENT_CHARS);
    let rationale = "r".repeat(MAX_RATIONALE_CHARS);
    let tenet = propose_ok(
        &db,
        &design(),
        with_rationale(&statement, &format!("  {rationale}  ")),
    )
    .await;
    assert_eq!(tenet.statement, statement);
    assert_eq!(tenet.rationale.as_deref(), Some(rationale.as_str()));

    let read = view(&db, tenet.number).await;
    assert_eq!(read.row.rationale.as_deref(), Some(rationale.as_str()));
    let json = serde_json::to_value(&read).unwrap();
    assert_eq!(json["rationale"], rationale.as_str());

    let bare = propose_ok(&db, &design(), with_rationale("Bare.", "   ")).await;
    assert_eq!(bare.rationale, None);
}
#[tokio::test]
async fn yes_approves_the_statement_and_records_the_signed_in_person() {
    let db = fixture("tenets-yes.db").await;
    let tenet = propose_ok(&db, &design(), proposal("  X is done via Y, not Z.  ")).await;
    assert_eq!(tenet.statement, "X is done via Y, not Z.");
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 1);

    let answered = answer_with(
        &db,
        tenet.number,
        Answer {
            comment: Some("  Y is cheaper  ".into()),
            ..by(Verdict::Yes, human())
        },
    )
    .await
    .unwrap();
    let row = &answered.tenet;
    assert_eq!(row.status, TenetStatus::Approved);
    assert_eq!(row.verdict, Some(Verdict::Yes));
    assert_eq!(row.answer_source, Some(AnswerSource::Principal));
    assert_eq!(row.answered_by, Some(human()));

    let view = view(&db, tenet.number).await;
    assert_eq!(view.row.statement, "X is done via Y, not Z.");
    assert_eq!(view.uri, "cairn://p/prj/tenets/1");
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 0);

    let json = serde_json::to_value(&view).unwrap();
    assert_eq!(json["statement"], "X is done via Y, not Z.");
    assert_eq!(json["verdict"], "yes");
}
#[tokio::test]
async fn your_call_approves_and_a_desktop_answer_records_its_device() {
    let db = fixture("tenets-your-call.db").await;
    let tenet = propose_ok(&db, &design(), proposal("Via Y.")).await;
    let row = answer_with(&db, tenet.number, by(Verdict::YourCall, machine()))
        .await
        .unwrap()
        .tenet;
    assert_eq!(row.status, TenetStatus::Approved);
    assert_eq!(row.verdict, Some(Verdict::YourCall));
    assert_eq!(row.answer_source, Some(AnswerSource::Device));
    let view = view(&db, tenet.number).await;
    assert_eq!(view.thread_your_calls, 1);
}
#[tokio::test]
async fn agents_cannot_answer_and_a_verdict_is_given_once() {
    let db = fixture("tenets-answer-refusals.db").await;
    let tenet = propose_ok(&db, &design(), proposal("How?")).await;

    answer_with(&db, tenet.number, by(Verdict::Yes, design().principal))
        .await
        .unwrap_err();

    assert_eq!(
        view(&db, tenet.number).await.row.status,
        TenetStatus::Proposed
    );

    answer_with(&db, tenet.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    answer_with(&db, tenet.number, by(Verdict::No, human()))
        .await
        .unwrap_err();

    answer_with(&db, 99, by(Verdict::No, human()))
        .await
        .unwrap_err();
}
#[tokio::test]
async fn only_the_proposing_thread_withdraws_and_only_before_a_verdict() {
    let db = fixture("tenets-withdraw.db").await;
    let emitter = CapturingEmitter::new();
    let first = propose_ok(&db, &design(), proposal("First?")).await;
    let second = propose_ok(&db, &design(), proposal("Second?")).await;

    withdraw(&db, &emitter, 30, PROJECT, first.number, CHANNELS)
        .await
        .unwrap_err();

    let withdrawn = withdraw(&db, &emitter, 30, PROJECT, first.number, DESIGN)
        .await
        .unwrap();
    assert_eq!(withdrawn.tenet.status, TenetStatus::Withdrawn);
    assert_eq!(withdrawn.rewording, None);
    withdraw(&db, &emitter, 30, PROJECT, first.number, DESIGN)
        .await
        .unwrap_err();
    answer_with(&db, first.number, by(Verdict::Yes, human()))
        .await
        .unwrap_err();

    answer_with(&db, second.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    withdraw(&db, &emitter, 30, PROJECT, second.number, DESIGN)
        .await
        .unwrap_err();
}
const STILL_PRIVATE: &str = "conditional tenet; the repo is still private";
#[tokio::test]
async fn only_the_proposing_thread_dismisses_evidence_once_and_with_a_reason() {
    let db = judged_tenet("tenets-dismiss.db").await;
    let source = "cairn://p/prj/5984";

    dismiss_as(&db, 1, CHANNELS, source, STILL_PRIVATE)
        .await
        .unwrap_err();
    dismiss_as(&db, 1, DESIGN, source, " \n ")
        .await
        .unwrap_err();
    dismiss_as(&db, 1, DESIGN, "cairn://p/prj/9999", STILL_PRIVATE)
        .await
        .unwrap_err();
    dismiss_as(&db, 9, DESIGN, source, STILL_PRIVATE)
        .await
        .unwrap_err();
    assert!(
        view(&db, 1)
            .await
            .evidence
            .iter()
            .all(|row| row.dismissal.is_none()),
        "a refusal records nothing"
    );

    let dismissed = dismiss_as(&db, 1, DESIGN, source, STILL_PRIVATE)
        .await
        .unwrap();
    assert_eq!(
        dismissed,
        evidence::Dismissed {
            number: 1,
            source_uri: source.into(),
            sign: "contradicts".into(),
            already_counted: false,
        }
    );

    dismiss_as(&db, 1, DESIGN, source, "a second opinion")
        .await
        .unwrap_err();

    // The row stays, keeps its sign, and carries the first dismissal only.
    let evidence = view(&db, 1).await.evidence;
    assert_eq!(evidence.len(), 3);
    let row = evidence
        .iter()
        .find(|row| row.source_uri == source)
        .unwrap();
    assert_eq!(row.sign, "contradicts");
    assert_eq!(
        row.dismissal,
        Some(EvidenceDismissal {
            at: NOV_3,
            by_thread_id: DESIGN.into(),
            by: "prj/design".into(),
            reason: STILL_PRIVATE.into(),
        })
    );
    assert_eq!(
        evidence
            .iter()
            .filter(|row| row.dismissal.is_some())
            .count(),
        1
    );

    // A supporting row may be dismissed too: the judge misread either way.
    let support = dismiss_as(&db, 1, DESIGN, "cairn://p/prj/4801", "unrelated work")
        .await
        .unwrap();
    assert_eq!(support.sign, "supports");
}
/// A successor replaces its predecessor only when the successor is approved.
#[tokio::test]
async fn supersession_applies_only_on_approval() {
    let db = fixture("tenets-supersede.db").await;
    let original = propose_ok(&db, &design(), proposal("How?")).await;
    answer_with(&db, original.number, by(Verdict::Yes, human()))
        .await
        .unwrap();

    let declined = propose_ok(&db, &design(), successor("Change it?", original.number)).await;
    assert_eq!(
        view(&db, original.number).await.row.status,
        TenetStatus::Approved
    );
    answer_with(&db, declined.number, by(Verdict::No, human()))
        .await
        .unwrap();
    let still = view(&db, original.number).await;
    assert_eq!(still.row.status, TenetStatus::Approved);
    assert_eq!(
        still.superseded_by, None,
        "a declined successor replaces nothing"
    );
    let withdrawn = propose_ok(
        &db,
        &design(),
        successor("Withdrawn change?", original.number),
    )
    .await;
    withdraw(
        &db,
        &CapturingEmitter::new(),
        25,
        PROJECT,
        withdrawn.number,
        DESIGN,
    )
    .await
    .unwrap();
    assert_eq!(
        view(&db, original.number).await.row.status,
        TenetStatus::Approved
    );

    let approved = propose_ok(&db, &design(), successor("Change it now?", original.number)).await;
    let answered = answer_with(&db, approved.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    assert_eq!(answered.superseded, vec![original.number]);
    let replaced = view(&db, original.number).await;
    assert_eq!(replaced.row.status, TenetStatus::Superseded);
    assert_eq!(
        replaced.row.verdict,
        Some(Verdict::Yes),
        "a superseded tenet keeps its verdict"
    );
    assert_eq!(replaced.superseded_by, Some(approved.number));
    assert_eq!(
        view(&db, approved.number).await.row.supersedes,
        vec![original.number]
    );
}
#[tokio::test]
async fn supersedes_must_name_an_approved_tenet_and_a_tenet_is_superseded_once() {
    let db = fixture("tenets-double-supersede.db").await;
    let who = design();
    let emitter = CapturingEmitter::new();
    let pending = propose_ok(&db, &who, proposal("Pending?")).await;
    propose(&db, &emitter, 10, &who, successor("x", pending.number))
        .await
        .unwrap_err();
    propose(&db, &emitter, 10, &who, successor("x", 404))
        .await
        .unwrap_err();

    let base = propose_ok(&db, &who, proposal("Base?")).await;
    answer_with(&db, base.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    // Two successors race for the same predecessor.
    let left = propose_ok(&db, &who, successor("Left?", base.number)).await;
    let right = propose_ok(&db, &who, successor("Right?", base.number)).await;
    answer_with(&db, left.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    answer_with(&db, right.number, by(Verdict::Yes, human()))
        .await
        .unwrap_err();
    assert_eq!(
        view(&db, right.number).await.row.status,
        TenetStatus::Proposed
    );
    assert_eq!(
        view(&db, base.number).await.superseded_by,
        Some(left.number)
    );
    // The loser can still be declined; that supersedes nothing.
    answer_with(&db, right.number, by(Verdict::No, human()))
        .await
        .unwrap();

    propose(&db, &emitter, 10, &who, successor("Again?", base.number))
        .await
        .unwrap_err();

    // A list is checked whole before anything is written: one refusal names
    // every number not in force, and the approved one it also named stands.
    let other = propose_ok(&db, &who, proposal("Other?")).await;
    answer_with(&db, other.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let refusal = propose(
        &db,
        &emitter,
        10,
        &who,
        successors("Bad?", &[other.number, pending.number, 404]),
    )
    .await
    .unwrap_err();
    assert!(
        refusal.contains(&format!("#{}", pending.number)) && refusal.contains("404"),
        "{refusal}"
    );
    assert_eq!(
        view(&db, other.number).await.row.status,
        TenetStatus::Approved
    );

    // One successor retires every tenet it names, each pointing back at it.
    let third = propose_ok(&db, &who, proposal("Third?")).await;
    answer_with(&db, third.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let both = propose_ok(
        &db,
        &who,
        successors("Both?", &[third.number, other.number, other.number]),
    )
    .await;
    assert_eq!(both.supersedes, vec![other.number, third.number]);
    let answered = answer_with(&db, both.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    assert_eq!(answered.superseded, vec![other.number, third.number]);
    for number in [other.number, third.number] {
        let retired = view(&db, number).await;
        assert_eq!(retired.row.status, TenetStatus::Superseded);
        assert_eq!(retired.superseded_by, Some(both.number));
    }

    // A rule the successor ended without naming is added by the operator
    // alone, under the same rules, and records who added it.
    let missed = propose_ok(&db, &who, proposal("Missed?")).await;
    answer_with(&db, missed.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let add = |numbers: Vec<i64>, principal: PrincipalRef| {
        let db = &db;
        let emitter = &emitter;
        let number = both.number;
        async move { add_supersedes(db, emitter, 30, PROJECT, number, &numbers, &principal).await }
    };
    add(vec![missed.number], who.principal.clone())
        .await
        .unwrap_err();
    add(vec![missed.number, base.number], human())
        .await
        .unwrap_err();
    add(vec![both.number], human()).await.unwrap_err();
    assert_eq!(
        view(&db, missed.number).await.row.status,
        TenetStatus::Approved
    );
    let amended = add(vec![missed.number], human()).await.unwrap();
    assert_eq!(
        amended.supersedes,
        vec![other.number, third.number, missed.number]
    );
    let retired = view(&db, missed.number).await;
    assert_eq!(retired.row.status, TenetStatus::Superseded);
    assert_eq!(retired.superseded_by, Some(both.number));
    let added = view(&db, both.number).await.supersedes_added;
    assert_eq!(added.len(), 1);
    assert_eq!((added[0].number, added[0].added_at), (missed.number, 30));
    assert!(added[0]
        .added_by
        .as_deref()
        .is_some_and(|label| label.starts_with("signed in as")));
}
#[tokio::test]
async fn a_proposer_needs_thread_lineage_which_a_delegated_task_inherits() {
    let db = fixture("tenets-lineage.db").await;
    let agent = |job: &str, home: &str| AuthenticatedAgent {
        home: home.into(),
        run_id: "run-1".into(),
        job_id: job.into(),
    };
    let principal = design().principal;

    let thread = Proposer::for_agent(
        &db,
        &agent("j-design", "cairn://p/prj/design"),
        principal.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        (thread.thread_id.as_str(), thread.project_id.as_str()),
        (DESIGN, PROJECT)
    );

    let task = Proposer::for_agent(
        &db,
        &agent("j-design-task", "cairn://p/prj/design/task/explore"),
        principal.clone(),
    )
    .await
    .unwrap();
    assert_eq!(task.thread_id, DESIGN);

    Proposer::for_agent(
        &db,
        &agent("j-builder", "cairn://p/prj/7/1/builder"),
        principal,
    )
    .await
    .unwrap_err();
}
#[tokio::test]
async fn a_migrated_slug_resolves_to_its_canonical_number() {
    let db = fixture("tenets-slug.db").await;
    propose_ok(&db, &design(), proposal("Unrelated")).await;
    let new = NewTenet {
        project_id: PROJECT.into(),
        proposing_thread_id: DESIGN.into(),
        slug: Some("rulings-become-tenets".into()),
        statement: "Rulings become tenets".into(),
        rationale: Some("why".into()),
        status: TenetStatus::Approved,
        verdict: Some(Verdict::Yes),
        comment: None,
        answered_by: None,
        answer_source: Some(AnswerSource::Migrated),
        answered_at: Some(5),
        supersedes: Vec::new(),
        origin: TenetOrigin::MigratedRuling,
        legacy: Some(serde_json::json!({"provenance": "cairn://p/prj/1"})),
        proposer: design().principal,
        now: 5,
    };
    let (_, number) = db
        .write(|conn| {
            let new = new.clone();
            Box::pin(async move { insert_conn(conn, &new).await })
        })
        .await
        .unwrap();
    assert_eq!(number, 2);
    assert_eq!(
        resolve_number(&db, PROJECT, "rulings-become-tenets")
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(resolve_number(&db, PROJECT, "2").await.unwrap(), Some(2));
    assert_eq!(
        resolve_number(&db, PROJECT, "no-such-slug").await.unwrap(),
        None
    );
    let view = view(&db, 2).await;
    assert_eq!(view.row.rationale.as_deref(), Some("why"));
    assert_eq!(serde_json::to_value(&view).unwrap()["rationale"], "why");

    let by_slug = list(
        &db,
        PROJECT,
        &TenetFilter {
            slug: Some("rulings-become-tenets".into()),
            ..TenetFilter::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(by_slug.len(), 1);
}
#[tokio::test]
async fn views_name_the_executions_a_tenet_gates_and_filter_by_thread() {
    let db = fixture("tenets-gates.db").await;
    let tenet = propose_ok(&db, &design(), proposal("Gate?")).await;
    propose_ok(&db, &proposer(CHANNELS, "channels"), proposal("Other?")).await;
    db.execute(
        "INSERT INTO execution_gates (id, execution_id, seq, predicate_json, created_at)
         VALUES ('g', 'e', 0, ?1, 1)",
        (serde_json::json!({
            "fact": TENET_GATE_FACT,
            "tenet": "cairn://p/prj/tenets/1",
            "outcome": "answered",
        })
        .to_string(),),
    )
    .await
    .unwrap();
    let gates = view(&db, tenet.number).await.gates;
    assert_eq!(gates.len(), 1);
    assert_eq!(gates[0].issue.as_deref(), Some("cairn://p/prj/7"));
    assert!(gates[0].held && !gates[0].foreclosed && !gates[0].satisfied);
    assert!(view(&db, 2).await.gates.is_empty());

    // The verdict satisfies this gate while another gate keeps the execution
    // waiting: the tenet no longer holds it, and it has not started.
    db.execute(
        "UPDATE execution_gates SET satisfied_at = 2 WHERE id = 'g'",
        (),
    )
    .await
    .unwrap();
    let gate = view(&db, tenet.number).await.gates.remove(0);
    assert!(gate.satisfied && !gate.held && !gate.released, "{gate:?}");
    db.execute("UPDATE executions SET released_at = 3 WHERE id = 'e'", ())
        .await
        .unwrap();
    let gate = view(&db, tenet.number).await.gates.remove(0);
    assert!(gate.released && !gate.held, "{gate:?}");

    let mine = for_thread(&db, DESIGN).await.unwrap();
    assert_eq!(
        mine.iter().map(|v| v.row.number).collect::<Vec<_>>(),
        vec![1]
    );
    let pending = list(
        &db,
        PROJECT,
        &TenetFilter {
            statuses: vec![TenetStatus::Proposed],
            oldest_first: true,
            ..TenetFilter::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        pending.iter().map(|v| v.row.number).collect::<Vec<_>>(),
        vec![1, 2]
    );
    let searched = list(
        &db,
        PROJECT,
        &TenetFilter {
            search: Some("OTHER".into()),
            ..TenetFilter::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(searched.len(), 1);
}
/// The tenet log is project history: a thread whose tenets carry verdicts is
/// closed, never deleted, while unanswered proposals go with a deleted thread.
#[tokio::test]
async fn deleting_a_thread_keeps_decided_tenets_and_drops_unanswered_ones() {
    let db = fixture("tenets-thread-delete.db").await;
    let decided = propose_ok(&db, &design(), proposal("Decided?")).await;
    answer_with(&db, decided.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let emitter = CapturingEmitter::new();
    crate::threads::crud::delete(
        &db,
        &emitter,
        &std::sync::Arc::default(),
        DESIGN,
        "test-device",
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(view(&db, decided.number)
        .await
        .proposing_thread_name
        .is_some());

    let channels = proposer(CHANNELS, "channels");
    let pending = propose_ok(&db, &channels, proposal("Pending?")).await;
    let withdrawn = propose_ok(&db, &channels, proposal("Withdrawn?")).await;
    withdraw(
        &db,
        &CapturingEmitter::new(),
        30,
        PROJECT,
        withdrawn.number,
        CHANNELS,
    )
    .await
    .unwrap();
    assert!(
        emitter.captured().is_empty(),
        "a refused delete announces nothing"
    );
    let (_, forwards) = crate::threads::crud::delete(
        &db,
        &emitter,
        &std::sync::Arc::default(),
        CHANNELS,
        "test-device",
    )
    .await
    .unwrap();
    assert!(forwards.is_empty());
    assert!(get(&db, PROJECT, pending.number).await.unwrap().is_none());
    assert!(get(&db, PROJECT, withdrawn.number).await.unwrap().is_none());
    assert_eq!(
        emitter.events_named("db-change"),
        vec![serde_json::json!({"table": "tenets", "projectId": PROJECT, "action": "delete"})],
        "removing a thread's proposals announces the tenets change once"
    );
}
#[test]
fn a_verdict_is_yes_no_or_your_call() {
    use serde_json::json;
    assert_eq!(Verdict::from_value(&json!("yes")).unwrap(), Verdict::Yes);
    assert_eq!(Verdict::from_value(&json!(" no ")).unwrap(), Verdict::No);
    assert_eq!(
        Verdict::from_value(&json!("your_call")).unwrap(),
        Verdict::YourCall
    );
    for bad in [json!(1), json!("maybe")] {
        Verdict::from_value(&bad).unwrap_err();
    }
    assert_eq!(
        serde_json::to_value(Verdict::YourCall).unwrap(),
        json!("your_call")
    );
}
#[tokio::test]
async fn the_release_policy_refuses_ratified_and_is_operator_only() {
    let db = fixture("tenets-policy.db").await;
    let emitter = CapturingEmitter::new();
    let policy = load_policy(&db, PROJECT).await.unwrap();
    assert_eq!(policy.release, TenetRelease::Answered);

    set_release(&db, &emitter, PROJECT, "ratified")
        .await
        .unwrap_err();
    assert_eq!(
        set_release(&db, &emitter, PROJECT, "answered")
            .await
            .unwrap(),
        TenetRelease::Answered
    );

    {
        let payload = serde_json::json!({ "tenetRelease": "answered" });
        assert_eq!(
            operator_only_policy_refusal(Some(&payload)),
            Some(OPERATOR_ONLY_POLICY_REFUSAL)
        );
    }
    assert_eq!(
        operator_only_policy_refusal(Some(&serde_json::json!({"name": "x"}))),
        None
    );
}
/// Nothing proposes a `filing-gate` tenet any more, but tenets proposed that
/// way before the filing keys were removed still read as what they were.
#[test]
fn a_filing_gate_origin_still_reads() {
    assert_eq!(
        TenetOrigin::parse("filing-gate"),
        Some(TenetOrigin::FilingGate)
    );
    assert_eq!(TenetOrigin::FilingGate.as_str(), "filing-gate");
}
/// While a tenet awaits its verdict, its thread rewords it in place, and the
/// operator's answer names the revision he read: an answer to a wording that
/// changed since is refused, and the one given records what he saw.
#[tokio::test]
async fn a_pending_rewording_applies_in_place_and_a_stale_answer_is_refused() {
    let db = fixture("tenets-pending-reword.db").await;
    propose_ok(
        &db,
        &design(),
        with_rationale("Ship weekly.", "Why: cadence."),
    )
    .await;
    let amended = amend_as(&db, 1, DESIGN, reworded("Ship every Tuesday.", "be exact"))
        .await
        .unwrap();
    assert_eq!(
        (amended.applied, amended.awaiting, amended.reworded),
        (Some(2), None, true)
    );
    let pending = view(&db, 1).await;
    assert_eq!(pending.row.statement, "Ship every Tuesday.");
    assert_eq!(pending.row.rationale.as_deref(), Some("Why: cadence."));
    assert_eq!(pending.row.revision, 2);
    assert_eq!(pending.rewording, None);
    assert_eq!(
        pending
            .revisions
            .iter()
            .map(|revision| (revision.revision, revision.state))
            .collect::<Vec<_>>(),
        vec![(1, RevisionState::Past), (2, RevisionState::Current)]
    );

    let stale = answer_with(&db, 1, by(Verdict::Yes, human()))
        .await
        .unwrap_err();
    assert!(stale.contains("reworded while you read it"), "{stale}");
    assert_eq!(view(&db, 1).await.row.status, TenetStatus::Proposed);

    // A rationale change since the revision he read does not refuse it.
    amend_as(&db, 1, DESIGN, added("Argued at cairn://p/prj/7.", "cite"))
        .await
        .unwrap();
    answer_with(&db, 1, at_revision(Verdict::Yes, human(), 2))
        .await
        .unwrap();
    let answered = view(&db, 1).await;
    assert_eq!(answered.row.status, TenetStatus::Approved);
    assert_eq!(answered.row.answered_revision, Some(2));
    assert_eq!(answered.row.revision, 3);
}

/// A rationale amended after the verdict applies at once and asks nothing of
/// the operator; the revision he answered stays readable.
#[tokio::test]
async fn a_rationale_amendment_after_the_verdict_needs_no_answer() {
    let db = fixture("tenets-rationale-amend.db").await;
    propose_ok(
        &db,
        &design(),
        with_rationale("Ship weekly.", "Why: cadence."),
    )
    .await;
    answer_with(&db, 1, by(Verdict::YourCall, human()))
        .await
        .unwrap();
    let amended = amend_as(&db, 1, DESIGN, added("New case: hotfixes.", "new case"))
        .await
        .unwrap();
    assert_eq!((amended.applied, amended.awaiting), (Some(2), None));
    let after = view(&db, 1).await;
    assert_eq!(after.row.status, TenetStatus::Approved);
    assert_eq!(after.row.verdict, Some(Verdict::YourCall));
    assert_eq!(after.row.answered_revision, Some(1));
    assert_eq!(
        after.row.rationale.as_deref(),
        Some("Why: cadence.\n\nNew case: hotfixes.")
    );
    assert_eq!(
        after.revisions[0].rationale.as_deref(),
        Some("Why: cadence.")
    );
    assert_eq!(after.revisions[1].reason.as_deref(), Some("new case"));
    assert_eq!(after.thread_your_calls, 1);
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 0);

    let refused = amend_as(&db, 1, DESIGN, added("New case: hotfixes.", ""))
        .await
        .unwrap_err();
    assert!(refused.contains("reason"), "{refused}");
    let refused = amend_as(
        &db,
        1,
        DESIGN,
        Amendment {
            rationale: Some("x".into()),
            addition: Some("y".into()),
            reason: "both".into(),
            ..Amendment::default()
        },
    )
    .await
    .unwrap_err();
    assert!(refused.contains("not both"), "{refused}");
    let refused = amend_as(&db, 1, CHANNELS, added("Mine.", "theirs"))
        .await
        .unwrap_err();
    assert!(refused.contains("prj/design"), "names the owner: {refused}");
}

/// A rewording of an approved tenet waits for the operator with the approved
/// wording in force; approved, it takes force under the same number and drops
/// the stored vector; declined, it leaves the tenet as it was.
#[tokio::test]
async fn an_approved_rewording_waits_for_the_operator_on_the_same_number() {
    let db = fixture("tenets-approved-reword.db").await;
    propose_ok(&db, &design(), proposal("Ship weekly.")).await;
    answer_with(&db, 1, by(Verdict::Yes, human()))
        .await
        .unwrap();
    crate::embeddings::queries::upsert_resource_embedding_async(
        &db,
        "cairn://p/prj/tenets/1",
        &crate::embeddings::vector::to_bytes(&[1.0, 0.0]),
        "m",
        2,
    )
    .await
    .unwrap();

    let amended = amend_as(&db, 1, DESIGN, reworded("Ship every Tuesday.", "be exact"))
        .await
        .unwrap();
    assert_eq!((amended.applied, amended.awaiting), (None, Some(2)));
    let waiting = view(&db, 1).await;
    assert_eq!(waiting.row.statement, "Ship weekly.");
    assert_eq!(waiting.row.status, TenetStatus::Approved);
    assert_eq!(
        waiting.rewording.as_ref().map(|r| r.statement.as_str()),
        Some("Ship every Tuesday.")
    );
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 1);
    let inbox = list(&db, PROJECT, &status_filter(Some("pending")).unwrap())
        .await
        .unwrap();
    assert_eq!(
        inbox.iter().map(|v| v.row.number).collect::<Vec<_>>(),
        vec![1]
    );

    // Rewording again replaces the waiting one, which stays in the history.
    let again = amend_as(&db, 1, DESIGN, reworded("Ship on Tuesdays.", "shorter"))
        .await
        .unwrap();
    assert_eq!((again.awaiting, again.replaced), (Some(3), Some(2)));
    let stale = answer_with(&db, 1, at_revision(Verdict::Yes, human(), 2))
        .await
        .unwrap_err();
    assert!(stale.contains("reworded again"), "{stale}");

    let answered = answer_with(&db, 1, at_revision(Verdict::Yes, human(), 3))
        .await
        .unwrap();
    assert_eq!(answered.rewording, Some(3));
    let after = view(&db, 1).await;
    assert_eq!(after.row.statement, "Ship on Tuesdays.");
    assert_eq!(after.row.revision, 4, "a new revision adopts the rewording");
    assert_eq!(
        after.row.answered_revision,
        Some(1),
        "the original answer stands"
    );
    assert_eq!(after.rewording, None);
    assert_eq!(
        after
            .revisions
            .iter()
            .map(|revision| revision.state)
            .collect::<Vec<_>>(),
        vec![
            RevisionState::Past,
            RevisionState::Withdrawn,
            RevisionState::Approved,
            RevisionState::Current
        ]
    );
    assert_eq!(after.revisions[2].verdict, Some(Verdict::Yes));
    assert_eq!(after.revisions[3].adopted_revision, Some(3));
    assert_eq!(after.revisions[3].reason.as_deref(), Some("shorter"));
    assert!(
        crate::embeddings::queries::get_resource_embedding_async(&db, "cairn://p/prj/tenets/1")
            .await
            .unwrap()
            .is_none(),
        "the vector of the replaced wording is dropped"
    );

    // Declined, a rewording leaves the tenet as it was.
    amend_as(&db, 1, DESIGN, reworded("Ship daily.", "faster"))
        .await
        .unwrap();
    answer_with(&db, 1, at_revision(Verdict::No, human(), 5))
        .await
        .unwrap();
    let declined = view(&db, 1).await;
    assert_eq!(declined.row.statement, "Ship on Tuesdays.");
    assert_eq!(declined.row.status, TenetStatus::Approved);
    assert_eq!(declined.row.revision, 4);
    assert_eq!(declined.revisions[4].state, RevisionState::Declined);
    assert_eq!(declined.thread_your_calls, 0);

    // Withdrawing an approved tenet withdraws only its waiting rewording.
    withdraw(&db, &CapturingEmitter::new(), 40, PROJECT, 1, DESIGN)
        .await
        .unwrap_err();
    amend_as(&db, 1, DESIGN, reworded("Ship hourly.", "faster still"))
        .await
        .unwrap();
    let withdrawal = withdraw(&db, &CapturingEmitter::new(), 40, PROJECT, 1, DESIGN)
        .await
        .unwrap();
    assert_eq!(withdrawal.rewording, Some(6));
    let after = view(&db, 1).await;
    assert_eq!(after.row.status, TenetStatus::Approved);
    assert_eq!(after.rewording, None);
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 0);
}

/// A statement is reworded only while the tenet is live; a declined,
/// superseded or withdrawn tenet is told its next step.
#[tokio::test]
async fn a_statement_off_a_live_tenet_is_refused_with_the_next_step() {
    let db = fixture("tenets-reword-refusals.db").await;
    propose_ok(&db, &design(), proposal("Declined.")).await;
    answer_with(&db, 1, by(Verdict::No, human())).await.unwrap();
    let refused = amend_as(&db, 1, DESIGN, reworded("Again.", "retry"))
        .await
        .unwrap_err();
    assert!(
        refused.contains("propose the new wording as a new tenet"),
        "{refused}"
    );
    amend_as(&db, 1, DESIGN, added("Postscript.", "note"))
        .await
        .unwrap();

    propose_ok(&db, &design(), proposal("Old.")).await;
    answer_with(&db, 2, by(Verdict::Yes, human()))
        .await
        .unwrap();
    propose_ok(&db, &design(), successor("New.", 2)).await;
    answer_with(&db, 3, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let refused = amend_as(&db, 2, DESIGN, reworded("Older.", "retry"))
        .await
        .unwrap_err();
    assert!(refused.contains("amend its successor #3"), "{refused}");

    propose_ok(&db, &design(), proposal("Gone.")).await;
    withdraw(&db, &CapturingEmitter::new(), 30, PROJECT, 4, DESIGN)
        .await
        .unwrap();
    let refused = amend_as(&db, 4, DESIGN, added("Late.", "late"))
        .await
        .unwrap_err();
    assert!(refused.contains("withdrawn"), "{refused}");
}

/// A statement reworded and reworded back still changed while the operator
/// read it: an answer naming the revision before the round trip is refused.
#[tokio::test]
async fn a_pending_statement_changed_and_changed_back_refuses_the_older_answer() {
    let db = fixture("tenets-pending-revert.db").await;
    propose_ok(&db, &design(), proposal("Ship weekly.")).await;
    amend_as(&db, 1, DESIGN, reworded("Ship daily.", "faster"))
        .await
        .unwrap();
    amend_as(&db, 1, DESIGN, reworded("Ship weekly.", "back again"))
        .await
        .unwrap();
    let refused = answer_with(&db, 1, by(Verdict::Yes, human()))
        .await
        .unwrap_err();
    assert!(refused.contains("reworded while you read it"), "{refused}");
    answer_with(&db, 1, at_revision(Verdict::Yes, human(), 3))
        .await
        .unwrap();
    assert_eq!(view(&db, 1).await.row.answered_revision, Some(3));
}

/// A rationale amended while a rewording waits takes force before the
/// rewording does, and the history keeps that order: the rewording's own
/// snapshot is untouched, and the revision adopting it carries the amended
/// rationale, so the removed line belongs to the amendment that removed it.
#[tokio::test]
async fn a_rationale_amended_while_a_rewording_waits_keeps_its_place_in_history() {
    let db = fixture("tenets-reword-interleave.db").await;
    propose_ok(
        &db,
        &design(),
        with_rationale("Ship weekly.", "Why: cadence.\nRULED OUT: daily."),
    )
    .await;
    answer_with(&db, 1, by(Verdict::Yes, human()))
        .await
        .unwrap();
    amend_as(&db, 1, DESIGN, reworded("Ship on Tuesdays.", "exact"))
        .await
        .unwrap();
    amend_as(
        &db,
        1,
        DESIGN,
        Amendment {
            rationale: Some("Why: cadence.".into()),
            reason: "daily is back on the table".into(),
            ..Amendment::default()
        },
    )
    .await
    .unwrap();
    answer_with(&db, 1, at_revision(Verdict::Yes, human(), 2))
        .await
        .unwrap();

    let after = view(&db, 1).await;
    let by_number = |number: i64| {
        after
            .revisions
            .iter()
            .find(|revision| revision.revision == number)
            .unwrap()
    };
    assert_eq!(
        by_number(2).rationale.as_deref(),
        Some("Why: cadence.\nRULED OUT: daily."),
        "the rewording's snapshot is what it was"
    );
    assert_eq!(by_number(2).state, RevisionState::Approved);
    assert_eq!(by_number(4).adopted_revision, Some(2));
    assert_eq!(by_number(4).statement, "Ship on Tuesdays.");
    assert_eq!(by_number(4).rationale.as_deref(), Some("Why: cadence."));
    assert_eq!(after.row.revision, 4);
    let in_force: Vec<i64> = after
        .revisions
        .iter()
        .filter(|revision| revision.state.was_in_force())
        .map(|revision| revision.revision)
        .collect();
    assert_eq!(in_force, vec![1, 3, 4]);
    let removal = revision_diff(
        by_number(1).rationale.as_deref().unwrap(),
        by_number(3).rationale.as_deref().unwrap(),
        1,
        3,
    );
    assert!(removal.contains("-RULED OUT: daily."), "{removal}");
    assert_eq!(by_number(3).rationale, by_number(4).rationale);
}

/// Superseding a tenet, by a successor's approval or by the operator's added
/// supersession, withdraws the rewording still waiting on it.
#[tokio::test]
async fn superseding_a_tenet_withdraws_its_waiting_rewording() {
    let db = fixture("tenets-supersede-rewording.db").await;
    for statement in ["First.", "Second."] {
        let tenet = propose_ok(&db, &design(), proposal(statement)).await;
        answer_with(&db, tenet.number, by(Verdict::Yes, human()))
            .await
            .unwrap();
        amend_as(&db, tenet.number, DESIGN, reworded("Reworded.", "why"))
            .await
            .unwrap();
    }
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 2);

    let successor = propose_ok(&db, &design(), successor("Replacement.", 1)).await;
    answer_with(&db, successor.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let replaced = view(&db, 1).await;
    assert_eq!(replaced.row.status, TenetStatus::Superseded);
    assert_eq!(replaced.rewording, None);
    assert_eq!(replaced.revisions[1].state, RevisionState::Withdrawn);

    add_supersedes(
        &db,
        &CapturingEmitter::new(),
        40,
        PROJECT,
        successor.number,
        &[2],
        &human(),
    )
    .await
    .unwrap();
    assert_eq!(view(&db, 2).await.rewording, None);
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 0);
    assert!(list(&db, PROJECT, &status_filter(Some("pending")).unwrap())
        .await
        .unwrap()
        .is_empty());
}
