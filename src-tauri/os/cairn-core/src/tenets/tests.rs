use cairn_common::identity::PrincipalRef;

use super::*;
use crate::mcp::handlers::run_context::AuthenticatedAgent;
use crate::services::testing::CapturingEmitter;
use crate::storage::LocalDb;

const PROJECT: &str = "p";
const DESIGN: &str = "t-design";
const CHANNELS: &str = "t-channels";

async fn fixture(name: &str) -> LocalDb {
    let db = crate::storage::migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
         INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('t-design', 'p', 'design', 'active', 'none', 1, 1);
         INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('t-channels', 'p', 'channels', 'active', 'none', 1, 1);
         INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
           VALUES ('j-design', 't-design', 'p', 'thread', 'thread', 'running', 1, 1, 'thread');
         INSERT INTO jobs (id, thread_id, parent_job_id, project_id, node_name, status, created_at, updated_at, uri_segment)
           VALUES ('j-design-task', 't-design', 'j-design', 'p', 'Explore', 'running', 1, 1, 'explore');
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('i', 'p', 7, 'T', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('e', 'planbuild', 'i', 'p', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
           VALUES ('j-builder', 'e', 'i', 'p', 'Builder', 'running', 1, 1, 'builder');",
    )
    .await
    .unwrap();
    db
}

fn proposer(thread_id: &str, name: &str) -> Proposer {
    Proposer {
        project_id: PROJECT.into(),
        thread_id: thread_id.into(),
        principal: PrincipalRef::Agent {
            node: format!("cairn://p/prj/{name}"),
            run_id: Some("run-1".into()),
        },
    }
}

fn design() -> Proposer {
    proposer(DESIGN, "design")
}

fn proposal(statement: &str) -> Proposal {
    Proposal {
        statement: statement.into(),
        rationale: None,
        supersedes: Vec::new(),
        origin: TenetOrigin::Standing,
    }
}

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

fn human() -> PrincipalRef {
    PrincipalRef::Human {
        issuer: "https://auth.example".into(),
        subject: "alice".into(),
        organization: None,
    }
}

fn machine() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "dev42".into(),
    }
}

fn by(verdict: Verdict, principal: PrincipalRef) -> Answer {
    Answer {
        verdict,
        comment: None,
        principal,
    }
}

async fn propose_ok(db: &LocalDb, who: &Proposer, proposal: Proposal) -> TenetRow {
    propose(db, &CapturingEmitter::new(), 10, who, proposal)
        .await
        .unwrap()
}

async fn answer_with(db: &LocalDb, number: i64, answer: Answer) -> Result<Answered, String> {
    super::answer(db, &CapturingEmitter::new(), 20, PROJECT, number, answer).await
}

async fn view(db: &LocalDb, number: i64) -> TenetView {
    get(db, PROJECT, number).await.unwrap().unwrap()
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
    let runtime = crate::storage::race_runtime();
    let db = runtime.block_on(fixture("tenets-concurrency.db"));
    let who = design();
    for round in 0..5_i64 {
        let emitter = CapturingEmitter::new();
        let (rt, db, who, sink) = (&runtime, &db, &who, &emitter);
        let mut numbers = crate::storage::race_on_threads((0..RACERS).map(|i| {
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
    assert_eq!(withdrawn.status, TenetStatus::Withdrawn);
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

/// An erratum corrects the rationale beneath an approved tenet without
/// touching what the operator ruled on, and only the proposing thread writes
/// one.
#[tokio::test]
async fn an_erratum_reads_beneath_the_rationale_and_leaves_the_verdict_alone() {
    let db = fixture("tenets-erratum.db").await;
    let emitter = CapturingEmitter::new();
    let tenet = propose_ok(
        &db,
        &design(),
        with_rationale("Measurements run on a schedule.", "Tracked in cairn/8247."),
    )
    .await;
    answer_with(&db, tenet.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let before = view(&db, tenet.number).await;

    let channels = proposer(CHANNELS, "channels");
    let refused = append_erratum(
        &db,
        &emitter,
        40,
        PROJECT,
        tenet.number,
        CHANNELS,
        &channels.principal,
        "It is cairn/8248.",
    )
    .await
    .unwrap_err();
    assert!(refused.contains("prj/design"), "names who can: {refused}");
    assert_eq!(
        append_erratum(
            &db,
            &emitter,
            40,
            PROJECT,
            tenet.number,
            DESIGN,
            &design().principal,
            "  "
        )
        .await
        .unwrap_err(),
        EMPTY_ERRATUM_REFUSAL
    );

    append_erratum(
        &db,
        &emitter,
        50,
        PROJECT,
        tenet.number,
        DESIGN,
        &design().principal,
        "The scheduled-measurement issue is cairn/8248, not cairn/8247.",
    )
    .await
    .unwrap();

    let after = view(&db, tenet.number).await;
    assert_eq!(
        after.row, before.row,
        "statement, rationale, verdict and row untouched"
    );
    assert_eq!(
        after.errata,
        vec![TenetErratum {
            at: 50,
            by_thread_id: DESIGN.into(),
            by: "prj/design".into(),
            text: "The scheduled-measurement issue is cairn/8248, not cairn/8247.".into(),
        }]
    );

    let read = crate::resources::tenets::read_entity(&db, "prj", "1", &[]).await;
    let at = |needle: &str| {
        read.find(needle)
            .unwrap_or_else(|| panic!("{needle} in {read}"))
    };
    assert!(at("## Rationale") < at("## Errata") && at("## Errata") < at("## Verdict"));
    assert!(read
        .contains("- The scheduled-measurement issue is cairn/8248, not cairn/8247. (prj/design,"));
    assert!(read.contains("Approved: yes"));
}

/// 2026-11-03 12:00 UTC.
const NOV_3: i64 = 1_793_707_200;
const STILL_PRIVATE: &str = "conditional tenet; the repo is still private";

/// Record `sign` evidence on tenet `number` from `source`, as the judge does.
async fn judged(db: &LocalDb, number: i64, source: &str, sign: &str, confidence: f64) {
    let tenet_id = view(db, number).await.row.id;
    let event = format!("event-{source}");
    db.execute(
        "INSERT INTO tenet_evidence_events (id, project_id, source_uri, source_kind, dedupe_key,
             owner_device_id, text, state, created_at)
         VALUES (?1, 'p', ?2, 'issue_resolution', ?1, 'device', 'work', 'done', 1)",
        cairn_db::turso::params![event.as_str(), source],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO tenet_evidence (id, project_id, tenet_id, event_id, source_uri, sign,
             confidence, measured_by, model, owner_device_id, evaluated_at)
         VALUES (?1, 'p', ?2, ?3, ?4, ?5, ?6, 'native', 'm', 'device', ?7)",
        cairn_db::turso::params![
            format!("evidence-{source}"),
            tenet_id.as_str(),
            event.as_str(),
            source,
            sign,
            confidence,
            NOV_3
        ],
    )
    .await
    .unwrap();
}

/// An approved #1 with two contradictions and one support.
async fn judged_tenet(name: &str) -> LocalDb {
    let db = fixture(name).await;
    let tenet = propose_ok(
        &db,
        &design(),
        proposal("If the repo opens, the mirror guard retires."),
    )
    .await;
    answer_with(&db, tenet.number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    judged(&db, 1, "cairn://p/prj/5314", "contradicts", 0.71).await;
    judged(&db, 1, "cairn://p/prj/5984", "contradicts", 0.70).await;
    judged(&db, 1, "cairn://p/prj/4801", "supports", 0.9).await;
    db
}

async fn dismiss_as(
    db: &LocalDb,
    number: i64,
    thread: &str,
    source: &str,
    reason: &str,
) -> Result<evidence::Dismissed, String> {
    evidence::dismiss(
        db,
        &CapturingEmitter::new(),
        NOV_3,
        PROJECT,
        number,
        thread,
        evidence::Dismissal {
            source_uri: source.into(),
            reason: reason.into(),
        },
    )
    .await
}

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

#[tokio::test]
async fn a_dismissed_row_reads_with_who_dismissed_it_when_and_why() {
    let db = judged_tenet("tenets-dismiss-read.db").await;
    dismiss_as(
        &db,
        1,
        DESIGN,
        "cairn://p/prj/5984",
        "conditional tenet;\nthe repo is still private",
    )
    .await
    .unwrap();

    let json = crate::resources::tenets::read_entity(
        &db,
        "prj",
        "1",
        &[cairn_common::query::QueryParam {
            key: "format".into(),
            value: "json".into(),
        }],
    )
    .await;
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let row = |source: &str| {
        json["evidence"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["sourceUri"] == source)
            .cloned()
            .unwrap()
    };
    assert_eq!(
        row("cairn://p/prj/5984")["dismissal"],
        serde_json::json!({
            "at": NOV_3,
            "byThreadId": DESIGN,
            "by": "prj/design",
            "reason": "conditional tenet;\nthe repo is still private",
        })
    );
    assert!(row("cairn://p/prj/5314")["dismissal"].is_null());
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
    crate::threads::crud::delete(&db, &emitter, DESIGN)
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
    crate::threads::crud::delete(&db, &emitter, CHANNELS)
        .await
        .unwrap();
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
