use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_common::requests::*;
use cairn_core::operator_requests::registry::{self, ConsumerReport, RequestConsumer};
use cairn_core::operator_requests::testing::*;
use cairn_core::operator_requests::{
    accept, dispatch_accepted, file, get, list, refresh, wait, withdraw_with, WithdrawalInput,
};
use cairn_core::threads::headlines;
use serde_json::json;

use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::services::testing::TestServicesBuilder;
use std::sync::Arc;

mod outcome_delivery;
mod production_lift_drain;
mod secret_slot_supply;

fn local_operator() -> (PrincipalRef, AppearanceSnapshot) {
    device_owner(chrono::Utc::now().timestamp_millis())
}

async fn accept_card(orch: &Orchestrator, r: &OperatorRequest) -> Result<OperatorRequest, String> {
    let (p, a) = local_operator();
    accepted(
        accept(
            orch,
            &r.id,
            r.revision,
            r.facts.as_ref().unwrap().version,
            &p,
            &a,
        )
        .await,
    )
}

fn report(outcome: RequestAttemptOutcome, verified: bool, settled: bool) -> ConsumerReport {
    ConsumerReport {
        outcome,
        document: json!({"verified":verified}),
        settled,
        built_commit: Some(commit('b')),
    }
}

async fn home(orch: &Orchestrator, run: &str) -> String {
    cairn_core_base::run_context::lookup_home_uri_by_run_id(&orch.db.local, run)
        .await
        .unwrap()
}

fn device_owner(verified_at_ms: i64) -> (PrincipalRef, AppearanceSnapshot) {
    let principal = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DeviceOwnerAuthentication,
        VerificationStatus::Verified,
        Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("device_owner_authentication").unwrap(),
        verified_at_ms,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "test-device".into(),
        },
        verification,
        verified_at_ms,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    (principal, appearance)
}

#[tokio::test]
async fn a_request_carries_the_headline_written_about_it() {
    let orch = fixture().await;
    for statement in [
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('hl-writer','project','writer',1,1)",
        "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('hl-job','project','hl-writer','Writer','running',1,1,'writer')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('hl-run','project','hl-job','live',1,1,'resume')",
    ] {
        sql(&orch, statement).await;
    }
    register(&orch, RequestKind::Rebuild);
    let request = file_rebuild(&orch, "hl-run", "ship the fix").await;
    assert_eq!(
        request.requesters[0].origin_uri,
        "cairn://p/project/t/writer"
    );
    let read = |id: String| {
        let orch = &orch;
        async move { get(orch, &id).await.unwrap().unwrap().headline }
    };
    assert_eq!(read(request.id.clone()).await, None);

    let store = cairn_core::threads::testing::seed_record(&orch.db.local, "hl-writer").await;
    for (ts, line, link) in [
        ("2026-11-10T01:00:00Z", "Older word.", request.uri.as_str()),
        (
            "2026-11-10T02:00:00Z",
            "Rebuilding lands the drain fix.",
            request.uri.as_str(),
        ),
        ("2026-11-10T03:00:00Z", "Unrelated.", "cairn://p/project/99"),
    ] {
        store
            .execute(
                "INSERT INTO headlines(ts, line, ref, until) VALUES (?1, ?2, ?3, '2099-01-01T00:00:00Z')",
                cairn_db::turso::params![ts, line, link],
            )
            .await
            .unwrap();
    }
    let expected = Some(headlines::HeadlineAbout {
        line: "Rebuilding lands the drain fix.".into(),
        uri: "cairn://p/project/t/writer/db/headlines/2".into(),
    });
    assert_eq!(read(request.id.clone()).await, expected);
    let listed = list(&orch, RequestFilter::default(), None).await.unwrap();
    assert_eq!(listed[0].headline, expected);
}

#[tokio::test]
async fn lookup_accepts_numbered_and_storage_id_references() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let filed = file_rebuild(&orch, "run", "ship it").await;
    let segment = filed.uri.rsplit('/').next().unwrap();
    assert!(segment.parse::<i64>().is_ok());
    let by_number = get(&orch, segment).await.unwrap().unwrap();
    let by_id = get(&orch, &filed.id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&by_number).unwrap(),
        serde_json::to_value(&by_id).unwrap()
    );
    assert_eq!(by_number.id, filed.id);
    assert_eq!(refresh(&orch, segment).await.unwrap().unwrap().id, filed.id);
    assert_eq!(
        refresh(&orch, &filed.id).await.unwrap().unwrap().id,
        filed.id
    );
    assert!(get(&orch, "9223372036854775807").await.unwrap().is_none());
    assert!(get(&orch, "missing-request").await.unwrap().is_none());
    let current = get(&orch, segment).await.unwrap().unwrap();
    accept_card(&orch, &current).await.unwrap();
}

#[tokio::test]
async fn production_unavailable_refuses_filing_and_acceptance_without_authorizing() {
    let mut orch = fixture().await;
    for kind in [RequestKind::Rebuild, RequestKind::LiftDrain] {
        let e = file(&orch, &callback("run"), input(kind, Some("sm"), "need it"))
            .await
            .unwrap_err();
        assert!(
            e.contains(kind.as_str()) && e.contains("UNAVAILABLE"),
            "{e}"
        );
    }
    assert!(list(&orch, RequestFilter::default(), None)
        .await
        .unwrap()
        .is_empty());
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "persisted intent").await;
    orch.operator_requests = Arc::new(registry::RequestRegistry::default());
    let error = accept_card(&orch, &card).await.unwrap_err();
    assert!(
        error.contains("rebuild") && error.contains("UNAVAILABLE"),
        "{error}"
    );
    assert!(get(&orch, &card.id)
        .await
        .unwrap()
        .unwrap()
        .attempts
        .is_empty());
}

#[tokio::test]
async fn a_joined_filing_says_it_joined_and_who_else_is_waiting() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let first = file(
        &orch,
        &callback("run"),
        input(RequestKind::Rebuild, None, "ship it"),
    )
    .await
    .unwrap();
    let (text, data) = wait::filed_reply(&first, &[]);
    assert!(
        text.starts_with(&format!("Filed {} (rebuild, open): ", first.request.uri)),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "Its outcome wakes {} when it settles",
            home(&orch, "run").await
        )),
        "{text}"
    );
    assert_eq!(data["joined"], false);

    let joined = file(
        &orch,
        &callback("thread-run"),
        input(RequestKind::Rebuild, None, "me too"),
    )
    .await
    .unwrap();
    assert_eq!(joined.request.id, first.request.id);
    let (text, data) = wait::filed_reply(&joined, &[]);
    assert!(
        text.starts_with(&format!(
            "Joined {} (rebuild, open), an existing request cairn://p/project/1 already waiting on: ",
            joined.request.uri
        )),
        "{text}"
    );
    assert_eq!(
        data,
        json!({
            "uri": joined.request.uri, "kind": "rebuild", "state": "open",
            "created": joined.request.created_at, "joined": true
        })
    );
}

#[tokio::test]
async fn a_withdrawal_says_whether_the_request_stays_open_or_is_withdrawn() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "ship it").await;
    file_rebuild(&orch, "thread-run", "me too").await;
    let uri = &card.uri;
    let keys = |data: &serde_json::Value| {
        let mut keys: Vec<String> = data.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    };
    let small = |text: &str, data: &serde_json::Value| {
        let serialized = json!({"summary": text, "data": data}).to_string();
        assert!(
            serialized.len() < 600,
            "{} bytes: {serialized}",
            serialized.len()
        );
    };

    let input = || WithdrawalInput::parse(&json!({"withdraw": true})).unwrap();
    let still_open = withdraw_with(&orch, &callback("thread-run"), &card.id, input())
        .await
        .unwrap();
    let (text, data) = wait::withdrawal_reply(&still_open, &[]);
    assert!(text.contains("The request is open."), "{text}");
    assert_eq!(
        keys(&data),
        ["created", "kind", "state", "uri", "withdrawals"]
    );
    assert_eq!(data["state"], "open");
    assert_eq!(
        data["withdrawals"][0]["origin"],
        "cairn://p/project/t/devops"
    );
    small(&text, &data);

    let withdrawn = withdraw_with(&orch, &callback("run"), &card.id, input())
        .await
        .unwrap();
    let (text, data) = wait::withdrawal_reply(&withdrawn, &[]);
    assert!(text.contains("The request is withdrawn."), "{text}");
    assert_eq!(data["uri"].as_str(), Some(uri.as_str()));
    assert_eq!(data["state"], "withdrawn");
    assert_eq!(data["withdrawals"].as_array().unwrap().len(), 1);
    assert_eq!(data["withdrawals"][0]["origin"], "cairn://p/project/1");
    small(&text, &data);
}

#[tokio::test]
async fn rebuild_requirements_are_fixed_and_unlanded_commits_are_refused() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let first = file_rebuild(&orch, "run", "bare main").await;
    assert_eq!(first.requesters[0].requirements.commits, vec![commit('b')]);
    let mut ask = input(RequestKind::Rebuild, None, "unlanded");
    ask.requirements.commits = vec![commit('c')];
    let error = file(&orch, &callback("thread-run"), ask).await.unwrap_err();
    assert!(
        error.contains("unlanded") && error.contains(&commit('c')),
        "{error}"
    );
    consumer.facts.lock().unwrap().main_commit = Some(commit('c'));
    assert_eq!(
        get(&orch, &first.id).await.unwrap().unwrap().requesters[0]
            .requirements
            .commits,
        vec![commit('b')]
    );
}

#[tokio::test]
async fn a_printed_commit_id_is_stored_as_its_full_id_and_the_reply_says_so() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let parsed = wait::split_filing(&json!({
        "kind": "rebuild",
        "requirements": {"commits": [PRINTED]},
        "rationale": "make the merged fix live",
    }))
    .unwrap();
    let filed = file(&orch, &callback("run"), parsed.input).await.unwrap();
    let stored = get(&orch, &filed.request.id).await.unwrap().unwrap();
    assert_eq!(
        stored.requesters[0].requirements.commits,
        vec![printed_commit()]
    );
    let (text, _) = wait::filed_reply(&filed, &parsed.adjustments);
    assert!(
        text.contains(&format!(
            "Adjusted: `requirements.commits[0]` `{PRINTED}` \u{2192} `{}`",
            printed_commit()
        )),
        "{text}"
    );

    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let mut ask = input(RequestKind::Rebuild, None, "other forms");
    ask.requirements.commits = vec![PRINTED.to_uppercase(), "main".into(), commit('a')];
    let filed = file(&orch, &callback("run"), ask).await.unwrap();
    let stored = get(&orch, &filed.request.id).await.unwrap().unwrap();
    assert_eq!(
        stored.requesters[0].requirements.commits,
        vec![printed_commit(), commit('a'), commit('b')]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    );
    let entries: Vec<&str> = filed
        .adjustments
        .iter()
        .map(|adjustment| adjustment.location.as_str())
        .collect();
    assert_eq!(
        entries,
        ["requirements.commits[0]", "requirements.commits[1]"]
    );
}

#[tokio::test]
async fn a_rebuild_requirement_that_is_not_one_commit_on_main_is_refused_by_entry() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let refusal = |commits: Vec<String>| {
        let orch = &orch;
        async move {
            let mut ask = input(RequestKind::Rebuild, None, "refused");
            ask.requirements.commits = commits;
            file(orch, &callback("run"), ask).await.unwrap_err()
        }
    };

    let ambiguous = refusal(vec![commit('a'), "abcdef".into()]).await;
    for expected in [
        "`requirements.commits[1]` `abcdef`",
        "2 commits share",
        &shared('0')[..12],
        &shared('1')[..12],
        "\"subject abcdef0\"",
    ] {
        assert!(ambiguous.contains(expected), "{expected}: {ambiguous}");
    }

    let absent = refusal(vec!["deadbeefdead".into()]).await;
    assert!(
        absent.contains("`requirements.commits[0]` `deadbeefdead` names no commit"),
        "{absent}"
    );

    let unlanded = refusal(vec![commit('c')[..12].to_string()]).await;
    assert!(
        unlanded.contains(&format!(
            "`requirements.commits[0]` `{}`: commit {} exists but is not reachable on main",
            &commit('c')[..12],
            commit('c')
        )),
        "{unlanded}"
    );

    let too_many = refusal(vec![commit('a'); 101]).await;
    assert!(
        too_many.contains("names 101 commits; at most 100"),
        "{too_many}"
    );

    assert!(list(&orch, RequestFilter::default(), None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_contained_join_is_rebound_and_the_record_names_the_requesters() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let shown = file_rebuild(&orch, "run", "first ask").await;
    let joined = file_rebuild(&orch, "thread-run", "second ask").await;
    assert_eq!(joined.id, shown.id);
    assert_ne!(joined.revision, shown.revision);
    let accepted = accept_card(&orch, &shown).await.unwrap();
    let bound = &accepted.attempts[0].acceptance;
    assert_eq!(
        bound.shown_facts_version,
        Some(shown.facts.as_ref().unwrap().version)
    );
    let requesters = bound
        .rebound
        .iter()
        .find(|change| change.field == materiality::FactField::Requesters)
        .expect("the join is recorded");
    for contribution in &joined.requesters {
        assert!(
            requesters.to.contains(&contribution.id),
            "{} names {}",
            requesters.to,
            contribution.id
        );
    }
}

#[tokio::test]
async fn a_join_with_contained_commits_is_accepted_and_an_unresolved_build_still_blocks() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let shown = file_rebuild(&orch, "run", "shown b").await;
    let accepted = accept_card(&orch, &shown).await.unwrap();
    assert_eq!(
        accepted.attempts[0].acceptance.candidate_commit,
        Some(commit('b'))
    );
    {
        let mut f = consumer.facts.lock().unwrap();
        f.main_commit = Some(commit('c'));
        f.candidate_commit = Some(commit('c'));
    }
    let successor = file_rebuild(&orch, "thread-run", "late ask").await;
    assert_ne!(successor.id, shown.id);
    let joined = file_rebuild(&orch, "run", "another successor ask").await;
    assert_eq!(joined.id, successor.id);
    assert_ne!(joined.revision, successor.revision);
    let error = accept_card(&orch, &successor).await.unwrap_err();
    assert!(error.contains("unresolved"), "{error}");
    let current = get(&orch, &joined.id).await.unwrap().unwrap();
    assert!(accept_card(&orch, &current)
        .await
        .unwrap_err()
        .contains("unresolved"));
    dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    consumer
        .context()
        .report(
            &orch,
            "complete-earlier",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    assert!(accept_card(&orch, &current).await.is_ok());
}
