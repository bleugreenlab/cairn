use crate::execution::checks::requests::tests::row_fixture;
use cairn_core::execution::checks::requests::answered::{
    note_at_resolution, on_observation, on_refusal, reuse_note, write_note, Noted,
    NOT_PLACED_BOUND_MS, TOLD_NOT_PLACED,
};
use cairn_core::execution::checks::requests::testing::{insert_request, put_payload, row};
use cairn_core::execution::checks::requests::{
    delivery, now_ms, request_value, CheckRequestAnswer,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

fn context(commit: &str) -> String {
    format!(
        r#"{{"governing_revision":{{"InTreeCommit":"{commit}"}},"project_key":"proj","placement":{{"selector":null,"verdict_platforms":["linux"],"executor_name":null,"note":null}},"capture":{{"authority":"exact","revision":"{commit}","headBefore":null,"headAfter":"{commit}","gitTree":null,"baseBranch":null,"baseCommit":null,"advanced":false,"attempts":null,"provenance":"exact snapshot of commit `{commit}`; not prepared against any base"}},"runtime_instruments":[]}}"#
    )
}

async fn seed_requester(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             UPDATE jobs SET issue_id='i',execution_id='e',node_name='builder',uri_segment='builder' WHERE id='j';
             INSERT INTO runs(id,project_id,job_id,issue_id,created_at,updated_at) VALUES('j-run','p','j','i',1,1);
             INSERT INTO sessions(id,job_id,status,sequence,created_at,updated_at) VALUES('s','j','open',1,1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('t','s','j-run','j',1,'yielded','initial',1,1,1);",
        )
        .await
        .unwrap();
}

async fn queued(orch: &Orchestrator, suite: &str, tree: &str, input: &str, set: &str) -> String {
    let id = insert_request(
        orch,
        "queued",
        &format!(
            "suite='{suite}', cadence='requested', tree_hash='{tree}', input_hash='{input}',
             commit_sha='{tree}-commit'{set}"
        ),
    )
    .await;
    put_payload(
        &orch.db.local,
        &id,
        "context",
        &context(&format!("{tree}-commit")),
    )
    .await;
    let uri = row(orch, &id).await.uri("proj");
    cairn_core::internal::orchestrator::wakes::hand_settle_wake_to(orch, "j", &uri)
        .await
        .unwrap();
    id
}

async fn observe(
    orch: &Orchestrator,
    number: u64,
    suite: &str,
    tree: &str,
    input: &str,
    job: &str,
    ran_at: i64,
) -> String {
    observe_on(orch, number, suite, tree, input, job, ran_at, None).await
}

#[allow(clippy::too_many_arguments)]
async fn observe_on(
    orch: &Orchestrator,
    number: u64,
    suite: &str,
    tree: &str,
    input: &str,
    job: &str,
    ran_at: i64,
    arch: Option<&str>,
) -> String {
    let id = format!("observation-{number}");
    orch.db
        .local
        .execute(
            "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
                ran_at,duration_ms,cadence,output_tail,public_handle,verdict_platform,job_id,number,
                verdict_arch)
             VALUES(?1,'p',?2,?3,?4,?5,'env',0,'passed',1,1,1,1,?6,1,'review','ok',?1,'linux',?7,?8,?9)",
            cairn_db::turso::params![
                id.as_str(),
                format!("{tree}-commit"),
                tree,
                suite,
                input,
                ran_at,
                job,
                number as i64,
                arch.map(str::to_string)
            ],
        )
        .await
        .unwrap();
    id
}

async fn count(orch: &Orchestrator, sql: &str, value: String) -> i64 {
    orch.db
        .local
        .query_one(sql, (value,), |row| row.i64(0))
        .await
        .unwrap()
}

async fn receipts(orch: &Orchestrator, fact_key: String) -> i64 {
    count(
        orch,
        "SELECT COUNT(*) FROM delivery_receipts WHERE fact_key=?1",
        fact_key,
    )
    .await
}

async fn told(orch: &Orchestrator, prefix: &str) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT content FROM messages WHERE content LIKE ?1",
            (format!("{prefix}%"),),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn park(orch: &Orchestrator, id: &str, uri: &str) {
    let condition = serde_json::json!({
        "kind": "check_requests", "uri": uri, "project_id": "p", "ids": [id],
    })
    .to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
             VALUES(?1,'j','j-run','s','t','tool',?2,'pending',1,'check_requests')",
            (format!("wait-{id}"), condition),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_qualified_request_is_told_only_of_its_own_architecture() {
    for (arch, told) in [("x86_64", true), ("aarch64", false)] {
        let (_root, orch) = row_fixture().await;
        observe_on(
            &orch,
            501,
            "uri-wasm",
            "T",
            "other-key",
            "x",
            10,
            Some(arch),
        )
        .await;
        let id = insert_request(
            &orch,
            "queued",
            "suite='uri-wasm', cadence='requested', tree_hash='T', input_hash='request-key',
             commit_sha='T-commit'",
        )
        .await;
        put_payload(
            &orch.db.local,
            &id,
            "context",
            &context("T-commit").replace("[\"linux\"]", "[\"linux/x86_64\"]"),
        )
        .await;
        note_at_resolution(&orch, &orch.db.local, &id).await;
        assert_eq!(
            reuse_note(&orch.db.local, "p", &id).await.is_some(),
            told,
            "{arch}"
        );
    }
}

#[tokio::test]
async fn a_verdict_on_the_tree_under_another_key_is_noted_not_reused() {
    let (_root, orch) = row_fixture().await;
    observe(&orch, 501, "rust-lint", "T", "review-key", "x", 10).await;
    let id = queued(&orch, "rust-lint", "T", "request-key", "").await;

    note_at_resolution(&orch, &orch.db.local, &id).await;

    let (note, _) = reuse_note(&orch.db.local, "p", &id)
        .await
        .expect("the request carries the note");
    for expected in [
        "`rust-lint` passed at `T-commit`",
        "cairn://p/proj/check-observations/501",
        "(review, selection unrecorded)",
        "asks a different question",
        "this request is an exact snapshot of its commit; the keys differ in a part neither row records",
    ] {
        assert!(note.contains(expected), "{expected} missing from {note}");
    }
    let open = row(&orch, &id).await;
    assert_eq!(open.state, "queued");
    assert!(open.observation_id.is_none(), "nothing was reused");

    let page = request_value(&orch, orch.db.local.clone(), "proj", &open)
        .await
        .unwrap();
    assert_eq!(page["recordedElsewhere"], note.as_str(), "{page}");
    let uri = open.uri("proj");
    let notice = delivery::settled_notice(
        &orch.db.local,
        &uri,
        &open,
        &CheckRequestAnswer::Cancelled {
            reason: "cancelled by its requester; no verdict".into(),
        },
    )
    .await;
    assert!(
        notice.contains(&format!("Recorded elsewhere: {note}.")),
        "{notice}"
    );
}

async fn observe_reusable(
    orch: &Orchestrator,
    number: u64,
    tree: &str,
    input: &str,
    environment: &str,
) -> String {
    let id = format!("observation-{number}");
    let schema = cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    orch.db
        .local
        .execute(
            "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
                ran_at,duration_ms,cadence,output_tail,public_handle,verdict_platform,job_id,number,
                runner_build_id,check_semantics_id,verdict_environment_hash,config_source,defined_by_commit_sha)
             VALUES(?1,'p',?2,?3,'rust-lint',?4,'env',0,'passed',1,1,1,?5,10,1,'review','ok',?1,'linux','x',?6,
                ?7,?9,?8,'in_tree',?2)",
            cairn_db::turso::params![
                id.as_str(),
                format!("{tree}-commit"),
                tree,
                input,
                schema,
                number as i64,
                "source-v1:another-build",
                environment,
                cairn_checkenv::check_semantics_identity()
            ],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO check_result_cache(project_id,tree_hash,input_hash,check_name,environment_fingerprint,
                result_schema_version,source_observation_id,exit_code,passed,output_tail,duration_ms,ran_at,
                verdict_platform,verdict_environment_hash,config_source,defined_by_commit_sha)
             VALUES('p',?2,?3,'rust-lint','env',?4,?1,0,1,'ok',1,10,'linux',?5,'in_tree',?6)",
            cairn_db::turso::params![
                id.as_str(),
                tree,
                input,
                schema,
                environment,
                format!("{tree}-commit")
            ],
        )
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn a_verdict_under_the_requests_own_key_settles_it_from_the_record() {
    let (_root, orch) = row_fixture().await;
    seed_requester(&orch).await;
    let id = queued(
        &orch,
        "rust-lint",
        "T",
        "K",
        ", reuse_environment_hash='ENV'",
    )
    .await;
    let elsewhere = queued(
        &orch,
        "rust-lint",
        "T",
        "K",
        ", reuse_environment_hash='OTHER-ENV'",
    )
    .await;
    let afresh = queued(
        &orch,
        "rust-lint",
        "T",
        "K",
        ", reuse_environment_hash='ENV', retry=1",
    )
    .await;
    let observation = observe_reusable(&orch, 502, "T", "K", "ENV").await;

    on_observation(&orch, "p", &observation).await.unwrap();

    for (other, why) in [
        (&elsewhere, "the reuse check refuses it here"),
        (&afresh, "asked for a fresh run (retry)"),
    ] {
        let open = row(&orch, other).await;
        assert_eq!(open.state, "queued", "{why}");
        assert!(open.observation_id.is_none(), "{why}");
        let (note, _) = reuse_note(&orch.db.local, "p", other).await.expect(why);
        assert!(note.contains(why), "{note}");
    }

    let settled = row(&orch, &id).await;
    assert_eq!(settled.state, "recorded", "{:?}", settled.evidence);
    assert_eq!(
        settled.observation_id.as_deref(),
        Some(observation.as_str())
    );
    let answer = CheckRequestAnswer::of_settled(&settled).unwrap();
    let CheckRequestAnswer::Complete { result } = &answer else {
        panic!("{answer:?}");
    };
    assert_eq!(result.disposition, "cached");
    assert!(result.passed);
    assert_eq!(told(&orch, "[Check request settled]").await.len(), 1);
}

#[tokio::test]
async fn a_same_key_verdict_before_filing_is_named_unless_reuse_takes_it() {
    let (_root, orch) = row_fixture().await;
    observe_reusable(&orch, 511, "T", "K", "ENV").await;
    for (set, environment, expected) in [
        ("", "ENV", None),
        ("", "OTHER-ENV", Some("the reuse check refuses it here")),
        (", retry=1", "ENV", Some("asked for a fresh run (retry)")),
    ] {
        let id = queued(
            &orch,
            "rust-lint",
            "T",
            "K",
            &format!(", reuse_environment_hash='{environment}'{set}"),
        )
        .await;
        note_at_resolution(&orch, &orch.db.local, &id).await;
        let note = reuse_note(&orch.db.local, "p", &id)
            .await
            .map(|(note, _)| note);
        match expected {
            None => assert_eq!(note, None, "reuse answers it"),
            Some(why) => assert!(
                note.as_deref().is_some_and(|note| note.contains(why)),
                "{why}: {note:?}"
            ),
        }
    }
}

#[tokio::test]
async fn a_note_is_written_only_on_an_open_request() {
    let (_root, orch) = row_fixture().await;
    let settled = insert_request(&orch, "recorded", "cadence='requested'").await;
    assert_eq!(
        write_note(&orch.db.local, &settled, "n").await,
        Noted::NotOpen
    );
    let open = insert_request(&orch, "queued", "cadence='requested'").await;
    assert_eq!(write_note(&orch.db.local, &open, "n").await, Noted::Written);
    assert_eq!(write_note(&orch.db.local, &open, "n").await, Noted::Already);
}

#[tokio::test]
async fn a_verdict_on_the_filers_later_head_tells_it_once() {
    let (_root, orch) = row_fixture().await;
    seed_requester(&orch).await;
    let id = queued(&orch, "rust-lint", "T1", "K1", "").await;
    let uri = row(&orch, &id).await.uri("proj");
    let key = format!("condition:{uri}:answered-elsewhere");

    let later = observe(&orch, 503, "rust-lint", "T2", "K2", "j", 1_000).await;
    on_observation(&orch, "p", &later).await.unwrap();
    assert_eq!(receipts(&orch, key.clone()).await, 1);
    let notices = told(&orch, "[Check request answered elsewhere]").await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    for expected in [
        uri.as_str(),
        "is still waiting",
        "your later head `T2-commit`",
        "cairn://p/proj/check-observations/503",
        "action:\"cancel\"",
    ] {
        assert!(
            notices[0].contains(expected),
            "{expected} missing from {}",
            notices[0]
        );
    }
    assert_eq!(row(&orch, &id).await.state, "queued");
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM wake_subscriptions WHERE job_id='j' AND source_ref=?1 AND one_shot=1",
            uri.clone()
        )
        .await,
        1,
        "the settle wake is still armed"
    );

    let again = observe(&orch, 504, "rust-lint", "T3", "K3", "j", 2_000).await;
    on_observation(&orch, "p", &again).await.unwrap();
    assert_eq!(receipts(&orch, key).await, 1, "once per request");
    assert_eq!(
        told(&orch, "[Check request answered elsewhere]")
            .await
            .len(),
        1
    );

    let at_head = queued(
        &orch,
        "rust-lint",
        "T9",
        "K9",
        ", revision_spec='T9-commit', filed_at_own_head=1",
    )
    .await;
    let at_head_uri = row(&orch, &at_head).await.uri("proj");
    let newer = observe(&orch, 509, "rust-lint", "T10", "K10", "j", 5_000).await;
    on_observation(&orch, "p", &newer).await.unwrap();
    assert_eq!(
        receipts(&orch, format!("condition:{at_head_uri}:answered-elsewhere")).await,
        1,
        "an explicit revision filed at the filer's head is told of its later head"
    );

    let explicit = queued(
        &orch,
        "rust-lint",
        "T7",
        "K7",
        ", revision_spec='T7-commit'",
    )
    .await;
    let explicit_uri = row(&orch, &explicit).await.uri("proj");
    let head = observe(&orch, 507, "rust-lint", "T8", "K8", "j", 4_000).await;
    on_observation(&orch, "p", &head).await.unwrap();
    assert_eq!(
        receipts(
            &orch,
            format!("condition:{explicit_uri}:answered-elsewhere")
        )
        .await,
        0,
        "an explicit revision is not told of the filer's later head"
    );
    assert!(reuse_note(&orch.db.local, "p", &explicit).await.is_none());

    let parked = queued(&orch, "rust-tests", "T5", "K5", "").await;
    let parked_uri = row(&orch, &parked).await.uri("proj");
    park(&orch, &parked, &parked_uri).await;
    let armed = now_ms() - 60_000;
    let landed = observe(&orch, 505, "rust-tests", "T6", "K6", "j", 3_000).await;
    on_observation(&orch, "p", &landed).await.unwrap();
    assert_eq!(
        receipts(&orch, format!("condition:{parked_uri}:answered-elsewhere")).await,
        0,
        "no notice to a parked filer"
    );
    use cairn_core::runs::durable_suspend::{Condition, Record};
    let record = Record {
        id: "wait-1".into(),
        job_id: "j".into(),
        run_id: "j-run".into(),
        session_id: "s".into(),
        turn_id: "t".into(),
        tool_use_id: "tool".into(),
        condition: Condition::CheckRequests {
            uri: parked_uri.clone(),
            project_id: "p".into(),
            ids: vec![parked.clone()],
        },
        deadline: None,
        created: armed,
    };
    let answer = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        cairn_core::runs::owned_wait::trigger(orch.clone(), orch.db.local.clone(), record),
    )
    .await
    .expect("the wait resumes on the note")
    .unwrap();
    let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["outcome"], "answered_elsewhere", "{answer}");
    assert!(
        answer["requests"][0]["recordedElsewhere"]
            .as_str()
            .is_some_and(|note| note.contains("check-observations/505")),
        "{answer}"
    );
}

#[tokio::test]
async fn a_request_no_machine_takes_tells_its_filer_once() {
    let (_root, orch) = row_fixture().await;
    seed_requester(&orch).await;
    let refused = ", held_by='declined by fedora (low memory for clippy)', held_count=2518,
                   held_at_ms=1, queued_at_ms=1, state_since_ms=1";
    let id = queued(&orch, "rust-lint", "T", "K", refused).await;
    let uri = row(&orch, &id).await.uri("proj");
    let key = format!("condition:{uri}:not-placed");

    on_refusal(&orch, &orch.db.local, &id, NOT_PLACED_BOUND_MS - 1_000).await;
    assert_eq!(receipts(&orch, key.clone()).await, 0, "inside the bound");

    let now = NOT_PLACED_BOUND_MS + 10_000;
    on_refusal(&orch, &orch.db.local, &id, now).await;
    assert_eq!(receipts(&orch, key.clone()).await, 1);
    let notices = told(&orch, "[Check request not placed]").await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    let unplaced = delivery::Unplaced::of(&row(&orch, &id).await, "proj", now);
    assert_eq!(unplaced.json()["text"], unplaced.sentence().as_str());
    for expected in [
        unplaced.sentence().as_str(),
        "2518 refusals",
        "declined by fedora (low memory for clippy)",
        "It stays queued",
    ] {
        assert!(
            notices[0].contains(expected),
            "{expected} missing from {}",
            notices[0]
        );
    }

    on_refusal(&orch, &orch.db.local, &id, now + 60_000).await;
    TOLD_NOT_PLACED.lock().unwrap().remove(&id);
    on_refusal(&orch, &orch.db.local, &id, now + 120_000).await;
    assert_eq!(receipts(&orch, key).await, 1, "once per request");
    assert_eq!(told(&orch, "[Check request not placed]").await.len(), 1);

    let parked = queued(&orch, "rust-tests", "T2", "K2", refused).await;
    let parked_uri = row(&orch, &parked).await.uri("proj");
    park(&orch, &parked, &parked_uri).await;
    on_refusal(&orch, &orch.db.local, &parked, now).await;
    assert_eq!(
        receipts(&orch, format!("condition:{parked_uri}:not-placed")).await,
        0,
        "a parked filer is told by its wait"
    );
}
