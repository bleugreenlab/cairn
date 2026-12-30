use super::{exclusive_ddl, lifecycle_fixture, seed_builder_execution_snapshot, text};
use cairn_core::credentials::{ApiProvider, ProviderAuth};
use cairn_core::internal::backends::http_loop::scripted::{chat_text, UNKNOWN_TOOL};
use cairn_core::internal::orchestrator::{attention_push, Orchestrator};
use cairn_db::turso::params;
use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionError, CompletionReply,
};
use serde_json::{json, Value};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

type Answer = Result<CompletionReply, CompletionError>;

struct HeldComplete {
    bodies: mpsc::Sender<Value>,
    answers: Mutex<mpsc::Receiver<Answer>>,
}

impl Complete for HeldComplete {
    fn complete(&self, call: CompletionCall<'_>) -> Answer {
        let _ = self.bodies.send(call.body);
        self.answers
            .lock()
            .unwrap()
            .recv()
            .unwrap_or_else(|error| Err(CompletionError::Stream(error.to_string())))
    }
}

struct Provider {
    bodies: mpsc::Receiver<Value>,
    answers: mpsc::Sender<Answer>,
}

impl Provider {
    fn install(orch: &mut Orchestrator) -> Self {
        let (sent, bodies) = mpsc::channel();
        let (answers, held) = mpsc::channel();
        let mut runtime = orch.models_runtime().clone();
        runtime.complete = Arc::new(HeldComplete {
            bodies: sent,
            answers: Mutex::new(held),
        });
        orch.set_models_runtime_for_test(runtime);
        Self { bodies, answers }
    }

    fn request(&self) -> Value {
        cairn_platform::runtime_regions::hand_off_and_block(|| {
            self.bodies.recv_timeout(Duration::from_secs(20))
        })
        .expect("the turn sends its request")
    }
}

async fn http_job(name: &str) -> (Orchestrator, Provider) {
    let (mut orch, _, _) = lifecycle_fixture(name).await;
    let provider = Provider::install(&mut orch);
    orch.add_account(
        ApiProvider::OpenRouter,
        "Unanswered fixture".into(),
        ProviderAuth::ApiKey {
            value: "sk-or-unanswered-fixture".into(),
        },
        None,
    )
    .unwrap();
    seed_builder_execution_snapshot(&orch).await;
    orch.db
        .local
        .execute_script(
            "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req';
             UPDATE runs SET status='exited' WHERE id='cold';
             UPDATE turns SET state='complete' WHERE id='t';
             UPDATE jobs SET model='openrouter/auto', current_turn_id='t' WHERE id='j';
             UPDATE sessions SET backend='openrouter', backend_id='s' WHERE id='s';",
        )
        .await
        .unwrap();
    orch.mark_startup_recovery_ready();
    (orch, provider)
}

fn operator_words(n: usize) -> String {
    format!("OPERATOR-WORDS-{n}")
}

fn notice_words(n: usize) -> String {
    format!("SIDE-NOTICE-{n}")
}

async fn deliver(orch: &Orchestrator, n: usize) {
    let id = format!("operator-{n}");
    let db = &orch.db.local;
    db.execute(
        r#"INSERT INTO messages(id, channel_type, sender_name, content, created_at, operator_author_provenance)
           VALUES(?1, 'thread', 'operator', ?2, 1,
                  '{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}')"#,
        params![id.as_str(), operator_words(n)],
    )
    .await
    .unwrap();
    attention_push::push(
        db,
        "j",
        "cairn://p/P/1",
        attention_push::Wake::Wake,
        attention_push::Boundary::Event,
        &format!("direct:{id}:operator_message:{id}"),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO suppressed_wakes(id, job_id, source_kind, source_ref, fact_kind, occurrences,
                                      latest_detail_uri, content, created_at, updated_at)
         VALUES(?1, 'j', 'issue_message', 'cairn://p/P/1', 'message', 1,
                'cairn://p/P/1', ?2, unixepoch(), unixepoch())",
        params![format!("notice-{n}"), notice_words(n)],
    )
    .await
    .unwrap();
}

async fn try_wake(orch: &Orchestrator) -> Result<(), String> {
    let launching = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::lifecycle::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Operator,
            &launching,
            "j",
            None,
            None,
            None,
        )
        .map(|_| ())
    })
    .await
    .unwrap()
}

async fn head(orch: &Orchestrator, column: &str) -> String {
    text(
        orch,
        &format!(
            "SELECT {column} FROM jobs j JOIN turns t ON t.id=j.current_turn_id
             JOIN runs r ON r.id=t.run_id WHERE j.id='j'"
        ),
    )
    .await
}

async fn settled(orch: &Orchestrator) {
    let run = head(orch, "r.id").await;
    for _ in 0..1000 {
        let status = head(orch, "r.status").await;
        let turn = head(orch, "t.state").await;
        if !matches!(status.as_str(), "starting" | "live")
            && !matches!(turn.as_str(), "pending" | "running")
            && orch.process_state.has_process(&run) != Some(true)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("run {run} never settled");
}

async fn assistant_rows(orch: &Orchestrator) -> String {
    text(
        orch,
        "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE event_type IN ('assistant','result:success')",
    )
    .await
}

async fn pending(orch: &Orchestrator) -> String {
    text(
        orch,
        "SELECT (SELECT COUNT(*) FROM attention_pushes WHERE delivered_event_id IS NULL AND retired_at IS NULL)
                || ':' || (SELECT COUNT(*) FROM suppressed_wakes WHERE delivered_at IS NULL)",
    )
    .await
}

#[track_caller]
fn assert_heard_once(body: &Value, turns: std::ops::RangeInclusive<usize>) {
    let wire = body["messages"].to_string();
    let mut last = 0;
    for n in turns {
        for words in [operator_words(n), notice_words(n)] {
            assert_eq!(wire.matches(&words).count(), 1, "{words}: {wire}");
        }
        let operator = wire.find(&operator_words(n)).unwrap();
        assert!(last < operator, "turn {n} is out of order: {wire}");
        last = operator;
        let quoted = |words: &str| wire.contains(&format!(">\\n{words}\\n</operator-message"));
        assert!(quoted(&operator_words(n)), "{wire}");
        assert!(!quoted(&notice_words(n)), "{wire}");
    }
}

async fn assert_unanswered_turn_is_heard_next(orch: &Orchestrator, provider: &Provider) {
    assert_eq!(assistant_rows(orch).await, "0");
    deliver(orch, 2).await;
    try_wake(orch).await.unwrap();
    assert_heard_once(&provider.request(), 1..=2);
    assert_eq!(pending(orch).await, "0:0");
    provider.answers.send(Ok(chat_text("done"))).unwrap();
    settled(orch).await;

    deliver(orch, 3).await;
    try_wake(orch).await.unwrap();
    assert_heard_once(&provider.request(), 1..=3);
    provider.answers.send(Ok(chat_text("done"))).unwrap();
    settled(orch).await;
}

async fn first_wake(orch: &Orchestrator, provider: &Provider) {
    deliver(orch, 1).await;
    try_wake(orch).await.unwrap();
    assert_heard_once(&provider.request(), 1..=1);
    assert_eq!(pending(orch).await, "0:0");
    assert_eq!(
        text(
            orch,
            "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE turn_id=(SELECT current_turn_id FROM jobs WHERE id='j')
               AND event_type IN ('user','user:seed')"
        )
        .await,
        "0",
        "only the push and the notice open this turn"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_stopped_before_its_reply_is_heard_by_the_next_turn() {
    let (orch, provider) = http_job("http-unanswered-stop.db").await;
    first_wake(&orch, &provider).await;
    let stopping = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::lifecycle::stop_job(&stopping, "j").unwrap()
    })
    .await
    .unwrap();
    provider.answers.send(Ok(chat_text("too late"))).unwrap();
    settled(&orch).await;
    assert_unanswered_turn_is_heard_next(&orch, &provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_the_provider_refuses_is_heard_by_the_next_turn() {
    let (orch, provider) = http_job("http-unanswered-error.db").await;
    first_wake(&orch, &provider).await;
    provider
        .answers
        .send(Err(CompletionError::Http {
            status: 400,
            message: "scripted refusal".into(),
            retry_after: None,
        }))
        .unwrap();
    settled(&orch).await;
    assert_unanswered_turn_is_heard_next(&orch, &provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_whose_connection_fails_is_heard_by_the_next_turn() {
    let (orch, provider) = http_job("http-unanswered-connection.db").await;
    first_wake(&orch, &provider).await;
    provider
        .answers
        .send(Err(CompletionError::Unreachable(
            "scripted connection failure".into(),
        )))
        .unwrap();
    settled(&orch).await;
    assert_unanswered_turn_is_heard_next(&orch, &provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_cut_by_a_restart_is_heard_by_the_next_turn() {
    let (before, held) = http_job("http-unanswered-restart.db").await;
    first_wake(&before, &held).await;

    let boot_at = chrono::Utc::now().timestamp() + 1;
    let config = tempfile::tempdir().unwrap();
    let mut orch = crate::execution::armed(
        Orchestrator::builder(
            before.db.clone(),
            before.services.clone(),
            config.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .credential_store(before.get_credential_store())
        .boot_at(boot_at)
        .build(),
    );
    let provider = Provider::install(&mut orch);
    let recovering = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::runs::queries::reconcile_stale_runs(
            &recovering,
            recovering.services.emitter.as_ref(),
            boot_at,
            &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
        );
    })
    .await
    .unwrap();
    orch.mark_startup_recovery_ready();
    settled(&orch).await;
    assert_eq!(head(&orch, "t.state").await, "interrupted");
    assert_unanswered_turn_is_heard_next(&orch, &provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_unanswered_wakes_are_heard_once_each_in_order() {
    let (orch, provider) = http_job("http-unanswered-twice.db").await;
    let refuse = || {
        provider
            .answers
            .send(Err(CompletionError::InvalidRequest("scripted".into())))
            .unwrap()
    };
    first_wake(&orch, &provider).await;
    refuse();
    settled(&orch).await;
    deliver(&orch, 2).await;
    try_wake(&orch).await.unwrap();
    assert_heard_once(&provider.request(), 1..=2);
    refuse();
    settled(&orch).await;
    assert_eq!(assistant_rows(&orch).await, "0");

    deliver(&orch, 3).await;
    try_wake(&orch).await.unwrap();
    assert_heard_once(&provider.request(), 1..=3);
    provider.answers.send(Ok(chat_text("done"))).unwrap();
    settled(&orch).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_returned_wake_is_heard_only_from_the_turn_that_carries_it_again() {
    let (orch, provider) = http_job("http-unanswered-returned.db").await;
    exclusive_ddl(
        &orch,
        "CREATE TRIGGER refuse_http_attach BEFORE UPDATE ON turns
         WHEN OLD.job_id='j' AND NEW.state='running'
         BEGIN SELECT RAISE(ABORT, 'fixture refused HTTP attachment'); END",
    )
    .await;
    deliver(&orch, 1).await;
    let error = try_wake(&orch).await.unwrap_err();
    assert!(error.contains("fixture refused HTTP attachment"), "{error}");
    assert_eq!(pending(&orch).await, "1:1");
    exclusive_ddl(&orch, "DROP TRIGGER refuse_http_attach").await;

    try_wake(&orch).await.unwrap();
    assert_heard_once(&provider.request(), 1..=1);
    assert_eq!(pending(&orch).await, "0:0");
    provider
        .answers
        .send(Err(CompletionError::InvalidRequest("scripted".into())))
        .unwrap();
    settled(&orch).await;
    assert_unanswered_turn_is_heard_next(&orch, &provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_with_a_stored_partial_reply_is_heard_once_before_that_reply() {
    let (orch, provider) = http_job("http-partial-reply.db").await;
    first_wake(&orch, &provider).await;
    let partial = serde_json::from_value(json!({
        "choices": [{"message": {
            "role": "assistant",
            "content": "PARTIAL-REPLY",
            "tool_calls": [{"id": "call-1", "type": "function",
                            "function": {"name": UNKNOWN_TOOL, "arguments": "{}"}}],
        }}],
    }))
    .unwrap();
    provider
        .answers
        .send(Ok(CompletionReply::Chat(partial)))
        .unwrap();
    provider.request();
    provider
        .answers
        .send(Err(CompletionError::InvalidRequest("scripted".into())))
        .unwrap();
    settled(&orch).await;
    assert_ne!(assistant_rows(&orch).await, "0");

    deliver(&orch, 2).await;
    try_wake(&orch).await.unwrap();
    let body = provider.request();
    assert_heard_once(&body, 1..=2);
    let wire = body["messages"].to_string();
    let reply = wire.find("PARTIAL-REPLY").unwrap();
    assert!(wire.find(&operator_words(1)).unwrap() < reply, "{wire}");
    assert!(reply < wire.find(&operator_words(2)).unwrap(), "{wire}");
    provider.answers.send(Ok(chat_text("done"))).unwrap();
    settled(&orch).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_text_only_model_opens_its_turn_without_the_picture_and_is_told_so() {
    use cairn_core_base::attachments::{
        store_attachment_bytes, AttachmentProvenance, AttachmentScope,
    };
    for (inputs, shown) in [(json!(["text", "image"]), true), (json!(["text"]), false)] {
        let (orch, provider) = http_job(&format!("http-opening-picture-{shown}.db")).await;
        orch.seed_model_catalog_for_test(
            serde_json::from_value(json!({
                "backend": "openrouter",
                "models": [{
                    "id": "openrouter/auto", "model": "openrouter/auto", "displayName": "Auto",
                    "modalities": {"input": inputs, "output": ["text"]},
                }],
                "options": [],
                "refreshedAt": 1,
                "error": null,
            }))
            .unwrap(),
        );
        let project = |column: &str| {
            format!(
                "SELECT p.{column} FROM jobs j JOIN projects p ON p.id=j.project_id WHERE j.id='j'"
            )
        };
        let scope = AttachmentScope::new(
            text(&orch, &project("id")).await,
            text(&orch, &project("key")).await,
        );
        let image = store_attachment_bytes(
            &orch.db.local,
            &scope,
            b"\x89PNG\r\n\x1a\nlocal".to_vec(),
            "shot.png",
            None,
            &AttachmentProvenance::default(),
        )
        .await
        .unwrap();
        cairn_core::messages::queued::enqueue_async(
            &orch.db.local,
            "j",
            &format!("look ![Pasted image]({})", image.uri),
            cairn_core::messages::queued::Delivery::Queue,
        )
        .await
        .unwrap();

        try_wake(&orch).await.unwrap();
        let wire = provider.request()["messages"].to_string();

        assert!(wire.contains(&image.uri), "{wire}");
        assert_eq!(wire.contains("base64,"), shown, "{wire}");
        assert_eq!(wire.contains("does not take images"), !shown, "{wire}");
        provider.answers.send(Ok(chat_text("done"))).unwrap();
        settled(&orch).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_that_declares_nothing_and_refuses_images_keeps_its_conversation() {
    use cairn_core::messages::queued::{enqueue_async, Delivery};
    use cairn_core_base::attachments::{
        store_attachment_bytes, AttachmentProvenance, AttachmentScope,
    };
    let (orch, provider) = http_job("http-undeclared-refuses-images.db").await;
    let project = |column: &str| {
        format!("SELECT p.{column} FROM jobs j JOIN projects p ON p.id=j.project_id WHERE j.id='j'")
    };
    let scope = AttachmentScope::new(
        text(&orch, &project("id")).await,
        text(&orch, &project("key")).await,
    );
    let image = store_attachment_bytes(
        &orch.db.local,
        &scope,
        b"\x89PNG\r\n\x1a\nlocal".to_vec(),
        "shot.png",
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap();
    for words in [
        format!("look ![Pasted image]({})", image.uri),
        "and now something else".to_string(),
    ] {
        enqueue_async(&orch.db.local, "j", &words, Delivery::Queue)
            .await
            .unwrap();
        try_wake(&orch).await.unwrap();
        let wire = provider.request()["messages"].to_string();
        assert!(wire.contains("base64,"), "the picture is tried: {wire}");
        provider
            .answers
            .send(Err(CompletionError::Http {
                status: 400,
                message: "scripted refusal".into(),
                retry_after: None,
            }))
            .unwrap();
        let wire = provider.request()["messages"].to_string();
        assert!(!wire.contains("base64,"), "{wire}");
        assert!(
            wire.contains("You have not seen this image") && wire.contains(&image.uri),
            "{wire}"
        );
        assert!(wire.contains(&words), "{wire}");
        provider.answers.send(Ok(chat_text("done"))).unwrap();
        settled(&orch).await;
        assert_eq!(head(&orch, "t.state").await, "complete");
    }
}
