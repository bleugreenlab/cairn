use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_core::credentials::{CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth};
use cairn_core::execution::jobs::lifecycle::continue_job_impl;
use cairn_core::execution::jobs::{
    mark_job_start_failed, prepare_job, start_prepared_job_session, JobPreparation, ResumeMessage,
    WakeCause,
};
use cairn_core::execution::primer::{
    check_primer_for_launch, create_jobs_for_execution_primed, PrimerInput,
};
use cairn_core::execution::recipe::{
    create_jobs_for_execution, start_issue_execution, LaunchIntent,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ExecutionRequest, ExecutionSettings, TriggerType, TurnStartReason};
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{init_project, jj_bin};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, RowExt, SearchIndex};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn event(event_type: &str, fields: Value) -> Value {
    let mut event = json!({"eventType": event_type, "isError": false});
    event
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    event
}

fn conversation() -> Vec<Value> {
    let document: Value = serde_json::from_str(include_str!("primer.json")).unwrap();
    document["events"].as_array().unwrap().clone()
}

fn input(document: Value) -> PrimerInput {
    let content = document.to_string();
    let sha256 = Sha256::digest(content.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    PrimerInput { sha256, content }
}

fn primer(events: Vec<Value>) -> PrimerInput {
    input(json!({"schemaVersion": 1, "events": events}))
}

#[test]
fn a_malformed_primer_is_refused_with_its_reason() {
    primer(conversation()).check().unwrap();

    let without = |index: usize| {
        let mut events = conversation();
        events.remove(index);
        events
    };
    let with = |index: usize, event: Value| {
        let mut events = conversation();
        events.insert(index, event);
        events
    };
    let answer = || event("assistant", json!({"content": "x"}));
    for (input, reason) in [
        (
            PrimerInput {
                sha256: "0".repeat(64),
                ..primer(conversation())
            },
            "not the declared",
        ),
        (
            PrimerInput {
                sha256: primer(conversation()).sha256.to_uppercase(),
                ..primer(conversation())
            },
            "not the declared",
        ),
        (
            input(json!({"schemaVersion": 2, "events": conversation()})),
            "schemaVersion 2 is not supported",
        ),
        (
            input(json!({"schemaVersion": 1, "events": conversation(), "model": "m"})),
            "unknown field `model`",
        ),
        (primer(vec![]), "`events` is empty"),
        (
            primer(without(0)),
            "first event must be user input, not `assistant`",
        ),
        (
            primer(without(4)),
            "last event must be an assistant message, not `tool_result`",
        ),
        (
            primer(without(3)),
            "tool use `call_a` has no result before this `assistant` event",
        ),
        (
            primer(conversation()[..2].to_vec()),
            "tool use `call_a` has no result",
        ),
        (
            primer(without(1)),
            "the result for `call_b` matches no unanswered tool use",
        ),
        (
            primer(with(4, conversation()[2].clone())),
            "the result for `call_b` matches no unanswered tool use",
        ),
        (
            primer([conversation(), conversation()].concat()),
            "tool use id `call_a` is used twice",
        ),
        (
            primer(with(1, event("system:prompt", json!({"content": "x"})))),
            "`system:prompt` is not an allowed eventType",
        ),
        (
            primer(with(1, event("user", json!({"content": " "})))),
            "user input has no `content`",
        ),
        (
            primer(with(5, event("assistant", json!({})))),
            "needs `content` or `toolUses`",
        ),
        (
            primer(with(
                1,
                event(
                    "user",
                    json!({"content": "x", "toolUses": conversation()[1]["toolUses"]}),
                ),
            )),
            "only an assistant event carries `toolUses`",
        ),
        (
            primer(with(
                5,
                event(
                    "assistant",
                    json!({"content": "x", "parentToolUseId": "call_a"}),
                ),
            )),
            "sub-agent",
        ),
        (
            primer(with(
                5,
                event("assistant", json!({"content": "x", "tooluses": []})),
            )),
            "`tooluses` is not a transcript event field",
        ),
        (
            primer(with(5, json!({"eventType": "assistant", "content": "x"}))),
            "missing field `isError`",
        ),
    ] {
        let refusal = input.check().expect_err(reason);
        assert!(refusal.contains(reason), "expected {reason}: {refusal}");
    }
    primer(vec![
        event("user:launch", json!({"content": "x"})),
        answer(),
    ])
    .check()
    .unwrap();
}

struct Endpoint {
    base_url: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl Endpoint {
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                Self::answer(stream.unwrap(), &seen);
            }
        });
        Self { base_url, requests }
    }

    fn answer(mut stream: std::net::TcpStream, seen: &Mutex<Vec<Value>>) {
        let mut raw = Vec::new();
        let mut chunk = [0u8; 65536];
        let (head, body) = loop {
            let read = stream.read(&mut chunk).unwrap_or(0);
            raw.extend_from_slice(&chunk[..read]);
            if let Some(end) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&raw[..end]).to_ascii_lowercase();
                let length = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .map_or(0, |length| length.trim().parse::<usize>().unwrap());
                if raw.len() >= end + 4 + length {
                    break (head, raw[end + 4..end + 4 + length].to_vec());
                }
            }
            if read == 0 {
                return;
            }
        };
        let (kind, reply) = if head.starts_with("post /v1/chat/completions") {
            let mut seen = seen.lock().unwrap();
            seen.push(serde_json::from_slice(&body).unwrap());
            let text = format!("REPLY-{}", seen.len());
            let delta = json!({"id": "c", "model": "frozen", "choices": [
                {"index": 0, "delta": {"role": "assistant", "content": text}, "finish_reason": "stop"}
            ]});
            (
                "text/event-stream",
                format!("data: {delta}\n\ndata: [DONE]\n\n"),
            )
        } else {
            (
                "application/json",
                json!({"object": "list", "data": [{"id": "frozen", "object": "model"}]})
                    .to_string(),
            )
        };
        let _ = write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        );
    }

    async fn messages(&self, request: usize) -> Vec<Value> {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(body) = self.requests.lock().unwrap().get(request) {
                return body["messages"].as_array().unwrap().clone();
            }
            assert!(Instant::now() < deadline, "request {request} never arrived");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

struct Home {
    _project: TempDir,
    orch: Orchestrator,
    db: Arc<LocalDb>,
    model: String,
}

fn request(settings: Value) -> ExecutionRequest {
    serde_json::from_value::<ExecutionSettings>(settings)
        .unwrap()
        .into()
}

impl Home {
    async fn new(name: &str, base_url: &str) -> Self {
        assert!(jj_bin().is_some(), "job preparation requires jj");
        let project = TempDir::new().unwrap();
        init_project(project.path());
        let repo = project.path().to_string_lossy().replace('\'', "''");
        let db = migrated_test_db(name).await;
        db.execute_script(format!(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','default','P','p','{repo}',1,1);
             INSERT INTO issues(id,project_id,number,title,description,status,created_at,updated_at) VALUES('i','p',1,'Repair the footer','ASSIGNED-ISSUE-BODY','active',1,1);"
        ))
        .await
        .unwrap();
        let config_dir = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(config_dir.join("search.db")).unwrap()),
        ));
        let mut services = TestServicesBuilder::new().build();
        services.git = Arc::new(cairn_core_base::services::RealGitClient);
        let orch = crate::execution::armed(
            Orchestrator::builder(
                state,
                Arc::new(services),
                config_dir.clone(),
                cairn_core::surface_testing::surface_ports(),
            )
            .build(),
        );
        let account = orch
            .add_custom_provider(
                "Frozen".into(),
                ProviderAuth::custom_endpoint(
                    base_url,
                    CustomProtocol::OpenAiChatCompletions,
                    None,
                    &[],
                    CustomModelPolicy::Explicit {
                        ids: vec!["frozen".into()],
                    },
                    CustomSampling::default(),
                    4_096,
                )
                .unwrap(),
                None,
            )
            .unwrap();
        let key = cairn_models::types::catalog::custom_key(&account.id);
        orch.refresh_provider_model_catalog_blocking(&key);
        let model = format!("{key}/frozen");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        for (file, body, models) in [
            (
                "agent.md",
                include_str!("../../../../../packs/core/agents/agent.md"),
                "models: [sm, md, lg]",
            ),
            (
                "review.md",
                include_str!("../../../../../packs/core/agents/review.md"),
                "models: [lg]",
            ),
        ] {
            assert!(body.contains(models), "{file} names its models");
            std::fs::write(
                config_dir.join("agents").join(file),
                body.replace(models, &format!("models: [\"{model}\"]")),
            )
            .unwrap();
        }
        let db = orch.db.local.clone();
        Self {
            _project: project,
            orch,
            db,
            model,
        }
    }

    async fn file(&self, primer: Option<&PrimerInput>) -> (String, String) {
        let request = || {
            request(json!({"addons": [], "review": true, "deliver": "pr", "models": [self.model]}))
        };
        if primer.is_some() {
            check_primer_for_launch(&self.orch, "p", &request(), None)
                .await
                .unwrap();
        }
        let execution = start_issue_execution(
            &self.orch,
            "i",
            "p",
            request(),
            None,
            None,
            None,
            None,
            None,
            TriggerType::Manual,
            LaunchIntent::NewAttempt,
            false,
        )
        .await
        .unwrap()
        .execution;
        let jobs = match primer {
            Some(primer) => {
                create_jobs_for_execution_primed(
                    &self.orch,
                    &execution.id,
                    &primer.check().unwrap(),
                )
                .await
            }
            None => create_jobs_for_execution(&self.orch, &execution.id).await,
        }
        .unwrap();
        assert_eq!(jobs.len(), 2, "an owner and its reviewer");

        assert_eq!(jobs[0].status, cairn_core::models::JobStatus::Pending);

        let ready = cairn_core::execution::advancement::advance_execution_with_actions(
            &self.orch,
            &execution.id,
        )
        .await
        .unwrap();
        let [builder] = ready.as_slice() else {
            panic!(
                "only the unstarted owner is ready: {:?}",
                ready.iter().map(|job| &job.node_name).collect::<Vec<_>>()
            );
        };
        let reviewer = jobs.iter().find(|job| job.id != builder.id).unwrap();
        (builder.id.clone(), reviewer.id.clone())
    }

    async fn claim(&self, job: &str, at: i64) {
        self.db
            .execute(
                "UPDATE jobs SET status='running', started_at=?2 WHERE id=?1",
                (job.to_string(), at),
            )
            .await
            .unwrap();
    }

    async fn launch(&self, job: &str) -> String {
        self.claim(job, chrono::Utc::now().timestamp()).await;
        let (orch, job) = (self.orch.clone(), job.to_string());
        tokio::task::spawn_blocking(move || {
            let JobPreparation::Prepared(prepared) =
                prepare_job(&orch, &job, &Default::default()).unwrap()
            else {
                panic!("the launch was not prepared");
            };
            assert_eq!(prepared.start_reason, TurnStartReason::Initial);
            let run = prepared.run_id.clone();
            start_prepared_job_session(&orch, *prepared, None).unwrap();
            run
        })
        .await
        .unwrap()
    }

    async fn texts(&self, sql: &str, param: &str) -> Vec<String> {
        self.db
            .query_all(sql.to_string(), (param.to_string(),), |row| row.text(0))
            .await
            .unwrap()
    }

    async fn turns(&self, job: &str) -> Vec<String> {
        self.texts(
            "SELECT start_reason || ':' || state FROM turns WHERE job_id = ?1 ORDER BY sequence",
            job,
        )
        .await
    }

    async fn runs(&self, job: &str) -> Vec<String> {
        self.texts(
            "SELECT start_mode || ':' || status FROM runs WHERE job_id = ?1 ORDER BY rowid",
            job,
        )
        .await
    }

    async fn status(&self, job: &str) -> String {
        self.texts("SELECT status FROM jobs WHERE id = ?1", job)
            .await
            .remove(0)
    }

    async fn until_turn_ends(&self, run: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while self
            .texts("SELECT state FROM turns WHERE run_id = ?1", run)
            .await
            != ["complete"]
            || self
                .texts("SELECT status FROM runs WHERE id = ?1", run)
                .await
                != ["exited"]
        {
            assert!(Instant::now() < deadline, "run {run} did not finish");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

// WHY: a live message carries the time it was sent, which its stored row, and so every replay, omits.
fn undated(message: &Value) -> String {
    let is_clock = |word: &str| word.len() == 5 && word.as_bytes()[2] == b':';
    let text = message["content"].as_str().unwrap();
    text.split("\n\n")
        .filter(|part| !(part.starts_with('[') && part.split(' ').any(is_clock)))
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn assert_primer(messages: &[Value]) {
    assert_eq!(
        messages[0],
        json!({"role": "user", "content": "PRIMER-QUESTION"})
    );
    assert_eq!(messages[1]["role"], "assistant");
    assert_eq!(messages[1]["content"], "PRIMER-LOOKING");
    let calls: Vec<_> = messages[1]["tool_calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|call| {
            (
                call["id"].as_str().unwrap(),
                call["function"]["name"].as_str().unwrap(),
                call["function"]["arguments"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        calls,
        [
            ("call_a", "read", r#"{"paths":["file:a.rs"]}"#),
            ("call_b", "read", r#"{"paths":["file:b.rs"]}"#),
        ]
    );
    for (message, id, result) in [
        (&messages[2], "call_a", "PRIMER-RESULT-A"),
        (&messages[3], "call_b", "PRIMER-RESULT-B"),
    ] {
        assert_eq!(message["role"], "tool");
        assert_eq!(message["tool_call_id"], id);
        assert_eq!(message["content"], result);
    }
    assert_eq!(messages[4]["role"], "assistant");
    assert_eq!(messages[4]["content"], "PRIMER-ANSWER");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn the_owner_reads_the_primer_as_its_own_turns_and_the_reviewer_never_sees_it() {
    let endpoint = Endpoint::start();
    let home = Home::new("primer-wire", &endpoint.base_url).await;
    let (builder, reviewer) = home.file(Some(&primer(conversation()))).await;
    assert_eq!(home.turns(&builder).await, ["seeded:complete"]);
    assert_eq!(home.runs(&builder).await, ["seeded:exited"]);
    assert_eq!(home.turns(&reviewer).await, Vec::<String>::new());
    assert_eq!(
        home.texts(
            "SELECT CAST(COUNT(*) AS TEXT) FROM events e JOIN runs r ON r.id = e.run_id
              WHERE r.job_id = ?1 AND (e.input_tokens IS NOT NULL OR e.output_tokens IS NOT NULL
                OR e.cache_read_tokens IS NOT NULL OR e.cache_create_tokens IS NOT NULL
                OR e.cost_usd IS NOT NULL OR e.reported_model IS NOT NULL
                OR e.account_id IS NOT NULL OR e.selected_model IS NOT NULL
                OR e.data LIKE '%PRIMER-MODEL%' OR e.data LIKE '%9000%')",
            &builder,
        )
        .await,
        ["0"],
        "the primer carries no model, usage or cost into the run"
    );

    let first_run = home.launch(&builder).await;
    let first = endpoint.messages(0).await;
    assert_eq!(first.len(), 7, "{first:#?}");
    assert_eq!(first[0]["role"], "system");
    assert_primer(&first[1..6]);
    assert_eq!(first[6]["role"], "user");
    assert!(
        first[6]["content"]
            .as_str()
            .unwrap()
            .contains("ASSIGNED-ISSUE-BODY"),
        "{}",
        first[6]
    );
    home.until_turn_ends(&first_run).await;
    assert_eq!(
        home.turns(&builder).await,
        ["seeded:complete", "initial:complete"]
    );
    assert_eq!(
        home.texts(
            "SELECT e.run_id FROM events e JOIN runs r ON r.id = e.run_id
              WHERE r.job_id = ?1 AND e.event_type = 'system:prompt'",
            &builder,
        )
        .await,
        std::slice::from_ref(&first_run)
    );
    assert_eq!(
        home.texts(
            "SELECT 'minted' FROM jobs WHERE id = ?1 AND branch IS NOT NULL AND base_commit IS NOT NULL",
            &builder
        )
        .await,
        ["minted"]
    );

    let (orch, job) = (home.orch.clone(), builder.clone());
    let second_run = tokio::task::spawn_blocking(move || {
        continue_job_impl(
            WakeCause::Operator,
            &orch,
            &job,
            Some(ResumeMessage::operator("FOLLOW-UP")),
            None,
            None,
        )
        .unwrap()
        .id
    })
    .await
    .unwrap();
    let second = endpoint.messages(1).await;
    assert_eq!(second.len(), 9, "{second:#?}");
    assert_eq!(second[0]["role"], "system");
    assert_eq!(second[1..6], first[1..6]);
    assert_eq!(second[6]["role"], "user");
    assert_eq!(undated(&second[6]), undated(&first[6]));
    assert_eq!(second[7]["role"], "assistant");
    assert_eq!(second[7]["content"], "REPLY-1");
    assert_eq!(second[8]["role"], "user");
    assert_eq!(undated(&second[8]), "FOLLOW-UP");
    home.until_turn_ends(&second_run).await;
    assert_eq!(
        home.texts(
            "SELECT e.run_id FROM events e JOIN runs r ON r.id = e.run_id
              WHERE r.job_id = ?1 AND e.event_type = 'system:prompt'",
            &builder,
        )
        .await,
        [first_run],
        "a later turn records no second system prompt"
    );

    let review_run = home.launch(&reviewer).await;
    let review = endpoint.messages(2).await;
    assert_eq!(review.len(), 2, "{review:#?}");
    assert!(!Value::from(review).to_string().contains("PRIMER-"));
    home.until_turn_ends(&review_run).await;
    assert_eq!(home.turns(&reviewer).await, ["initial:complete"]);

    let plain_endpoint = Endpoint::start();
    let plain = Home::new("primer-absent", &plain_endpoint.base_url).await;
    let (builder, _) = plain.file(None).await;
    let run = plain.launch(&builder).await;
    let messages = plain_endpoint.messages(0).await;
    assert_eq!(messages.len(), 2, "{messages:#?}");
    assert_eq!(
        undated(&messages[1]),
        undated(&first[6]),
        "both read the same assigned issue"
    );
    plain.until_turn_ends(&run).await;
    assert_eq!(plain.turns(&builder).await, ["initial:complete"]);
    assert_eq!(plain.runs(&builder).await, ["fresh:exited"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_provider_that_keeps_its_own_session_is_refused_before_filing_and_at_launch() {
    let home = Home::new("primer-provider", "http://127.0.0.1:1/v1").await;
    for model in ["claude/opus", "codex/gpt-5.6-sol", "agy/gemini-3-pro"] {
        let named = request(json!({"addons": [], "models": [home.model, model]}));
        let refusal = check_primer_for_launch(&home.orch, "p", &named, None)
            .await
            .expect_err(model);
        let backend = model.split_once('/').unwrap().0;
        assert!(
            refusal.contains(&format!("`{backend}` does not rebuild its conversation")),
            "{refusal}"
        );
    }

    let (builder, _) = home.file(Some(&primer(conversation()))).await;
    home.claim(&builder, chrono::Utc::now().timestamp()).await;
    let error = cairn_core::execution::jobs::persistence::prepare_session_for_test(
        home.db.clone(),
        &builder,
        2,
    )
    .await
    .expect_err("a Claude launch cannot read the primer");
    assert!(
        error.contains("`claude` does not rebuild its conversation"),
        "{error}"
    );
    mark_job_start_failed(&home.orch, &home.db, &builder, &error, true).await;
    assert_eq!(
        home.runs(&builder).await,
        ["seeded:exited", "fresh:crashed"],
        "the refusal lands on its own run, not on the primer's"
    );
    assert_eq!(home.status(&builder).await, "failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_restart_returns_a_primed_owner_that_never_launched_to_pending() {
    let home = Home::new("primer-restart", "http://127.0.0.1:1/v1").await;
    let (builder, _) = home.file(Some(&primer(conversation()))).await;
    let now = chrono::Utc::now().timestamp();
    home.claim(&builder, now).await;
    let orch = home.orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::runs::queries::reconcile_stale_runs(
            &orch,
            orch.services.emitter.as_ref(),
            now + 10,
            &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
        )
    })
    .await
    .unwrap();
    assert_eq!(home.status(&builder).await, "pending");
    assert_eq!(home.turns(&builder).await, ["seeded:complete"]);
    assert_eq!(
        home.texts(
            "SELECT kind FROM effect_outbox WHERE dedupe_key = (SELECT execution_id FROM jobs WHERE id = ?1)",
            &builder
        )
        .await,
        ["advance_dag"]
    );
}
