use super::entry::{handle_inline_child_run, handle_run, reply_envelope, InlineChildRun};
use super::host_batch_testing::{call_request, count};
use super::resolve::resolve_run_item;
use super::types::{RunItem, RunSpec};
use cairn_buckets::BucketActor;
use cairn_common::authorization::AuthorityMutation;
use cairn_common::buckets::BucketPath;
use cairn_common::executor_protocol::{CellOutcome, CellRequest};
use cairn_common::executor_protocol::{ExecutorMessage, PeerFeature};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::fleet::{CoreFleetExt as _, CoreFleetExt2 as _, DispatchFleetExt as _};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::inline_child::InlineChild;
use cairn_core::internal::runs::publication::testing::{
    orchestrator, seed_publisher_agent, straddle, Straddle,
};
use cairn_core_base::storage::RowExt as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;

const MACHINE: &str = "bucket-machine";
const PINS: &str = "SELECT COUNT(*) FROM bucket_projection_pins";
const ROWS: &[u8] = b"projected rows";

fn train() -> Value {
    json!([{"uri": "cairn://p/proj/t/devops/buckets/data/train", "as": "inputs"}])
}

fn child(run_id: Option<&str>, payload: Value) -> McpCallbackRequest {
    McpCallbackRequest {
        run_id: run_id.map(str::to_string),
        tool_use_id: None,
        callback_id: Some(cairn_common::protocol::mint_callback_id()),
        ..call_request(payload)
    }
}

fn within(seconds: u64) -> InlineChild {
    InlineChild::new(tokio::time::Instant::now() + Duration::from_secs(seconds))
}

fn carrier(spec: &RunSpec) -> &'static str {
    match spec {
        RunSpec::Shell { .. } | RunSpec::Script { .. } => "tree-bound",
        RunSpec::McpCall(_) => "mcp",
        RunSpec::ResponseCall { .. } => "response",
        RunSpec::ModelDoor { .. } => "model",
        RunSpec::ReplSend { .. } => "repl",
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_projection_is_refused_on_every_carrier_without_a_tree() {
    let orch = cairn_core::internal::runs::batches::testing::env().await;
    std::fs::write(
        orch.config_dir.join("settings.yaml"),
        "mcpServers:\n  demo:\n    command: /usr/local/bin/demo\n",
    )
    .unwrap();
    for (kind, item) in [
        ("mcp", json!({"target": "cairn://mcp/demo/tool"})),
        ("response", json!({"target": "cairn://responses/slow"})),
        ("model", json!({"target": "cairn://models/decide"})),
        (
            "repl",
            json!({"code": "1", "interpreter": "python", "repl": "scratch"}),
        ),
    ] {
        let parsed: RunItem = serde_json::from_value(item.clone()).unwrap();
        let (_, spec) = resolve_run_item(&orch, &child(None, json!({})), None, &parsed).await;
        let spec = spec.unwrap_or_else(|error| panic!("{kind} resolves: {error}"));
        assert_eq!(carrier(&spec), kind);

        let request = child(None, json!({"commands": [item], "buckets": train()}));
        let reply = reply_envelope(handle_run(&orch, &request).await);
        assert!(reply.invalid_input, "{kind}: {}", reply.text);
        assert!(
            reply
                .text
                .contains("Bucket projections require a tree-bound batch of"),
            "{kind}: {}",
            reply.text
        );
    }
    assert_eq!(count(&orch, PINS).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_projected_batch_reports_its_item_resolution_error_before_placement() {
    let orch = cairn_core::internal::runs::batches::testing::env().await;
    let item = json!({"target": "cairn://skills/missing-fixture/scripts/absent"});
    let parsed = serde_json::from_value(item.clone()).unwrap();
    let (_, spec) = resolve_run_item(&orch, &child(None, json!({})), None, &parsed).await;
    let Err(error) = spec else {
        panic!("the missing skill script unexpectedly resolved");
    };
    let request = child(None, json!({"commands": [item], "buckets": train()}));
    let reply = reply_envelope(handle_run(&orch, &request).await);
    assert!(reply.invalid_input, "{}", reply.text);
    assert!(reply.text.contains(&error), "{}", reply.text);
    assert_eq!(count(&orch, PINS).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_or_workflow_never_drops_the_buckets_it_was_sent_with() {
    let orch = cairn_core::internal::runs::batches::testing::env().await;
    for (item, said) in [
        (json!({"waitFor": {"duration": 50}}), "not waitFor"),
        (
            json!({"target": "cairn://workflows/example"}),
            "not a workflow target",
        ),
    ] {
        let payload = json!({"commands": [item], "buckets": train()});
        let reply = reply_envelope(handle_run(&orch, &child(Some("run-1"), payload)).await);
        assert!(reply.invalid_input, "{}", reply.text);
        assert!(reply.text.contains(said), "{}", reply.text);
    }
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);

    let nested = |buckets: Value| {
        child(
            Some("run-1"),
            json!({"commands": [{"waitFor": {"duration": 50}}], "buckets": buckets}),
        )
    };
    let refused = handle_inline_child_run(&orch, &nested(train()), within(5), Vec::new()).await;
    assert!(
        matches!(&refused, InlineChildRun::Refused(text) if text.contains("not waitFor")),
        "{refused:?}"
    );
    let waited = handle_inline_child_run(&orch, &nested(json!([])), within(5), Vec::new()).await;
    assert!(
        matches!(&waited, InlineChildRun::Settled(reply) if reply.text.contains("elapsed")),
        "an empty list asks for no projection: {waited:?}"
    );
}

async fn bucket_owner() -> (Straddle, Orchestrator) {
    let fx = straddle(None, &[("mine.rs", "the batch's work\n")])
        .await
        .expect("the pinned jj resolves");
    let seeded = orchestrator(&fx).await;
    seed_publisher_agent(&seeded).await;
    let store = cairn_buckets::testing::file_store(fx.home().join("bucket-blobs"));
    let orch = Orchestrator::builder(
        seeded.db.clone(),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        fx.home().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(fx.jj_bin())
    .bucket_store(Some(Arc::new(store)))
    .build();
    cairn_core::internal::fleet::initialization::load_authoritative(&orch).unwrap();
    orch.db
        .local
        .execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('thread','project','devops',1,1);
             INSERT INTO jobs(id,execution_id,project_id,thread_id,node_name,status,agent_config_id,created_at,updated_at,uri_segment)
               VALUES('thread-job','exec-1','project','thread','Thread','running','publisher',1,1,'thread');
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode)
               VALUES('thread-run','project','thread-job','live',1,1,'resume');
             INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
               VALUES('data','project','thread','data',1000,'{\"supersededBlobRetentionDays\":1}','internal','{}','{}','request',1);",
        )
        .await
        .unwrap();
    let actor = BucketActor::from_request(&orch, &child(Some("thread-run"), json!({})))
        .await
        .unwrap();
    for (path, bytes) in [
        ("train/rows.jsonl", ROWS),
        ("private/key", b"outside".as_slice()),
    ] {
        orch.buckets()
            .unwrap()
            .put_bytes(
                &actor,
                "data",
                &BucketPath::parse(path).unwrap(),
                AuthorityMutation::Create,
                bytes.to_vec(),
                None,
            )
            .await
            .unwrap();
    }
    (fx, orch)
}

async fn granted(
    orch: &Orchestrator,
    machine: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutorMessage>,
) -> (CellRequest, cairn_common::executor_protocol::ProcessBatch) {
    let generation = orch.fleet.link_generation(MACHINE).unwrap();
    loop {
        match machine.recv().await.expect("the machine stays attached") {
            ExecutorMessage::Offer { entry_id, .. } => {
                orch.fleet.handle_executor_message(
                    MACHINE,
                    generation,
                    ExecutorMessage::Claim { entry_id },
                );
            }
            ExecutorMessage::Granted { request, batch, .. } => {
                return (request, batch.expect("a run grant carries its batch"));
            }
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_nested_run_carries_its_authorized_bucket_files_to_the_machine() {
    let (_fx, orch) = bucket_owner().await;
    let mut machine = orch
        .fleet
        .attach_reported_remote_for_test(MACHINE, "project");
    orch.fleet
        .connections
        .lock()
        .get_mut(MACHINE)
        .unwrap()
        .advertisement
        .make_mut()
        .capabilities
        .isolated_bucket_projections = true;
    let request = child(
        Some("thread-run"),
        json!({
            "commands": [{"command": "cat \"$CAIRN_BUCKETS_DIR/inputs/rows.jsonl\""}],
            "branch": "main",
            "buckets": train(),
        }),
    );
    let mut call = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { handle_inline_child_run(&orch, &request, within(60), Vec::new()).await }
    });
    let (cell, batch) = tokio::select! {
        granted = granted(&orch, &mut machine) => granted,
        answered = &mut call => panic!("answered before its grant: {answered:?}"),
        () = tokio::time::sleep(Duration::from_secs(30)) => panic!("the nested batch was never granted"),
    };
    assert!(cell.fenced_spawn);
    assert_eq!(
        cell.required_peer_features,
        [PeerFeature::BucketProjections]
    );
    let projection = batch.bucket_projection.expect("the grant names its files");
    assert_eq!(projection.aliases, ["inputs"]);
    let [file] = projection.files.as_slice() else {
        panic!("only the requested prefix is projected: {projection:?}");
    };
    assert_eq!(
        (file.alias.as_str(), file.path.as_str()),
        ("inputs", "rows.jsonl")
    );
    assert_eq!(file.sha256, format!("{:x}", Sha256::digest(ROWS)));
    assert_eq!(file.size, ROWS.len() as u64);
    let pinned: (String, String, String) = orch
        .db
        .local
        .query_one(
            "SELECT projection_id, request_id, sha256 FROM bucket_projection_pins",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        pinned,
        (
            projection.token,
            cell.request_id.clone(),
            file.sha256.clone()
        )
    );

    let output = json!([{
        "header": "cat", "body": "projected rows", "succeeded": true, "suspended": false,
        "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
    }]);
    orch.fleet.handle_executor_message(
        MACHINE,
        orch.fleet.link_generation(MACHINE).unwrap(),
        ExecutorMessage::Result {
            request_id: cell.request_id.clone(),
            attempt_id: cell.attempt_id.clone(),
            outcome: CellOutcome::Completed {
                request_id: cell.request_id,
                attempt_id: cell.attempt_id,
                exit_code: Some(0),
                output: output.to_string(),
                timed_out: false,
                metadata: orch.fleet.execution_meta_for_test(),
                mutation_delta: None,
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
        },
    );
    let settled = tokio::time::timeout(Duration::from_secs(20), call)
        .await
        .expect("the nested batch settles")
        .unwrap();
    assert!(
        matches!(&settled, InlineChildRun::Settled(reply) if reply.text.contains("projected rows")),
        "{settled:?}"
    );
    assert_eq!(count(&orch, PINS).await, 0, "settlement releases the pins");
}
