use super::entry::handle_run;
use super::host_batch_testing::call_request;
use cairn_common::executor_protocol::CellOutcome;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::fleet::{CoreFleetExt as _, DispatchFleetExt as _};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::cancel;
use cairn_core::internal::runs::publication::testing::{
    orchestrator, seed_publisher_agent, straddle,
};
use cairn_core_base::storage::RowExt as _;
use serde_json::json;
use std::time::Duration;

const MACHINE: &str = "cancel-machine";
const WAIT: Duration = Duration::from_secs(30);

type Ended = (Option<String>, Option<String>, Option<i64>);

async fn ended(orch: &Orchestrator, request_id: &str) -> Ended {
    orch.db
        .local
        .query_one(
            "SELECT \"end\", end_detail, ended_ms FROM run_batch_requests WHERE request_id=?1",
            (request_id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_batch_cancelled_while_it_runs_ends_its_request_when_its_machine_confirms() {
    let fx = straddle(None, &[("mine.rs", "the batch's work\n")])
        .await
        .expect("the pinned jj resolves");
    let orch = orchestrator(&fx).await;
    seed_publisher_agent(&orch).await;
    let mut machine = orch
        .fleet
        .attach_reported_remote_for_test(MACHINE, "project");
    let generation = orch.fleet.link_generation(MACHINE).unwrap();
    let request = McpCallbackRequest {
        run_id: Some("run-feature".into()),
        tool_use_id: Some("cancel-call".into()),
        ..call_request(json!({
            "commands": [{"command": "sleep 600", "timeout": 900_000}],
            "branch": "main",
        }))
    };
    let mut call = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { handle_run(&orch, &request).await }
    });
    let running = tokio::time::timeout(WAIT, async {
        loop {
            tokio::select! {
                answered = &mut call => panic!("answered before its grant: {answered:?}"),
                frame = machine.recv() => match frame.expect("the machine stays attached") {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        orch.fleet.handle_executor_message(
                            MACHINE,
                            generation,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::Granted { request, .. } => break request,
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("the batch is granted");
    assert_eq!(ended(&orch, &running.request_id).await, (None, None, None));

    let confirm = async {
        loop {
            if let ExecutorMessage::Cancel { request_id, .. } =
                machine.recv().await.expect("the machine stays attached")
            {
                assert_eq!(request_id, running.request_id);
                break;
            }
        }
        orch.fleet.handle_executor_message(
            MACHINE,
            generation,
            ExecutorMessage::Result {
                request_id: running.request_id.clone(),
                attempt_id: running.attempt_id.clone(),
                outcome: CellOutcome::Cancelled {
                    request_id: running.request_id.clone(),
                    attempt_id: running.attempt_id.clone(),
                },
            },
        );
    };
    let (report, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(
            cancel::cancel_batch(
                &orch,
                &orch.db.local,
                &running.request_id,
                "operator",
                Duration::from_secs(10),
            ),
            confirm,
        )
    })
    .await
    .expect("the machine hears the cancel and the batch settles");
    assert_eq!(report, cancel::CancelReport::Stopped { settled: true });
    tokio::time::timeout(WAIT, call)
        .await
        .expect("the call answers")
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let (end, detail, ended_ms) = loop {
        let row = ended(&orch, &running.request_id).await;
        if row.0.is_some() || tokio::time::Instant::now() >= deadline {
            break row;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(
        (end.as_deref(), detail.as_deref()),
        (Some("cancelled"), Some("by operator"))
    );
    assert!(ended_ms.is_some());
}
