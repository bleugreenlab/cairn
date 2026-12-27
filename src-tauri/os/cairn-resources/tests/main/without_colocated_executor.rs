use crate::common;
use crate::node_scratch_acceptance_fixtures::*;

use serde_json::json;

#[tokio::test(flavor = "multi_thread")]
async fn enrolled_machines_run_plain_and_committing_batches_without_a_colocated_executor() {
    if common::skip_if_fenced(
        "enrolled_machines_run_plain_and_committing_batches_without_a_colocated_executor",
    ) || cairn_sandbox::skip_without_nested_sandbox(
        "enrolled_machines_run_plain_and_committing_batches_without_a_colocated_executor",
    ) {
        return;
    }
    let node = node().await;
    node.orch().fleet.run_without_colocated_executor();

    let plain = node.shell(OWNER_RUN, None, "echo ran-on-enrolled").await;
    assert!(plain.contains("ran-on-enrolled"), "{plain}");

    let committed = node
        .run(
            OWNER_RUN,
            json!({
                "commands": [{ "command": "echo enrolled > made-remotely.txt" }],
                "commit_msg": "commit from an enrolled machine",
            }),
        )
        .await;
    let seen = node
        .shell(OWNER_RUN, None, "echo \"kept=$(cat made-remotely.txt)\"")
        .await;
    assert!(seen.contains("kept=enrolled"), "{committed}\n\n{seen}");

    let refused = node.shell(OWNER_RUN, Some("local"), "echo never").await;
    assert!(
        refused.contains("configured to run without a colocated executor"),
        "{refused}"
    );
}
