use crate::common;
use crate::node_scratch_acceptance_fixtures::{node, MACHINE_A};

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;

fn reading_batch(dir: &Path, reads: usize) -> String {
    let dir = dir.display();
    format!(
        r#"for i in $(seq 1 {reads}); do
  while [ ! -f "{dir}/go-$i" ]; do sleep 0.05; done
  curl -sS -o "{dir}/body-$i" -w '%{{http_code}}' --unix-socket "$CAIRN_CALLBACK_SOCKET" \
    -H 'content-type: application/json' \
    --data '{{"cwd":"/tmp","run_id":"r-1","tool":"read","payload":{{"paths":["cairn:~"]}}}}' \
    http://cairn/api/mcp > "{dir}/status-$i.part"
  mv "{dir}/status-$i.part" "{dir}/status-$i"
done"#
    )
}

fn handshake_dir(node: &crate::node_scratch_acceptance_fixtures::Node) -> PathBuf {
    let dir = node.machines.temp.path().join("handshake");
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn go(dir: &Path, read: usize) {
    std::fs::write(dir.join(format!("go-{read}")), "").unwrap();
}

async fn answered(dir: &Path, read: usize, batch: &mut JoinHandle<String>) -> (String, String) {
    let status = dir.join(format!("status-{read}"));
    let settled = || {
        std::fs::read_to_string(&status).ok().map(|code| {
            let body =
                std::fs::read_to_string(dir.join(format!("body-{read}"))).unwrap_or_default();
            (code.trim().to_owned(), body)
        })
    };
    for _ in 0..1_200 {
        if let Some(answer) = settled() {
            return answer;
        }
        if batch.is_finished() {
            // WHY: the batch may have written this status just before it ended.
            if let Some(answer) = settled() {
                return answer;
            }
            panic!(
                "read {read} never ran: the batch ended first: {:?}",
                batch.await
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("read {read} never answered");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_batch_keeps_its_relay_across_link_bounces() {
    if common::skip_if_fenced("a_running_batch_keeps_its_relay_across_link_bounces")
        || cairn_sandbox::skip_without_nested_sandbox(
            "a_running_batch_keeps_its_relay_across_link_bounces",
        )
    {
        return;
    }
    let node = Arc::new(node().await);
    let dir = handshake_dir(&node);
    let mut batch = cairn_common::task::spawn({
        let node = node.clone();
        let command = reading_batch(&dir, 3);
        async move { node.shell("r-1", Some(MACHINE_A), &command).await }
    });

    go(&dir, 1);
    let (status, body) = answered(&dir, 1, &mut batch).await;
    assert_eq!(status, "200", "before any bounce: {body}");

    for read in 2..=3 {
        let generation = common::drop_link(node.orch(), MACHINE_A);
        go(&dir, read);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !dir.join(format!("status-{read}")).exists(),
            "a call in the gap waits for the reattach"
        );
        common::reannounce_link(node.orch(), MACHINE_A);
        let (status, body) = answered(&dir, read, &mut batch).await;
        assert_eq!(status, "200", "read {read}, on link {generation}: {body}");
    }

    let reply = tokio::time::timeout(Duration::from_secs(120), batch)
        .await
        .expect("the batch finished")
        .unwrap();
    assert!(
        reply.starts_with(&format!("Ran on **{MACHINE_A}**")),
        "the batch's result was accepted: {reply}"
    );
}
