use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::publication::testing::*;
use cairn_core_base::jj::tests::git_stdout;
use cairn_mcp::handlers::run::slot_publication_testing::{
    bind_adoptable_batch, finish_adopted_batch,
};

const SECOND_JOB: &str = "job-second";
const THIRD_JOB: &str = "job-third";

async fn seed_sibling_jobs(orch: &Orchestrator) {
    seed_publisher_agent(orch).await;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status,
                               branch, base_branch, agent_config_id, uri_segment, created_at, updated_at)
               VALUES ('{SECOND_JOB}', 'exec-1', 'node-2', 'issue-1', 'project', 'running',
                       'feature', NULL, 'publisher', 'node-2', 1, 1),
                      ('{THIRD_JOB}', 'exec-1', 'node-3', 'issue-1', 'project', 'running',
                       'feature', NULL, 'publisher', 'node-3', 1, 1);
             INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-second', 'issue-1', 'project', '{SECOND_JOB}', 'live', 1, 1),
                      ('run-third', 'issue-1', 'project', '{THIRD_JOB}', 'live', 1, 1);"
        ))
        .await
        .unwrap();
}

async fn write_lands(orch: &Orchestrator, fx: &Straddle, run: &str, file: &str, content: &str) {
    let report = cairn_mcp::handlers::write::handle_write(
        orch,
        &McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some(run.into()),
            tool: "write".into(),
            tool_use_id: Some(format!("write-{file}")),
            payload: serde_json::json!({
                "commit_msg": format!("write {file}"),
                "changes": [{"target": format!("file:{file}"), "mode": "replace",
                             "payload": {"content": content}}]
            }),
            origin: None,
            callback_id: None,
        },
    )
    .await;
    let parsed: serde_json::Value =
        serde_json::from_str(&report).unwrap_or_else(|_| panic!("a change report: {report}"));
    assert!(
        parsed
            .get("failures")
            .is_none_or(|failures| failures.as_array().is_some_and(Vec::is_empty)),
        "the write beside a running batch is not refused: {report}"
    );
    assert_eq!(fx.blob(&fx.bookmark(), file), content.trim_end());
}

fn delta_on(fx: &Straddle, parent: &str, files: &[(&str, &str)]) -> String {
    let index = tempfile::tempdir().unwrap();
    let index = index.path().join("index");
    let plumb = |args: &[&str], input: &str| -> String {
        use std::io::Write as _;
        let mut child = std::process::Command::new("git")
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .current_dir(&fx.repository)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "git {args:?} failed");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    plumb(&["read-tree", parent], "");
    for (name, content) in files {
        let blob = plumb(&["hash-object", "-w", "--stdin"], content);
        plumb(
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{blob},{name}"),
            ],
            "",
        );
    }
    let tree = plumb(&["write-tree"], "");
    plumb(&["commit-tree", &tree, "-p", parent, "-m", "a batch"], "")
}

fn parent(fx: &Straddle, commit: &str) -> String {
    git_stdout(&fx.repository, &["rev-parse", &format!("{commit}^")])
}

fn changed_paths(fx: &Straddle, from: &str, to: &str) -> Vec<String> {
    git_stdout(&fx.repository, &["diff", "--name-only", from, to])
        .lines()
        .map(str::to_string)
        .collect()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_sibling_write_of_another_file_lands_and_the_batch_publishes_onto_it() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_sibling_write_of_another_file_lands: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    seed_sibling_jobs(&orch).await;
    let bound = bind_adoptable_batch(
        &orch,
        &fx,
        "run-feature",
        FEATURE_JOB,
        "12345678-1234-1234-1234-123456789abc",
    )
    .await;
    assert_eq!(bound.base, fx.base);
    let source = vec![serde_json::from_value(serde_json::json!({
        "id": "batch-call", "runId": "run-feature", "sessionId": null,
        "sequence": 1, "timestamp": 1, "createdAt": 1, "eventType": "assistant",
        "data": serde_json::json!({"toolUses": [{
            "id": format!("call-{}", bound.id), "name": "mcp__cairn__run"
        }]}).to_string()
    }))
    .unwrap()];
    let suffix = ["batch-call".to_string()];
    let continuing = cairn_core::messages::replacement_effects::collect_effects_notice(
        &orch.db.local,
        FEATURE_JOB,
        &source,
        &suffix,
    )
    .await
    .unwrap();
    assert!(!continuing.blocks_admission);
    assert!(continuing.continuing_batch_ids.contains(&bound.id));
    assert!(
        continuing.commit_ids.is_empty(),
        "a started batch is not a commit receipt"
    );

    write_lands(&orch, &fx, "run-second", "g.rs", "the sibling's file\n").await;
    let written = fx.bookmark();
    assert_eq!(
        parent(&fx, &written),
        fx.base,
        "published at once on the head"
    );
    assert_eq!(held_publication_count(&orch, "held").await, 0);

    let (text, verdict) = finish_adopted_batch(&orch, &bound, &fx.delta.delta_commit).await;
    assert_eq!(verdict, "succeeded", "{text}");
    let landed = fx.bookmark();
    assert_eq!(parent(&fx, &landed), written, "{text}");
    assert_eq!(fx.blob(&landed, "mine.rs"), "the batch's work");
    assert_eq!(fx.blob(&landed, "g.rs"), "the sibling's file");
    assert_eq!(changed_paths(&fx, &written, &landed), ["mine.rs"]);
    let effects = cairn_core::messages::replacement_effects::collect_effects_notice(
        &orch.db.local,
        FEATURE_JOB,
        &source,
        &suffix,
    )
    .await
    .unwrap();
    assert!(!effects.blocks_admission);
    assert!(effects.continuing_batch_ids.is_empty());
    assert_eq!(effects.commit_ids.iter().collect::<Vec<_>>(), [&landed]);
    let notice = effects.context().unwrap();
    assert!(notice.contains("Commits: 1 applied."), "{notice}");
    for private in ["mine.rs", "g.rs", "the batch's work", "the sibling's file"] {
        assert!(!notice.contains(private), "{notice}");
    }
    assert!(
        !text.contains("g.rs"),
        "the batch is not credited with the write: {text}"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_sibling_write_of_the_same_lines_lands_and_the_batch_strands_named() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_sibling_write_of_the_same_lines_lands: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    seed_sibling_jobs(&orch).await;
    let bound = bind_adoptable_batch(&orch, &fx, "run-feature", FEATURE_JOB, "batch-a").await;

    write_lands(
        &orch,
        &fx,
        "run-second",
        "mine.rs",
        "the sibling's version\n",
    )
    .await;
    let written = fx.bookmark();
    assert_eq!(held_publication_count(&orch, "held").await, 0);

    let (text, _) = finish_adopted_batch(&orch, &bound, &fx.delta.delta_commit).await;
    assert!(
        text.contains(&format!("The branch moved to {written}")),
        "the conflict names the write's head: {text}"
    );
    assert!(text.contains("mine.rs"), "{text}");
    assert_eq!(
        git_stdout(
            &fx.repository,
            &[
                "rev-parse",
                &format!("refs/cairn/stranded/{}", bound.attempt)
            ]
        ),
        fx.delta.delta_commit,
        "the batch's work is kept under its stranded ref"
    );
    assert_eq!(fx.bookmark(), written, "the write's head stands");
    assert_eq!(fx.blob(&written, "mine.rs"), "the sibling's version");
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn three_jobs_alternating_writes_and_overlapping_batches_lose_nothing() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping three_jobs_alternating_writes: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    seed_sibling_jobs(&orch).await;

    let a = bind_adoptable_batch(&orch, &fx, "run-feature", FEATURE_JOB, "batch-a").await;
    let b = bind_adoptable_batch(&orch, &fx, "run-second", SECOND_JOB, "batch-b").await;
    write_lands(&orch, &fx, "run-third", "three.rs", "third\n").await;

    let (text, _) =
        finish_adopted_batch(&orch, &a, &delta_on(&fx, &a.base, &[("a.rs", "a\n")])).await;
    assert_eq!(held_publication_count(&orch, "held").await, 1, "{text}");

    write_lands(&orch, &fx, "run-feature", "one.rs", "one\n").await;
    assert_eq!(
        held_publication_count(&orch, "held").await,
        0,
        "the write drained A"
    );
    assert_eq!(fx.blob(&fx.bookmark(), "a.rs"), "a");

    let c = bind_adoptable_batch(&orch, &fx, "run-third", THIRD_JOB, "batch-c").await;
    write_lands(&orch, &fx, "run-second", "two.rs", "two\n").await;

    let (text, _) =
        finish_adopted_batch(&orch, &b, &delta_on(&fx, &b.base, &[("b.rs", "b\n")])).await;
    assert_eq!(held_publication_count(&orch, "held").await, 1, "{text}");

    let (text, verdict) =
        finish_adopted_batch(&orch, &c, &delta_on(&fx, &c.base, &[("c.rs", "c\n")])).await;
    assert_eq!(verdict, "succeeded", "{text}");
    assert_eq!(held_publication_count(&orch, "held").await, 0, "{text}");
    let head = fx.bookmark();
    for (file, content) in [
        ("three.rs", "third"),
        ("a.rs", "a"),
        ("one.rs", "one"),
        ("two.rs", "two"),
        ("b.rs", "b"),
        ("c.rs", "c"),
    ] {
        assert_eq!(fx.blob(&head, file), content, "{file} reached the branch");
    }
}
