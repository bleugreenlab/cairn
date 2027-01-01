use cairn_common::executor_protocol::ScratchWriteBackOutcome;
use cairn_core::internal as engine;
use cairn_core::surface_testing::surface_ports as resource_port;

#[path = "../../../cairn-core/tests/domains/node_scratch/test_sync_fixture.rs"]
mod sync_fixture;
use sync_fixture::{applied, read, world, World};

use cairn_core_base::attachments::{
    store_attachment_bytes, AttachmentAnchor, AttachmentProvenance, AttachmentScope,
};

async fn seeded_world(config: Option<&str>) -> World {
    let world = world(config).await;
    world.orch.db.local.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
           VALUES ('issue', 'p', 1, 'Issue', 'active', 'none', 1, 1);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
           VALUES ('e', 'r', 'issue', 'p', 'running', 1, 1, '{}', 'manual');
         INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
           VALUES ('job', 'e', 'issue', 'p', 'builder', 'running', 'builder', 1, 1);
         INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at, run_seq)
           VALUES ('node-run', 'p', 'issue', 'job', 'live', 1, 1, 1);",
    ).await.unwrap();
    world
}

async fn attach(world: &World, bytes: Vec<u8>, file_name: &str) -> String {
    let scope = AttachmentScope {
        project_id: "p".into(),
        project_key: "nsc".into(),
        anchor: AttachmentAnchor::Issue(1),
    };
    store_attachment_bytes(
        &world.orch.db.local,
        &scope,
        bytes,
        file_name,
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap()
    .uri
}

async fn materialize(world: &World, uri: &str) -> String {
    crate::callback_fixtures::change_resource_as_run(
        &world.orch,
        serde_json::json!([{"target": uri, "mode": "patch", "payload": {"action": "materialize"}}]),
        Some("node-run"),
    )
    .await
}

async fn scratch_files(world: &World) -> Vec<(String, Vec<u8>)> {
    use engine::node_scratch::{
        owner,
        snapshot::{read, SnapshotBody},
    };
    let db = &world.orch.db.local;
    let owner = owner::owner_for_job(db, "job").await.unwrap().unwrap();
    let root = read(&world.orch, db, &owner, &[], true).await.unwrap();
    let SnapshotBody::Listing(entries) = root.body else {
        return Vec::new();
    };
    let mut result = Vec::new();
    for entry in entries {
        let name = String::from_utf8(entry.path).unwrap();
        let path = name.split('/').map(str::to_owned).collect::<Vec<_>>();
        let entry = read(&world.orch, db, &owner, &path, true).await.unwrap();
        let SnapshotBody::File(_, Some(bytes)) = entry.body else {
            panic!("expected inline scratch file: {name}");
        };
        result.push((name, bytes));
    }
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn materialize_preview_does_not_open_scratch() {
    use cairn_mcp::handlers::write::handle_write;
    use engine::callback::types::McpCallbackRequest;
    let world = seeded_world(None).await;
    let uri = attach(&world, b"hello".to_vec(), "parts.csv").await;
    let before_count = world
        .orch
        .db
        .local
        .query_opt_i64("SELECT COUNT(*) FROM node_scratches", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before_count, 1);
    let before = world.scratch().await;
    let request = McpCallbackRequest {
        run_id: Some("node-run".into()),
        tool: "write".into(),
        cwd: world._temp.path().display().to_string(),
        payload: serde_json::json!({"preview":true,"changes":[{"target":uri,"mode":"patch","payload":{"action":"materialize"}}]}),
        ..Default::default()
    };
    let reply = handle_write(&world.orch, &request).await;
    assert!(reply.contains("Would materialize"), "{reply}");
    assert!(reply.contains("$TMPDIR/attachments/1-parts.csv"), "{reply}");
    let count = world
        .orch
        .db
        .local
        .query_opt_i64("SELECT COUNT(*) FROM node_scratches", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, before_count);
    let after = world.scratch().await;
    assert_eq!(after.head_identity(), before.head_identity());
    assert_eq!(after.head_seq, before.head_seq);
    assert_eq!(after.id, before.id);
    assert_eq!(after.closed_at, before.closed_at);
}

#[tokio::test(flavor = "multi_thread")]
async fn materialize_places_the_file_in_node_scratch_and_repeats_in_place() {
    let world = seeded_world(None).await;
    let bytes = b"name,qty\nbolt,3\n".to_vec();
    let uri = attach(&world, bytes.clone(), "parts list.csv").await;

    let reply = materialize(&world, &uri).await;
    assert!(
        reply.contains("$TMPDIR/attachments/1-parts_list.csv"),
        "{reply}"
    );
    assert_eq!(
        scratch_files(&world).await,
        vec![("attachments/1-parts_list.csv".to_string(), bytes.clone())]
    );

    let head = world.scratch().await.head_seq;
    let again = materialize(&world, &uri).await;
    assert!(
        again.contains("$TMPDIR/attachments/1-parts_list.csv"),
        "{again}"
    );
    assert_eq!(world.scratch().await.head_seq, head);
    assert_eq!(scratch_files(&world).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attachment_past_the_scratch_ceiling_is_refused_and_writes_nothing() {
    let world = seeded_world(Some("scratch:\n  ceilingMiB: 1\n")).await;
    let uri = attach(&world, vec![0xAB; 2 * 1024 * 1024], "big.bin").await;
    let before = world.scratch().await.head_seq;

    let reply = materialize(&world, &uri).await;
    assert!(reply.contains("ceiling"), "{reply}");
    assert!(reply.contains("nothing was written"), "{reply}");
    assert!(reply.contains("scratch.ceilingMiB"), "{reply}");
    assert_eq!(world.scratch().await.head_seq, before);
    assert!(scratch_files(&world).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_absolute_write_callback_publishes_owned_scratch_without_a_checkout() {
    use cairn_mcp::handlers::write::handle_write;
    use engine::callback::types::McpCallbackRequest;
    use serde_json::{json, Value};

    let world = world(None).await;
    world.orch.db.local.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
           VALUES ('issue', 'p', 1, 'Issue', 'active', 'none', 1, 1);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
           VALUES ('e', 'r', 'issue', 'p', 'running', 1, 1, '{}', 'manual');
         INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
           VALUES ('job', 'e', 'issue', 'p', 'builder', 'running', 'builder', 1, 1);
         INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, uri_segment, created_at, updated_at)
           VALUES ('task', 'e', 'issue', 'p', 'job', 'task', 'running', 'task', 1, 1),
                  ('nested', 'e', 'issue', 'p', 'task', 'nested', 'running', 'nested', 1, 1);
         INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at, run_seq)
           VALUES ('node-run', 'p', 'issue', 'job', 'live', 1, 1, 1),
                  ('task-run', 'p', 'issue', 'nested', 'live', 1, 1, 1);
         INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
           VALUES ('s','job','claude','open',1,1,1);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES ('turn','s','node-run','job',1,'running','initial',1,1);",
    ).await.unwrap();

    let submit = |run: &str, id: &str, changes: Value, atomic: bool| McpCallbackRequest {
        run_id: Some(run.into()),
        tool_use_id: Some(id.into()),
        tool: "write".into(),
        cwd: world._temp.path().join("no-checkout").display().to_string(),
        payload: json!({"atomic": atomic, "changes": changes}),
        ..Default::default()
    };
    let send = |request: McpCallbackRequest| {
        let orch = &world.orch;
        async move {
            let report = handle_write(orch, &request).await;
            serde_json::from_str::<Value>(&report).unwrap_or_else(|_| panic!("{report}"))
        }
    };
    let change = |target: &str, mode: &str, content: &str| json!({"target": target, "mode": mode, "payload": {"content": content}});

    let live = world.a.prepare(&world.grant().await).await;
    std::fs::write(live.tree.join("from-batch"), "peer\n").unwrap();
    let file = live.tree.join("tools").join("helper.txt");
    let target = format!("file:{}", file.display());
    let create = submit(
        "node-run",
        "create",
        json!([change(&target, "create", "first")]),
        false,
    );
    let reply = send(create.clone()).await;
    assert!(reply["failures"].is_null(), "{reply}");
    assert_eq!(reply["applied"][0]["target"], target);
    assert!(reply["commit"].is_null(), "{reply}");
    assert!(
        !file.exists(),
        "a live replica is not mutated behind its batch"
    );
    assert_eq!(world.scratch().await.head_seq, 1);

    let again = send(create).await;
    assert!(again["replayed"].is_string(), "{again}");
    assert_eq!(world.scratch().await.head_seq, 1);

    let replica = cairn_common::executor_paths::node_scratch_replica_name(&world.scratch_id);
    let prefix = world._temp.path().join("prefix-that-must-not-be-created");
    let alias = format!("file:{}/{replica}/tree/tools/helper.txt", prefix.display());
    let windows = format!(r"file:D:\custom\replicas\{replica}\tree\tools\ordered.txt");
    let mac = format!("file:/Volumes/Build Space/cairn/tmp/{replica}/tree/tools/ordered.txt");

    let collision = send(submit(
        "task-run",
        "collision",
        json!([
            change(&windows, "create", "rolled back"),
            change(&alias, "create", "collision")
        ]),
        true,
    ))
    .await;
    assert_eq!(collision["applied"], json!([]), "{collision}");
    assert_eq!(
        collision["failures"].as_array().unwrap().len(),
        2,
        "{collision}"
    );
    assert_eq!(world.scratch().await.head_seq, 1);

    let ordered = send(submit(
        "task-run",
        "ordered",
        json!([
            change(&alias, "replace", "second"),
            change(&windows, "create", "draft"),
            change(&mac, "replace", "final")
        ]),
        true,
    ))
    .await;
    assert!(ordered["failures"].is_null(), "{ordered}");
    assert_eq!(ordered["applied"].as_array().unwrap().len(), 3);
    assert!(ordered["commit"].is_null(), "{ordered}");
    assert_eq!(world.scratch().await.head_seq, 2);
    assert!(!prefix.exists());

    let mutations = send(submit(
        "task-run",
        "mutations",
        json!([
            {"target": alias, "mode": "append", "payload": {"content": "IQ==", "encoding":"base64"}},
            {"target": alias, "mode": "patch", "payload": {"old_string": "second!", "new_string": "patched"}},
            {"target": windows, "mode": "delete"}
        ]),
        true,
    ))
    .await;
    assert!(mutations["failures"].is_null(), "{mutations}");
    assert_eq!(mutations["applied"].as_array().unwrap().len(), 3);
    assert_eq!(world.scratch().await.head_seq, 3);

    for (id, path) in [
        ("root", format!("file:/tmp/{replica}/tree")),
        ("directory", format!("file:/tmp/{replica}/tree/tools")),
    ] {
        let refusal = send(submit(
            "task-run",
            id,
            json!([{"target": path, "mode":"delete"}]),
            false,
        ))
        .await;
        assert!(!refusal["failures"].is_null(), "{refusal}");
        assert_eq!(world.scratch().await.head_seq, 3);
    }

    let traversal = format!("file:/tmp/{replica}/tree/tools/../escaped");
    let invalid = send(submit(
        "task-run",
        "traversal",
        json!([change(&traversal, "replace", "not written")]),
        false,
    ))
    .await;
    assert!(
        invalid["failures"][0]["error"]
            .as_str()
            .unwrap()
            .contains("invalid node scratch"),
        "{invalid}"
    );

    let envelope = send(submit("task-run", "envelope", json!([{
        "target": "file:", "mode": "unified_patch",
        "payload": {"patch": format!("*** Begin Patch\n*** Add File: {alias}\n+not written\n*** End Patch\n")}
    }]), false)).await;
    assert!(
        envelope["failures"][0]["error"]
            .as_str()
            .unwrap()
            .contains("$TMPDIR"),
        "{envelope}"
    );

    let mixed = send(submit(
        "task-run",
        "mixed-atomic",
        json!([
            change(&alias, "replace", "not written"),
            change("file:repository.txt", "create", "not committed")
        ]),
        true,
    ))
    .await;
    assert!(
        mixed["failures"][0]["error"]
            .as_str()
            .unwrap()
            .contains("publication stores"),
        "{mixed}"
    );
    assert_eq!(world.scratch().await.head_seq, 3);

    let path = format!("file:/home/bleu/.cairn-exec/tmp/{replica}/tree/previewed");
    for (seq, stale) in [(1i64, false), (3, true)] {
        let tool = format!("preview-{seq}");
        let mut preview = submit(
            "node-run",
            &tool,
            json!([change(&path, "replace", "from preview")]),
            false,
        );
        preview.payload["preview"] = json!(true);
        let event = json!({"toolUses": [{"id":tool,"name":"write","input":preview.payload}]});
        world.orch.db.local.execute(
            "INSERT INTO events(id,run_id,turn_id,event_type,data,timestamp,sequence,created_at)
             VALUES (?1,'node-run','turn','assistant',?2,1,?3,1)",
            (format!("preview-{seq}"), event.to_string(), seq),
        ).await.unwrap();
        let head = world.scratch().await.head_seq;
        let reply = send(preview).await;
        assert_eq!(reply["preview"], true, "{reply}");
        let uri = reply["apply_uri"]
            .as_str()
            .unwrap_or_else(|| panic!("{reply}"));
        assert_eq!(world.scratch().await.head_seq, head);
        world.orch.db.local.execute(
            "INSERT INTO events(id,run_id,turn_id,event_type,data,timestamp,sequence,created_at)
             VALUES (?1,'node-run','turn','tool_result',?2,1,?3,1)",
            (format!("receipt-{seq}"), json!({"toolUseId":tool,"toolResult":reply.to_string()}).to_string(), seq + 1),
        ).await.unwrap();

        if stale {
            let moved = send(submit(
                "task-run",
                "move-head",
                json!([change(
                    &format!("file:/tmp/{replica}/tree/drift"),
                    "create",
                    "drift"
                )]),
                false,
            ))
            .await;
            assert!(moved["failures"].is_null(), "{moved}");
        }
        let head = world.scratch().await.head_seq;
        let request = submit(
            "node-run",
            &format!("apply-{seq}"),
            json!([{"target":uri,"mode":"apply"}]),
            false,
        );
        let reply = handle_write(&world.orch, &request).await;
        if stale {
            assert!(reply.contains("Preview is stale"), "{reply}");
            assert_eq!(world.scratch().await.head_seq, head);
        } else {
            let reply: Value = serde_json::from_str(&reply).unwrap_or_else(|_| panic!("{reply}"));
            assert!(reply["failures"].is_null(), "{reply}");
            assert_eq!(reply["applied"][0]["target"], path);
            assert_eq!(world.scratch().await.head_seq, head + 1);
        }
    }

    let head = world.scratch().await.head_seq;
    let (first, second) = tokio::join!(
        send(submit(
            "task-run",
            "append-first",
            json!([change(&alias, "append", "X")]),
            false,
        )),
        send(submit(
            "node-run",
            "append-second",
            json!([change(&alias, "append", "Y")]),
            false,
        )),
    );
    assert!(first["failures"].is_null(), "{first}");
    assert!(second["failures"].is_null(), "{second}");
    assert_eq!(world.scratch().await.head_seq, head + 2);

    let report = world.a.finish(live).await;
    assert!(
        matches!(applied(&report), ScratchWriteBackOutcome::Applied { conflicts, .. } if conflicts.is_empty()),
        "{report:?}"
    );
    for machine in [&world.a, &world.b] {
        let next = machine.prepare(&world.grant().await).await;
        let helper = read(&next.tree, "tools/helper.txt");
        assert!(
            matches!(helper.as_deref(), Some("patchedXY" | "patchedYX")),
            "{helper:?}"
        );
        assert!(read(&next.tree, "tools/ordered.txt").is_none());
        assert_eq!(read(&next.tree, "from-batch").as_deref(), Some("peer\n"));
        machine.finish(next).await;
    }
    let permissions = world
        .orch
        .db
        .local
        .query_opt("SELECT COUNT(*) FROM permission_requests", (), |row| {
            cairn_db::storage::RowExt::i64(row, 0)
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(permissions, 0);
}
