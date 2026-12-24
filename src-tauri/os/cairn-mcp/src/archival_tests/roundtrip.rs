use super::*;
use serde_json::json;

#[tokio::test]
async fn keystone_roundtrip() {
    let fx = build_fixture();
    let db = migrated_test_db("archival-keystone.db").await;
    seed_chain(&db, fx.repo.to_str().unwrap(), true).await;

    let v1 = b"alpha\nbeta\ngamma\ndelta\n";
    let v2 = b"ALPHA\nbeta\ngamma\ndelta\nepsilon\n";
    let v3 = b"DRIFT\nbeta\ngamma\ndelta\nepsilon\n";
    let b_txt = b"unchanged-keep\n";
    let w1_short = short(&fx.repo, &fx.w1);

    let anchor_targets: Vec<(&str, &[u8])> = vec![
        ("file:a.txt", v1),
        ("file:a.txt?grep=beta", v1),
        ("file:dir/b.txt", b_txt),
    ];
    let stored_anchor = rendered(&anchor_targets);
    let stored_w1 = rendered(&[("file:a.txt", v2)]);
    let stored_drift = rendered(&[("file:a.txt", v3)]);
    let dirty = b"ALPHA\nbeta\ngamma\ndelta\nepsilon\nuncommitted\n";
    let stored_dirty = rendered(&[("file:a.txt", dirty)]);
    let stored_task = rendered(&[("file:dir/b.txt", b_txt)]);

    insert_event(
        &db,
        "a-r1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read(
            "r1",
            &["file:a.txt", "file:a.txt?grep=beta", "file:dir/b.txt"],
        ),
    )
    .await;
    insert_event(
        &db,
        "e-r1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &stored_anchor),
    )
    .await;
    insert_event(
        &db,
        "a-w1",
        "run",
        3,
        3,
        "assistant",
        &assistant_write("w1"),
    )
    .await;
    insert_event(
        &db,
        "e-w1",
        "run",
        4,
        4,
        "tool_result",
        &write_result("w1", &w1_short),
    )
    .await;
    insert_event(
        &db,
        "a-t1",
        "taskrun",
        1,
        5,
        "assistant",
        &assistant_read("t1", &["file:dir/b.txt"]),
    )
    .await;
    insert_event(
        &db,
        "e-t1",
        "taskrun",
        2,
        6,
        "tool_result",
        &read_result("t1", &stored_task),
    )
    .await;
    insert_event(
        &db,
        "a-r2",
        "run",
        5,
        7,
        "assistant",
        &assistant_read("r2", &["file:a.txt"]),
    )
    .await;
    insert_event(
        &db,
        "e-r2",
        "run",
        6,
        8,
        "tool_result",
        &read_result("r2", &stored_w1),
    )
    .await;
    insert_event(
        &db,
        "a-run",
        "run",
        7,
        9,
        "assistant",
        &assistant_run("run1"),
    )
    .await;
    insert_event(
        &db,
        "e-run",
        "run",
        8,
        10,
        "tool_result",
        &read_result("run1", "ran a command"),
    )
    .await;
    insert_event(
        &db,
        "a-r3",
        "run",
        9,
        11,
        "assistant",
        &assistant_read("r3", &["file:a.txt"]),
    )
    .await;
    insert_event(
        &db,
        "e-r3",
        "run",
        10,
        12,
        "tool_result",
        &read_result("r3", &stored_drift),
    )
    .await;
    insert_event(
        &db,
        "a-r4",
        "run",
        11,
        13,
        "assistant",
        &assistant_read("r4", &["file:a.txt"]),
    )
    .await;
    insert_event(
        &db,
        "e-r4",
        "run",
        12,
        14,
        "tool_result",
        &read_result("r4", &stored_dirty),
    )
    .await;
    insert_event(
        &db,
        "a-r5",
        "run",
        13,
        15,
        "assistant",
        &assistant_read("r5", &["file:outside.txt"]),
    )
    .await;
    insert_event(
        &db,
        "e-r5",
        "run",
        14,
        16,
        "tool_result",
        &read_result("r5", "out of repo content"),
    )
    .await;
    insert_event(
        &db,
        "a-text",
        "run",
        15,
        17,
        "assistant",
        &assistant_text("thinking out loud"),
    )
    .await;
    insert_event(
        &db,
        "a-think",
        "run",
        16,
        18,
        "assistant",
        &assistant_thinking("planning the next step"),
    )
    .await;
    insert_event(
        &db,
        "sys",
        "run",
        17,
        19,
        "system:init",
        &system_event("init"),
    )
    .await;

    let summary = archive(&db, Some(fx.range())).await.unwrap();

    assert_eq!(
        summary.gitcoord_read, 4,
        "anchor + W1 + task reads, and the drift read at the tip"
    );
    assert_eq!(summary.gitcoord_write, 1);
    assert_eq!(summary.mismatch_fallback, 1, "only the dirty read");
    assert_eq!(
        content_commit(&db, "e-r1").await.as_deref(),
        Some(fx.anchor.as_str())
    );
    assert_eq!(
        content_commit(&db, "e-r2").await.as_deref(),
        Some(fx.w1.as_str())
    );
    assert_eq!(
        content_commit(&db, "e-r3").await.as_deref(),
        Some(fx.drift.as_str())
    );
    assert_eq!(storage_mode(&db, "e-r4").await.as_deref(), Some("zstd"));
    assert!(summary.bytes_before > 0 && summary.bytes_after > 0);

    let stub_r2 = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT data FROM events WHERE id = 'e-r2'", ())
                    .await?;
                rows.next().await?.unwrap().text(0)
            })
        })
        .await
        .unwrap();
    assert!(
        stub_r2.len() < read_result("r2", &stored_w1).len(),
        "gitcoord stub drops the rendered bytes"
    );
    assert!(
        !stub_r2.contains("epsilon"),
        "the gitcoord stub retains no read content bytes — not even Claude's \
             raw.tool_use_result duplicate of the rendered read"
    );

    let events = load_events(&db).await;
    let reconstructed = reconstruct_events(&db, events).await;
    let by_id: HashMap<&str, &Event> = reconstructed.iter().map(|e| (e.id.as_str(), e)).collect();

    assert_eq!(tool_result_of(by_id["e-r1"]), stored_anchor);
    assert_eq!(tool_result_of(by_id["e-r2"]), stored_w1);
    assert_eq!(tool_result_of(by_id["e-t1"]), stored_task);

    assert_eq!(by_id["e-w1"].data, write_result("w1", &w1_short));

    let remainder_a_w1 = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT data_blob, codec FROM events WHERE id = 'a-w1'", ())
                    .await?;
                let row = rows.next().await?.unwrap();
                let blob = row.opt_blob(0)?.unwrap();
                let codec: String = row.text(1)?;
                DbResult::Ok((blob, codec))
            })
        })
        .await
        .unwrap();
    let decompressed = String::from_utf8(
        cairn_core_base::storage::decompress(&remainder_a_w1.1, &remainder_a_w1.0).unwrap(),
    )
    .unwrap();
    assert!(
        !decompressed.contains("HEAVYPAYLOAD"),
        "archived assistant remainder drops the heavy payloads"
    );

    let recon_w1: Value = serde_json::from_str(&by_id["a-w1"].data).unwrap();
    let changes = recon_w1["toolUses"][0]["input"]["changes"]
        .as_array()
        .unwrap();
    let combined: String = changes
        .iter()
        .map(|c| c["payload"]["diff"].as_str().unwrap().to_string())
        .collect();
    let expected_diff = git(&fx.repo, &["show", "--format=", "--no-color", &fx.w1]);
    let expected_diff = expected_diff.trim_start_matches('\n');
    assert_eq!(combined, expected_diff);

    assert_eq!(tool_result_of(by_id["e-r3"]), stored_drift);
    assert_eq!(tool_result_of(by_id["e-r4"]), stored_dirty);
    assert_eq!(tool_result_of(by_id["e-r5"]), "out of repo content");
    assert_eq!(tool_result_of(by_id["e-run"]), "ran a command");
    assert_eq!(by_id["a-text"].data, assistant_text("thinking out loud"));
    assert_eq!(
        by_id["a-think"].data,
        assistant_thinking("planning the next step")
    );
    assert_eq!(by_id["sys"].data, system_event("init"));

    let render_sha = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT content_render_sha FROM events WHERE id = 'e-r2'",
                        (),
                    )
                    .await?;
                DbResult::Ok(
                    rows.next()
                        .await?
                        .and_then(|r| r.opt_text(0).ok().flatten()),
                )
            })
        })
        .await
        .unwrap();
    use sha2::{Digest, Sha256};
    assert_eq!(
        render_sha,
        Some(format!("{:x}", Sha256::digest(stored_w1.as_bytes())))
    );

    let again = archive(&db, Some(fx.range())).await.unwrap();
    assert_eq!(again.gitcoord_read, 0);
    assert_eq!(again.zstd, 0);
}

#[tokio::test]
async fn live_read_batch_round_trips_through_archival() {
    use crate::handlers::read::handle_read_batch;
    use cairn_common::read::ReadBatchEnvelope;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    let origin_dir = tempfile::tempdir().unwrap();
    let origin = origin_dir.path().to_path_buf();
    init_repo(&origin);
    let big: String = (1..=40)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    write_file(&origin, "big.rs", big.as_bytes());
    write_file(&origin, "small.rs", b"hello\nworld\n");
    write_file(
        &origin,
        "needle.rs",
        b"alpha\nNEEDLE\ngamma\nNEEDLE again\n",
    );
    write_file(&origin, "empty.rs", b"");
    commit_all(&origin, "base");

    let clone_dir = tempfile::tempdir().unwrap();
    let clone = clone_dir.path().to_path_buf();
    git(
        &origin,
        &[
            "clone",
            "-q",
            origin.to_str().unwrap(),
            clone.to_str().unwrap(),
        ],
    );

    let live_db = migrated_test_db("archival-live-orch.db").await;
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(live_db), search));
    let orch = OrchestratorBuilder::new(
        db_state,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let live_text = |paths: serde_json::Value| {
        let orch = &orch;
        let clone = clone.clone();
        async move {
            let request = McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: clone.display().to_string(),
                run_id: None,
                tool: "read_batch".to_string(),
                payload: json!({
                    "paths": paths,
                    "_cairn_origin": cairn_common::protocol::MODEL_FACING_ORIGIN,
                }),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            };
            let raw = handle_read_batch(orch, &request).await;
            serde_json::from_str::<ReadBatchEnvelope>(&raw)
                .unwrap()
                .text
        }
    };

    let batch_paths = [
        "file:small.rs",
        "file:big.rs?offset=2&limit=3",
        "file:needle.rs?grep=NEEDLE",
        "file:empty.rs",
    ];
    let clean_text = live_text(json!(batch_paths)).await;

    std::fs::write(clone.join("small.rs"), b"hello\nDIRTY\nworld\n").unwrap();
    let dirty_text = live_text(json!(["file:small.rs"])).await;
    assert_ne!(clean_text, dirty_text);

    let db = migrated_test_db("archival-live-roundtrip.db").await;
    seed_chain(&db, clone.to_str().unwrap(), false).await;
    insert_event(
        &db,
        "a-r1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read("r1", &batch_paths),
    )
    .await;
    insert_event(
        &db,
        "e-r1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &clean_text),
    )
    .await;
    insert_event(
        &db,
        "a-r2",
        "run",
        3,
        3,
        "assistant",
        &assistant_read("r2", &["file:small.rs"]),
    )
    .await;
    insert_event(
        &db,
        "e-r2",
        "run",
        4,
        4,
        "tool_result",
        &read_result("r2", &dirty_text),
    )
    .await;
    let recorded_text = format!("{clean_text}\n\nCall cairn:~/calls/12.");
    insert_event(
        &db,
        "a-r3",
        "run",
        5,
        5,
        "assistant",
        &assistant_read("r3", &batch_paths),
    )
    .await;
    insert_event(
        &db,
        "e-r3",
        "run",
        6,
        6,
        "tool_result",
        &read_result("r3", &recorded_text),
    )
    .await;

    let summary = archive(&db, Some(branch_range(&clone, "main")))
        .await
        .unwrap();
    assert_eq!(
        summary.hybrid_read, 1,
        "a read that ends with its call line still keeps its files as coordinates"
    );
    assert_eq!(
        summary.gitcoord_read, 1,
        "the clean multi-target live read archives to a git coordinate, not mismatch_fallback"
    );
    assert_eq!(
        summary.mismatch_fallback, 1,
        "the post-edit read cannot match its coordinate and falls to zstd"
    );

    let events = load_events(&db).await;
    let reconstructed = reconstruct_events(&db, events).await;
    let by_id: HashMap<&str, &Event> = reconstructed.iter().map(|e| (e.id.as_str(), e)).collect();
    assert_eq!(
        tool_result_of(by_id["e-r1"]),
        clean_text,
        "reconstruction is byte-identical to the live multi-target read"
    );
    assert_eq!(tool_result_of(by_id["e-r3"]), recorded_text);
    assert_eq!(
        tool_result_of(by_id["e-r2"]),
        dirty_text,
        "the zstd-backstopped read round-trips its stored bytes verbatim"
    );
}

#[tokio::test]
async fn a_promoted_image_read_round_trips_through_archival() {
    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nimage-bytes\x00\xff";
    const STORED: &str = "cairn://p/p/1/images/1";
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    init_repo(repo);
    write_file(repo, "logo.png", PNG);
    write_file(repo, "a.txt", b"alpha\nbeta\n");
    commit_all(repo, "base");

    use cairn_core_base::storage::event_fixture::{mixed_render_targets, MixedSection};
    let stored = mixed_render_targets(
        crate::handlers::read::archived_file_renderer(),
        &[
            MixedSection::PromotedImage("file:logo.png", PNG, STORED),
            MixedSection::File("file:a.txt", b"alpha\nbeta\n"),
        ],
    );
    assert_eq!(
        stored.matches(&format!("]({STORED})")).count(),
        1,
        "{stored}"
    );
    assert!(
        stored.contains(&format!("![logo.png]({STORED})")),
        "{stored}"
    );

    let db = migrated_test_db("archival-image-read.db").await;
    seed_chain(&db, repo.to_str().unwrap(), false).await;
    insert_event(
        &db,
        "a1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read("r1", &["file:logo.png", "file:a.txt"]),
    )
    .await;
    insert_event(
        &db,
        "e1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &stored),
    )
    .await;
    archive(&db, Some(branch_range(repo, "main")))
        .await
        .unwrap();

    let events = load_events(&db).await;
    let reconstructed = reconstruct_events(&db, events).await;
    let read = reconstructed.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(
        tool_result_of(read),
        stored,
        "an image read reconstructs byte-identical to the live read"
    );
}

#[tokio::test]
async fn mixed_read_batch_archives_hybrid_with_symbol_projection() {
    use cairn_core_base::storage::event_fixture::{mixed_render_targets, MixedSection};
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    init_repo(repo);
    write_file(repo, "a.txt", b"alpha\nbeta\ngamma\n");
    let source =
        b"struct Foo;\nimpl Foo {\n    /// Build a new value.\n    fn new() -> Self { Self }\n}\n";
    write_file(repo, "a.rs", source);
    commit_all(repo, "base");

    let db = migrated_test_db("archival-hybrid-mixed.db").await;
    seed_chain(&db, repo.to_str().unwrap(), false).await;

    let symbol_target = "file:a.rs?symbol=Foo::new";
    let stored = mixed_render_targets(
        crate::handlers::read::archived_file_renderer(),
        &[
            MixedSection::File("file:a.txt", b"alpha\nbeta\ngamma\n"),
            MixedSection::File(symbol_target, source),
            MixedSection::Resource("cairn://p/P/1", "Issue overview\nrelevant context"),
        ],
    );
    assert!(stored.contains("3:    /// Build a new value."));
    insert_event(
        &db,
        "a1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read("r1", &["file:a.txt", symbol_target, "cairn://p/P/1"]),
    )
    .await;
    insert_event(
        &db,
        "e1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &stored),
    )
    .await;

    let summary = archive(&db, Some(branch_range(repo, "main")))
        .await
        .unwrap();
    assert_eq!(
        summary.hybrid_read, 1,
        "the mixed batch coordinatizes its file section"
    );
    assert_eq!(summary.gitcoord_read, 0);

    let events = load_events(&db).await;
    let row = events.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(row.storage_mode.as_deref(), Some("gitcoord"));
    assert!(row.content_commit.is_some());
    assert!(
        row.content_render_sha.is_some(),
        "the drift sha over the full original bytes"
    );
    assert!(row.data_blob.is_some(), "the skeleton lives in data_blob");
    assert!(
        row.data_blob.as_ref().unwrap().len() < stored.len(),
        "the compressed skeleton is smaller than the original composed result"
    );

    let reconstructed = reconstruct_events(&db, events).await;
    let read = reconstructed.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(
        tool_result_of(read),
        stored,
        "hybrid reconstruction is byte-identical to the live mixed read"
    );
}

#[tokio::test]
async fn hybrid_read_degrades_unresolvable_file_sections_verbatim() {
    use cairn_core_base::storage::event_fixture::{mixed_render_targets, MixedSection};
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    init_repo(repo);
    write_file(repo, "a.txt", b"alpha\nbeta\n");
    commit_all(repo, "base");

    let db = migrated_test_db("archival-hybrid-degrade.db").await;
    seed_chain(&db, repo.to_str().unwrap(), false).await;

    let stored = mixed_render_targets(
        crate::handlers::read::archived_file_renderer(),
        &[
            MixedSection::File("file:a.txt", b"alpha\nbeta\n"),
            MixedSection::File("file:ghost.txt", b"phantom\nrows\n"),
        ],
    );
    insert_event(
        &db,
        "a1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read("r1", &["file:a.txt", "file:ghost.txt"]),
    )
    .await;
    insert_event(
        &db,
        "e1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &stored),
    )
    .await;

    let summary = archive(&db, Some(branch_range(repo, "main")))
        .await
        .unwrap();
    assert_eq!(summary.hybrid_read, 1);
    assert!(
        summary.unresolvable_coordinate >= 1,
        "ghost.txt's miss is counted in the summary, not warned: {summary}"
    );

    let events = load_events(&db).await;
    let row = events.iter().find(|e| e.id == "e1").unwrap();
    let data: Value = serde_json::from_str(&row.data).unwrap();
    let sections: Vec<u64> = data["sections"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap())
        .collect();
    assert_eq!(
        sections,
        vec![0],
        "only the committed file section is coordinatized"
    );

    let reconstructed = reconstruct_events(&db, events).await;
    let read = reconstructed.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(
        tool_result_of(read),
        stored,
        "byte-identical despite the verbatim degraded section"
    );
}

#[tokio::test]
async fn pure_resource_batch_falls_to_zstd() {
    use cairn_core_base::storage::event_fixture::{mixed_render_targets, MixedSection};
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    init_repo(repo);
    write_file(repo, "a.txt", b"alpha\n");
    commit_all(repo, "base");

    let db = migrated_test_db("archival-pure-resource.db").await;
    seed_chain(&db, repo.to_str().unwrap(), false).await;

    let stored = mixed_render_targets(
        crate::handlers::read::archived_file_renderer(),
        &[
            MixedSection::Resource("cairn://p/P/1", "issue one"),
            MixedSection::Resource("cairn://p/P/2", "issue two"),
        ],
    );
    insert_event(
        &db,
        "a1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read("r1", &["cairn://p/P/1", "cairn://p/P/2"]),
    )
    .await;
    insert_event(
        &db,
        "e1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &stored),
    )
    .await;

    let summary = archive(&db, Some(branch_range(repo, "main")))
        .await
        .unwrap();
    assert_eq!(summary.hybrid_read, 0);
    assert_eq!(summary.gitcoord_read, 0);
    assert_eq!(summary.ineligible_read, 1, "classified before any render");

    let events = load_events(&db).await;
    let row = events.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(
        row.storage_mode.as_deref(),
        Some("zstd"),
        "the pure-resource result falls to plain zstd"
    );

    let reconstructed = reconstruct_events(&db, events).await;
    let read = reconstructed.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(tool_result_of(read), stored);
}

#[tokio::test]
async fn branch_read_goes_straight_to_zstd() {
    use cairn_core_base::storage::event_fixture::{mixed_render_targets, MixedSection};
    let fx = build_fixture();
    let db = migrated_test_db("archival-branch-read.db").await;
    seed_chain(&db, fx.repo.to_str().unwrap(), false).await;

    let target = "file:a.txt?grep=beta&branch=agent/other-builder-0&-C=2&head_limit=12";
    let stored = mixed_render_targets(
        crate::handlers::read::archived_file_renderer(),
        &[MixedSection::Resource(target, "3:beta")],
    );
    insert_event(
        &db,
        "a1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read("r1", &[target]),
    )
    .await;
    insert_event(
        &db,
        "e1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &stored),
    )
    .await;

    let summary = archive(&db, Some(fx.range())).await.unwrap();
    assert_eq!(summary.ineligible_read, 1);
    assert_eq!(summary.mismatch_fallback, 0);
    assert_eq!(summary.hybrid_read + summary.gitcoord_read, 0);
    assert_eq!(
        (summary.unresolvable_coordinate, summary.render_failed),
        (0, 0),
        "nothing was resolved or rendered: {summary}"
    );
    assert_eq!(storage_mode(&db, "e1").await.as_deref(), Some("zstd"));

    let reconstructed = reconstruct_events(&db, load_events(&db).await).await;
    let read = reconstructed.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(tool_result_of(read), stored);
}

#[tokio::test]
async fn branch_section_of_a_mixed_read_stays_verbatim() {
    use cairn_core_base::storage::event_fixture::{mixed_render_targets, MixedSection};
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    init_repo(repo);
    write_file(repo, "a.txt", b"alpha\nbeta\ngamma\n");
    commit_all(repo, "base");

    let db = migrated_test_db("archival-branch-mixed.db").await;
    seed_chain(&db, repo.to_str().unwrap(), false).await;

    let branch_target = "file:a.txt?branch=agent/other-builder-0";
    let stored = mixed_render_targets(
        crate::handlers::read::archived_file_renderer(),
        &[
            MixedSection::File("file:a.txt", b"alpha\nbeta\ngamma\n"),
            MixedSection::Resource(branch_target, "ALPHA\nbeta\ngamma\n"),
        ],
    );
    insert_event(
        &db,
        "a1",
        "run",
        1,
        1,
        "assistant",
        &assistant_read("r1", &["file:a.txt", branch_target]),
    )
    .await;
    insert_event(
        &db,
        "e1",
        "run",
        2,
        2,
        "tool_result",
        &read_result("r1", &stored),
    )
    .await;

    let summary = archive(&db, Some(branch_range(repo, "main")))
        .await
        .unwrap();
    assert_eq!(summary.hybrid_read, 1, "{summary}");
    assert_eq!(summary.ineligible_read, 0);
    assert_eq!(
        summary.render_failed, 0,
        "the ?branch section is never rendered"
    );

    let events = load_events(&db).await;
    let row = events.iter().find(|e| e.id == "e1").unwrap();
    let data: Value = serde_json::from_str(&row.data).unwrap();
    assert_eq!(data["sections"], json!([0]));

    let reconstructed = reconstruct_events(&db, events).await;
    let read = reconstructed.iter().find(|e| e.id == "e1").unwrap();
    assert_eq!(tool_result_of(read), stored);
}
