use cairn_common::read::{NaturalUnit, SegmentKind};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_mcp::handlers::read::batch::testing::*;
use cairn_uri::CairnResource;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn row_pointer_status_replay_keeps_the_captured_provider_prefix() {
    use cairn_core::internal::backends::replayed_anthropic_context_for_test;
    use cairn_db::turso::params;
    use serde_json::json;

    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    exec(
        &orch,
        "UPDATE projects SET workspace_id = 'default' WHERE id = 'proj-rb'",
    )
    .await;
    exec(
        &orch,
        "CREATE TABLE pointer_replay(id INTEGER PRIMARY KEY, note TEXT)",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO pointer_replay VALUES (1, 'cairn://p/RB/2 cairn://p/RB/t/holder/db/journal/1')",
    )
    .await;
    for sql in [
        "INSERT INTO threads(id, project_id, name, created_at, updated_at)
             VALUES ('holder-rb', 'proj-rb', 'holder', 1, 1)",
        "INSERT INTO thread_intent(thread_id, id) VALUES ('holder-rb', 1)",
        "INSERT INTO thread_journal(thread_id, id, kind, note)
             VALUES ('holder-rb', 1, 'watch', 'Fleet hold')",
    ] {
        exec(&orch, sql).await;
    }
    exec(
        &orch,
        "INSERT INTO issues(id, project_id, number, title, description, status, created_at, updated_at, closed_at)
             VALUES ('pointer-replay', 'proj-rb', 2, 'Status target', 'Nested cairn://p/RB/3',
                     'closed', 1, 1, 1704067200)",
    )
    .await;
    exec(
        &orch,
        "UPDATE runs SET session_id = 'session-rb' WHERE id = 'run-rb'",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO turns(id, session_id, run_id, sequence, created_at, updated_at)
             VALUES ('turn-rb', 'session-rb', 'run-rb', 1, 1, 1)",
    )
    .await;
    let path = "cairn://db/pointer_replay/1";
    let read = || read_batch_envelope_for_run(&orch, json!([path]), Some("run-rb"));
    let first = read().await.text;
    assert!(first.contains("Status target · closed"), "{first}");
    assert!(
        first.contains("“Fleet hold” · open watch · recorded "),
        "{first}"
    );
    assert!(!first.contains("cairn://p/RB/3"), "{first}");
    let tool = json!({
        "eventType": "assistant",
        "isError": false,
        "sessionId": "session-rb",
        "toolUses": [{"id": "toolu_pointer_read", "name": "mcp__cairn__read", "input": {"paths": [path]}}]
    });
    let result = json!({
        "eventType": "tool_result",
        "isError": false,
        "sessionId": "session-rb",
        "toolUseId": "toolu_pointer_read",
        "toolResult": first
    });
    for (sequence, kind, data) in [(1, "assistant", tool), (2, "tool_result", result.clone())] {
        orch.db.local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
                 VALUES (?1,'run-rb','session-rb','turn-rb',?2,1,?3,?4,1)",
                params![format!("pointer-replay-{sequence}"), sequence, kind, data.to_string()],
            )
            .await
            .unwrap();
    }
    let replay = || {
        replayed_anthropic_context_for_test(&orch, "session-rb", "next-run", "proj-rb", "RB")
            .unwrap()
            .to_string()
    };
    let before = replay();
    assert!(before.contains("Status target · closed"), "{before}");
    exec(
        &orch,
        "UPDATE thread_journal SET resolution = 'lifted' WHERE thread_id = 'holder-rb'",
    )
    .await;
    exec(
        &orch,
        "UPDATE issues SET status = 'done', done_at = 1735689600 WHERE id = 'pointer-replay'",
    )
    .await;
    let fresh = read().await.text;
    assert!(fresh.contains("Status target · done"), "{fresh}");
    assert!(fresh.contains("“Fleet hold” · watch resolved "), "{fresh}");
    assert_eq!(replay(), before);
    let mixed = read_batch_envelope_for_run(
        &orch,
        json!([
            "cairn://p/RB/t/holder/db/intent/1?status",
            "cairn://p/RB/2?status",
            "cairn://p/RB/t/holder/db/journal/1?status"
        ]),
        Some("run-rb"),
    )
    .await
    .text;
    let order: Vec<_> = ["no intent written", "Status target", "watch resolved"]
        .iter()
        .map(|line| mixed.find(line).unwrap_or_else(|| panic!("{mixed}")))
        .collect();
    assert!(order.is_sorted(), "{mixed}");
    exec(&orch, "DELETE FROM issues WHERE id = 'pointer-replay'").await;
    assert_eq!(replay(), before);
    let stored = orch
        .db
        .local
        .query_one(
            "SELECT data FROM events WHERE id = 'pointer-replay-2'",
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.text(0)
            },
        )
        .await
        .unwrap();
    assert_eq!(stored, result.to_string());
}

#[tokio::test]
async fn read_batch_references_a_read_image_in_the_text_it_records() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;

    let bytes: &[u8] = b"\x89PNG\r\n\x1a\nfixture-bytes";
    let scope = cairn_core_base::attachments::AttachmentScope::new("proj-rb", "RB");
    let target = cairn_core_base::attachments::store_image_base64(&orch.db.local, &scope, &{
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    })
    .await
    .unwrap();

    let envelope =
        read_batch_envelope_for_run(&orch, serde_json::json!([target]), Some("run-rb")).await;

    let image = envelope
        .images
        .first()
        .unwrap_or_else(|| panic!("no image block; text was:\n{}", envelope.text));
    assert_eq!(image.mime_type, "image/png");
    assert!(!image.data.is_empty());
    assert_eq!(image.uri.as_deref(), Some(target.as_str()));

    let label = target.rsplit('/').next().unwrap();
    assert!(
        envelope.text.contains(&format!("![{label}]({target})")),
        "{}",
        envelope.text
    );
    assert_eq!(
        envelope.text.matches(&format!("]({target})")).count(),
        1,
        "{}",
        envelope.text
    );

    assert!(
        !regex::Regex::new(r"[0-9a-f]{64}")
            .unwrap()
            .is_match(&envelope.text),
        "a rendered image read must carry no content hash: {}",
        envelope.text
    );
    let reference = cairn_uri::parse_uri(&target).unwrap();
    let CairnResource::ProjectImage { reference, .. } = reference else {
        panic!("a minted image URI parses as a stored image: {target}");
    };
    let stored = cairn_core_base::attachments::fetch_image(
        &orch.db.local,
        "proj-rb",
        "READBATCH",
        &reference,
    )
    .await
    .unwrap();
    assert_eq!(stored.bytes, bytes);
}

fn speckled_png(width: u32, height: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut encoder = png::Encoder::new(&mut bytes, width, height);
    encoder.set_color(png::ColorType::Rgb);
    encoder.set_depth(png::BitDepth::Eight);
    let mut state = 5u32;
    let pixels: Vec<u8> = (0..width * height * 3)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect();
    let mut writer = encoder.write_header().unwrap();
    writer.write_image_data(&pixels).unwrap();
    writer.finish().unwrap();
    bytes
}

fn decoded_image(image: &cairn_common::read::ImageBlock) -> Vec<u8> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(&image.data)
        .unwrap()
}

async fn stored_image(orch: &Orchestrator, bytes: &[u8]) -> String {
    use base64::Engine as _;
    let scope = cairn_core_base::attachments::AttachmentScope::new("proj-rb", "RB");
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    cairn_core_base::attachments::store_image_base64(&orch.db.local, &scope, &encoded)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_region_of_a_stored_image_is_cut_in_its_own_pixels_and_cites_the_whole() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    let whole = speckled_png(60, 40);
    let target = stored_image(&orch, &whole).await;
    let read = |query: &str| {
        read_batch_envelope_for_run(
            &orch,
            serde_json::json!([format!("{target}{query}")]),
            Some("run-rb"),
        )
    };

    let part = read("?region=10,5,20,30").await;
    let [image] = &part.images[..] else {
        panic!("{}", part.text);
    };
    let region = "10,5,20,30".parse().unwrap();
    assert_eq!(
        decoded_image(image),
        cairn_image_shape::crop(&whole, region).unwrap()
    );
    assert_eq!(image.uri.as_deref(), Some(target.as_str()));
    assert!(part.text.contains(&format!("]({target})")), "{}", part.text);

    assert_eq!(decoded_image(&read("").await.images[0]), whole);
    for (query, reason) in [
        ("?region=50,0,20,10", "which is 60×40"),
        ("?region=1,2,3", "x,y,width,height"),
        ("?region=0,0,5,5&limit=3", "not supported"),
    ] {
        let refused = read(query).await;
        assert_eq!(refused.segments[0].kind, SegmentKind::Error, "{query}");
        assert!(refused.images.is_empty());
        assert!(refused.text.contains(reason), "{query}: {}", refused.text);
    }
}

fn serve_run_on(orch: &Orchestrator, provider: &str, model: &str) {
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("run-rb"),
        Some("job-rb"),
    );
    handle.facts = Some(cairn_models::interface::session::SessionFacts {
        provider: provider.to_string(),
        backend_session_id: None,
        account_id: None,
        host: cairn_models::interface::LOCAL_HOST.to_string(),
        model: Some(model.to_string()),
    });
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-rb".to_string(), handle);
}

#[tokio::test]
async fn only_an_agy_run_gets_its_images_fitted_and_is_told_which_it_has_not_seen() {
    use cairn_common::delivery::{
        delivered_text_bytes, AGY_TOOL_RESULT_DELIVERY_BYTES, AGY_TOOL_RESULT_IMAGES,
        AGY_TOOL_RESULT_IMAGE_BYTES,
    };
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    let mut originals = Vec::new();
    let mut targets = Vec::new();
    for extra in 0..=AGY_TOOL_RESULT_IMAGES as u32 {
        let png = speckled_png(200 + extra, 150);
        targets.push(stored_image(&orch, &png).await);
        originals.push(png);
    }

    for (provider, model) in [("claude", "opus"), ("codex", "gpt-5.5")] {
        serve_run_on(&orch, provider, model);
        let whole =
            read_batch_envelope_for_run(&orch, serde_json::json!(targets), Some("run-rb")).await;
        let received: Vec<Vec<u8>> = whole.images.iter().map(decoded_image).collect();
        assert!(received == originals, "{provider} received other bytes");
        assert!(!whole.text.contains("?region="), "{provider}");
    }

    serve_run_on(&orch, "agy", "gemini-4-neon");
    let one =
        read_batch_envelope_for_run(&orch, serde_json::json!([targets[0]]), Some("run-rb")).await;
    assert!(one.images.len() > 1, "{}", one.text);
    assert!(one.text.contains("Image 1 is all of it"), "{}", one.text);

    let mut paths = targets.clone();
    paths.push("cairn://help".to_string());
    let crowded =
        read_batch_envelope_for_run(&orch, serde_json::json!(paths), Some("run-rb")).await;
    for shown in one.images.iter().chain(&crowded.images) {
        assert!(decoded_image(shown).len() <= AGY_TOOL_RESULT_IMAGE_BYTES);
    }
    assert_eq!(crowded.images.len(), AGY_TOOL_RESULT_IMAGES);
    assert_eq!(
        crowded.text.matches("You have not seen this image").count(),
        1,
        "{}",
        crowded.text
    );
    for target in &targets {
        assert!(crowded.text.contains(&format!("]({target})")), "{target}");
    }
    let text = delivered_text_bytes(&crowded.text, &crowded.images);
    assert!(text <= AGY_TOOL_RESULT_DELIVERY_BYTES, "{text}");
}

#[tokio::test]
async fn a_read_of_eighty_images_tells_an_agy_run_how_many_it_has_not_seen() {
    use cairn_common::delivery::{
        delivered_text_bytes, AGY_TOOL_RESULT_DELIVERY_BYTES, AGY_TOOL_RESULT_IMAGES,
    };
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    serve_run_on(&orch, "agy", "gemini-4-neon");
    let mut targets = Vec::new();
    for extra in 0..80 {
        targets.push(stored_image(&orch, &speckled_png(100 + extra, 60)).await);
    }
    let read = read_batch_envelope_for_run(&orch, serde_json::json!(targets), Some("run-rb")).await;
    assert_eq!(read.images.len(), AGY_TOOL_RESULT_IMAGES);
    assert_eq!(
        read.text
            .matches("72 of the 80 images in this result are not shown")
            .count(),
        1,
        "{}",
        read.text
    );
    for target in &targets {
        assert!(read.text.contains(&format!("=== {target}")), "{target}");
    }
    let bytes = delivered_text_bytes(&read.text, &read.images);
    assert!(bytes <= AGY_TOOL_RESULT_DELIVERY_BYTES, "{bytes}");
}

#[tokio::test]
async fn a_cell_shows_the_region_it_read_and_not_the_whole_image() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    serve_run_on(&orch, "claude", "opus");
    let whole = speckled_png(60, 40);
    let target = stored_image(&orch, &whole).await;
    let part = format!("{target}?region=10,5,20,30");
    let code = format!(
        r#"
            const read = await cairn.read("{part}");
            if (read.error) throw new Error(JSON.stringify(read.error));
            if (read.images[0] !== "{part}") throw new Error(read.images[0]);
            image(read.images[0]);
            try {{ image("{target}?limit=3"); throw new Error("accepted another query"); }}
            catch (e) {{ if (!String(e).includes("only a stored Cairn image URI")) throw e; }}
        "#
    );
    let request = agent_call("read_batch", serde_json::json!({ "js": code }));
    let answer = cairn_mcp::dispatch::dispatch_tool(&orch, &request)
        .await
        .into_inner()
        .content;
    let cell: cairn_common::js_call::CellEnvelope =
        serde_json::from_str(&answer).unwrap_or_else(|error| panic!("{error}: {answer}"));
    assert!(!cell.js_failed, "{}", cell.text);
    let [shown] = &cell.images[..] else {
        panic!("{}", cell.text);
    };
    let region = "10,5,20,30".parse().unwrap();
    assert_eq!(
        decoded_image(shown),
        cairn_image_shape::crop(&whole, region).unwrap()
    );
    assert!(
        cell.text.contains(&format!("![image]({target})")),
        "{}",
        cell.text
    );
}

#[tokio::test]
async fn several_regions_in_one_read_are_all_shown_to_an_agy_run() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    serve_run_on(&orch, "agy", "gemini-4-neon");
    let target = stored_image(&orch, &speckled_png(400, 300)).await;
    let regions = [
        "0,0,200,150",
        "200,0,200,150",
        "0,150,200,150",
        "200,150,200,150",
    ];
    let paths = regions.map(|region| format!("{target}?region={region}"));
    let read = read_batch_envelope_for_run(&orch, serde_json::json!(paths), Some("run-rb")).await;
    assert!(read.images.len() >= regions.len(), "{}", read.text);
    assert!(!read.text.contains("Image not shown"), "{}", read.text);
    assert_eq!(
        read.text.matches("image is shown").count(),
        regions.len(),
        "{}",
        read.text
    );
}

#[tokio::test]
async fn a_failed_blame_returns_its_error_whole_under_an_offset() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;

    let target = "cairn://p/rb/vcs/blame?path=os/missing.rs&rev=main&offset=1470&limit=14";
    let envelope = read_batch_envelope(&orch, serde_json::json!([target])).await;

    assert_eq!(
        envelope.segments[0].kind,
        SegmentKind::Error,
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("Unable to resolve rev='main'"),
        "{}",
        envelope.text
    );
    let error = envelope.text.find("Unable to resolve rev='main'").unwrap();
    let filters = envelope
        .text
        .find("`lines=A-B")
        .unwrap_or_else(|| panic!("no blame affordance block: {}", envelope.text));
    assert!(error < filters, "{}", envelope.text);
}

async fn failure_of(orch: &Orchestrator, uri: &str) -> (String, String) {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let rendered = orch.resources().produce_resource(orch, &request, uri).await;
    assert!(rendered.failed, "{uri} did not fail: {}", rendered.content);
    let block = rendered
        .affordance
        .unwrap_or_else(|| panic!("{uri} failed without its affordance block"))
        .block;
    let first = block
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap()
        .to_string();
    (rendered.content.trim().to_string(), first)
}

#[tokio::test]
async fn a_failed_read_is_its_error_whole_under_any_projection_with_its_affordances() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;

    let failing = [
        ("vcs", "cairn://p/rb/vcs/diff?commit=nope"),
        ("thread", "cairn://p/rb/t/nosuch-thread"),
        ("task", "cairn://p/rb/99/1/builder/task/ghost"),
        ("db", "cairn://db?sql=SELEC 1"),
        ("thread db", "cairn://p/rb/t/nosuch-thread/db"),
        ("message", "cairn://p/rb/messages/999"),
        ("inference", "cairn://inference/profiles/no-such-profile"),
        ("usage", "cairn://models/usage?view=bogus"),
        ("node sub-resource", "cairn://p/rb/99/1/builder/chat"),
        ("routes", "cairn://routes/no-such-route"),
        ("responses", "cairn://responses/no-such-response"),
        ("services", "cairn://p/no-such-project/services"),
        ("symbols", "cairn://p/no-such-project/symbols/NoSuchSymbol"),
        ("events", "cairn://p/rb/events/999"),
        ("eras", "cairn://p/rb/1/1/builder/eras/999"),
        ("check requests", "cairn://p/rb/check-requests/999"),
        ("check results", "cairn://p/rb/check-results/main"),
        (
            "check observations",
            "cairn://p/rb/check-observations/invalid",
        ),
        ("rebase", "cairn://p/rb/99/1/builder/rebase"),
        ("skills", "cairn://skills/no-such-skill"),
        ("pages", "cairn://p/rb/1/1/builder/pages/missing"),
        ("external MCP", "cairn://mcp/no-such-server"),
        ("grants", "cairn://grants/no-such-grant"),
        ("operator requests", "cairn://requests/999"),
        ("rebuilds", "cairn://rebuilds/no-such-rebuild"),
        ("channels", "cairn://channels"),
        ("operator", "cairn://operator"),
        ("headlines", "cairn://p/no-such-project/headlines"),
        ("packs", "cairn://packs/no-such-pack"),
        (
            "client inbox",
            "cairn://models/clients/no-such-client/messages",
        ),
        ("notices", "cairn://p/no-such-project/notices"),
    ];
    for (family, uri) in failing {
        let (error, affordance) = failure_of(&orch, uri).await;
        let join = if uri.contains('?') { '&' } else { '?' };
        for projection in ["offset=5&limit=3", "grep=zzz", "grep=zzz&output_mode=count"] {
            let target = format!("{uri}{join}{projection}");
            let envelope = read_batch_envelope(&orch, serde_json::json!([target])).await;
            let text = &envelope.text;
            assert_eq!(
                envelope.segments[0].kind,
                SegmentKind::Error,
                "{family}: {target}\n{text}"
            );
            let at = text.find(&error).unwrap_or_else(|| {
                panic!("{family}: error not whole under {projection}:\n{error}\n---\n{text}")
            });
            let block = text[at..].find(&affordance).unwrap_or_else(|| {
                panic!("{family}: no affordance block after the error:\n{text}")
            });
            assert!(block > 0, "{family}: {text}");
            for paged in ["No matches", "past the end", "[lines", "0 matches"] {
                assert!(!text.contains(paged), "{family}: {projection}: {text}");
            }
        }
    }
}

#[tokio::test]
async fn a_failed_target_leaves_the_others_in_its_batch_unaffected() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://models/usage?view=bogus&grep=zzz", "cairn://help"]),
    )
    .await;

    assert_eq!(envelope.segments.len(), 2, "{}", envelope.text);
    assert_eq!(
        envelope.segments[0].kind,
        SegmentKind::Error,
        "{}",
        envelope.text
    );
    assert_ne!(
        envelope.segments[1].kind,
        SegmentKind::Error,
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("Unknown view 'bogus'"),
        "{}",
        envelope.text
    );
}

#[tokio::test]
async fn read_batch_bare_home_resolves_to_node_summary() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;

    let envelope =
        read_batch_envelope_for_run(&orch, serde_json::json!(["cairn:~"]), Some("run-rb")).await;

    assert!(
        envelope.text.contains("cairn://p/rb/1/1/builder/chat"),
        "{}",
        envelope.text
    );
    assert_eq!(envelope.segments[0].kind, SegmentKind::Resource);

    let filtered = read_batch_envelope_for_run(
        &orch,
        serde_json::json!([
            "cairn:~?grep=builder/chat",
            "cairn://p/rb/1/1/builder?grep=builder/chat"
        ]),
        Some("run-rb"),
    )
    .await;
    for segment in &filtered.segments {
        assert_eq!(segment.kind, SegmentKind::Grep, "{}", filtered.text);
        assert!(
            segment.match_count.is_some_and(|count| count > 0),
            "{}",
            filtered.text
        );
        assert!(segment.adjustments.is_empty(), "{}", filtered.text);
    }
    assert_eq!(
        filtered.segments[0].match_count,
        filtered.segments[1].match_count
    );
    assert!(
        filtered.text.contains("cairn://p/rb/1/1/builder/chat"),
        "{}",
        filtered.text
    );
    assert!(!filtered.text.contains("Adjusted:"), "{}", filtered.text);
    assert!(
        !filtered.text.contains("cairn://p/rb/1/1/builder/todos"),
        "{}",
        filtered.text
    );
}

#[tokio::test]
async fn read_batch_project_relative_targets_resolve_against_the_run_project() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;

    let envelope = read_batch_envelope_for_run(
        &orch,
        serde_json::json!(["cairn:@", "cairn:@/issues"]),
        Some("run-rb"),
    )
    .await;

    assert_eq!(envelope.segments.len(), 2, "{}", envelope.text);
    for segment in &envelope.segments {
        assert_eq!(segment.kind, SegmentKind::Resource, "{}", envelope.text);
    }
    assert!(envelope.text.contains("First"), "{}", envelope.text);
    let envelope = read_batch_envelope_for_run(
        &orch,
        serde_json::json!([
            "cairn:@/1/changed?grep=change-72 glob=*.txt",
            "cairn:@/1/changed?grep=change-72&glob=*.txt",
            "cairn:@/issues?grep=First&output_mode=files_with_matches head_limit=1"
        ]),
        Some("run-rb"),
    )
    .await;
    assert!(!envelope.text.contains("[error]"), "{}", envelope.text);
    assert_eq!(
        envelope.segments[0].match_count,
        Some(1),
        "{}",
        envelope.text
    );
    assert_eq!(
        envelope.segments[0].match_count,
        envelope.segments[1].match_count
    );
    assert!(!envelope.segments[0].adjustments.is_empty());
    assert_eq!(
        envelope.segments[2].match_count,
        Some(1),
        "{}",
        envelope.text
    );
}

async fn seed_eras(orch: &Orchestrator, count: i64) {
    for seq in 1..=count {
        let sql = format!(
            "INSERT INTO thread_eras (
                 job_id, seq, start_block, end_block, started_at, ended_at, summary,
                 summary_status, summary_model, minted_generation, created_at
             ) VALUES ('job-rb', {seq}, {seq}, {seq}, 10, 20, 'Era summary {seq}.', 'fallback', NULL, 1, 30)"
        );
        orch.db
            .local
            .write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    conn.execute(&sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn read_batch_self_paging_resource_pages_and_continues_in_records() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    seed_eras(&orch, 5).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/builder/eras?limit=2&offset=1"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.natural_unit, NaturalUnit::Record, "{}", envelope.text);
    assert!(
        envelope.text.contains("Era summary 4."),
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("Era summary 3."),
        "{}",
        envelope.text
    );
    assert!(
        !envelope.text.contains("Era summary 5."),
        "{}",
        envelope.text
    );
    assert!(
        envelope
            .text
            .contains("continue: cairn://p/RB/1/1/builder/eras?limit=2&offset=3]"),
        "{}",
        envelope.text
    );
}

#[tokio::test]
async fn grep_composes_with_a_self_paging_resources_offset() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    seed_eras(&orch, 5).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/builder/eras?offset=3&grep=Era summary"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep, "{}", envelope.text);
    assert_eq!(seg.match_count, Some(2), "{}", envelope.text);
    assert!(
        envelope.text.contains("Era summary 1."),
        "{}",
        envelope.text
    );
}

#[tokio::test]
async fn grep_over_issues_greps_full_filtered_set() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    for number in 1..=25 {
        let title = if number <= 5 { "RareNeedle" } else { "Common" };
        let sql = format!(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-rb-{number}', 'proj-rb', {number}, '{title}', 'active', 1, {number})"
        );
        orch.db
            .local
            .write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    conn.execute(&sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/issues?status=active&grep=RareNeedle"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep);
    assert_eq!(seg.match_count, Some(5), "{}", envelope.text);
}

#[tokio::test]
async fn grep_over_a_resource_body_marks_its_head_limit_window() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    exec(
        &orch,
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-rb-1', 'proj-rb', 1, 'First', 'active', 1, 1)",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
         VALUES ('exec-rb', 'recipe', 'issue-rb-1', 'proj-rb', 'running', 1, 1)",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
         VALUES ('job-rb', 'exec-rb', 'issue-rb-1', 'proj-rb', 'Planner', 'complete', 1, 1, 'planner', 'agent/planner')",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at)
         VALUES ('art-rb', 'job-rb', 'result', 1, '{\"content\":\"pad 1a\\nNEEDLE 1\\npad 1b\\npad 2a\\nNEEDLE 2\\npad 2b\\npad 3a\\nNEEDLE 3\\npad 3b\\npad 4a\\nNEEDLE 4\\npad 4b\\npad 5a\\nNEEDLE 5\\npad 5b\\npad 6a\\nNEEDLE 6\\npad 6b\\npad 7a\\nNEEDLE 7\\npad 7b\\npad 8a\\nNEEDLE 8\\npad 8b\"}', 1, 'result', 1, 1)",
    )
    .await;

    let capped = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/planner/result?grep=NEEDLE&-C=1&head_limit=3"]),
    )
    .await;
    let seg = &capped.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep);
    assert_eq!(seg.match_count, Some(8), "{}", capped.text);
    assert_eq!(seg.grep_shown, Some(3), "{}", capped.text);
    assert!(seg.truncated, "{}", capped.text);
    for index in 1..=3 {
        assert!(
            capped.text.contains(&format!("NEEDLE {index}")),
            "{}",
            capped.text
        );
    }
    assert!(!capped.text.contains("NEEDLE 4"), "{}", capped.text);
    assert!(
        capped
            .text
            .contains("[matches 1\u{2013}3 of 8 \u{2014} continue:"),
        "{}",
        capped.text
    );

    let complete = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/planner/result?grep=NEEDLE&-C=1"]),
    )
    .await;
    assert_eq!(complete.segments[0].match_count, Some(8));
    assert_eq!(complete.segments[0].grep_shown, None);
    assert!(complete.text.contains("NEEDLE 8"), "{}", complete.text);
}

#[tokio::test]
async fn grep_over_changed_composes_with_glob_pushdown() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/changed?glob=change-7?.txt&grep=0"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep);
    assert_eq!(seg.match_count, Some(1), "{}", envelope.text);
    assert!(envelope.text.contains("change-70.txt"), "{}", envelope.text);
    assert!(
        !envelope.text.contains("change-00.txt"),
        "{}",
        envelope.text
    );
}

fn git(repo: &std::path::Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=fixture",
            "-c",
            "user.email=fixture@example.com",
        ])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

async fn seed_wide_change(orch: &Orchestrator) {
    let repo = tempfile::tempdir().unwrap().keep();
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("README.md"), "fixture\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "base"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);
    cairn_core_base::diff::write_wide_diff_fixture(&repo);
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "tip"]);
    let tip = git(&repo, &["rev-parse", "HEAD"]);

    seed_home_run_at(orch, repo.to_str().unwrap()).await;
    exec(
        orch,
        format!(
            "INSERT INTO execution_history(execution_id, base_sha, tip_sha)
             VALUES ('exec-rb', '{base}', '{tip}')"
        ),
    )
    .await;
}

async fn seed_wide_pr_artifact(orch: &Orchestrator) {
    exec(
        orch,
        "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
         VALUES ('mr-wide', 'job-rb', 'proj-rb', 'issue-rb-1', 'Wide PR', 'agent/builder', 'main', 'open', 1, 2, 2)",
    )
    .await;
    exec(
        orch,
        "INSERT INTO artifacts(id, job_id, artifact_type, data, output_name, created_at, updated_at)
         VALUES ('art-wide', 'job-rb', 'create-pr', '{\"title\":\"Wide PR\",\"body\":\"Description\"}', 'create-pr', 1, 1)",
    )
    .await;
}

fn fixture_paths(text: &str) -> std::collections::BTreeSet<String> {
    regex::Regex::new(r"change-\d\d\.txt")
        .unwrap()
        .find_iter(text)
        .map(|found| found.as_str().to_string())
        .collect()
}

#[tokio::test]
async fn changed_and_the_node_diff_list_the_same_files() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;
    seed_wide_pr_artifact(&orch).await;
    exec(
        &orch,
        "INSERT INTO file_changes(id, job_id, file_path, status, additions, deletions, created_at)
         VALUES ('fc-log', 'job-rb', 'only/in-the-write-log.rs', 'modified', 1, 0, 1)",
    )
    .await;

    let changed = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/1/changed"])).await;
    assert!(
        changed.contains("The issue's net change at `cairn://p/rb/1/1/builder`"),
        "{changed}"
    );
    assert!(changed.contains("**73 files, +7101 -0**"), "{changed}");
    assert!(
        changed.contains("| change-36.txt | added | binary, 8 B |"),
        "{changed}"
    );
    assert!(!changed.contains("in-the-write-log"), "{changed}");

    let projected = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/rb/1/changed?output_mode=files_with_matches"]),
    )
    .await;
    let diff = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/1/1/builder/diff"])).await;

    let expected: std::collections::BTreeSet<String> = (0..73)
        .map(|index| format!("change-{index:02}.txt"))
        .collect();
    assert_eq!(fixture_paths(&changed), expected, "{changed}");
    assert_eq!(fixture_paths(&projected), expected, "{projected}");
    assert_eq!(fixture_paths(&diff), expected, "{diff}");
    assert!(diff.contains("**73 files, +7101 -0**"), "{diff}");
    assert!(
        diff.contains("| change-36.txt | added | binary, 8 B |"),
        "{diff}"
    );
    let artifact = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/rb/1/1/builder/create-pr"]),
    )
    .await;
    assert!(
        artifact.contains("### Files (73 changed, +7101 -0"),
        "{artifact}"
    );
    assert_eq!(fixture_paths(&artifact), expected, "{artifact}");
}

#[tokio::test]
async fn changed_follows_the_merge_request_to_its_presenting_job() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;
    exec(&orch, "UPDATE jobs SET branch = NULL WHERE id = 'job-rb'").await;
    exec(
        &orch,
        "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
         VALUES ('job-newer', 'exec-rb', 'issue-rb-1', 'proj-rb', 'Other', 'complete', 5, 5, 'other', 'agent/other')",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, parent_job_id, created_at)
         VALUES ('pr-run', 'exec-rb', 'pr', 'builtin:pr', 'issue-rb-1', 'proj-rb', 'complete', 'job-rb', 2)",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
         VALUES ('mr-rb', 'pr-run', 'proj-rb', 'issue-rb-1', 'PR', 'agent/other', 'main', 'open', 2, 2)",
    )
    .await;

    let changed = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/1/changed"])).await;
    assert!(
        changed.contains("The issue's net change at `cairn://p/rb/1/1/builder`: head"),
        "{changed}"
    );
    assert!(changed.contains("**73 files"), "{changed}");
}

#[tokio::test]
async fn whole_patch_grep_finds_the_last_files_line() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/rb/1/1/builder/diff?view=patch&grep=wide-diff-last-needle"]),
    )
    .await;
    assert_eq!(envelope.segments[0].kind, SegmentKind::Grep);
    assert_eq!(
        envelope.segments[0].match_count,
        Some(1),
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("+wide-diff-last-needle"),
        "{}",
        envelope.text
    );
}

#[tokio::test]
async fn following_the_patch_continuation_reaches_the_last_file() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;
    seed_wide_pr_artifact(&orch).await;

    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_mcp::dispatch::dispatch_tool;

    let mut target = "cairn://p/rb/1/1/builder/create-pr?diff=full".to_string();
    for page in 1..100 {
        let mut payload = serde_json::json!({ "paths": [target], "include_bodies": true });
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let request = McpCallbackRequest {
            tool: "read_batch".to_string(),
            payload,
            ..Default::default()
        };
        let content = dispatch_tool(&orch, &request).await.into_inner().content;
        let envelope: ReadBatchEnvelope =
            serde_json::from_str(&content).unwrap_or_else(|error| panic!("{error}: {content}"));
        let segment = &envelope.segments[0];
        let body = &envelope.bodies.as_ref().unwrap()[0];
        assert_ne!(segment.kind, SegmentKind::Error, "{target}: {body}");
        if body.contains("+wide-diff-last-needle") {
            assert!(page > 1, "the fixture patch must need more than one page");
            return;
        }
        target = segment
            .continuation
            .clone()
            .unwrap_or_else(|| panic!("page {page} has no continuation: {target}"));
    }
    panic!("the continuation never reached the last file");
}

#[tokio::test]
async fn grep_beside_offset_searches_the_window_and_an_unread_key_is_set_aside() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    exec(
        &orch,
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-rb-1', 'proj-rb', 1, 'First', 'active', 1, 1)",
    )
    .await;

    let text = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/RB/1?grep=First offset=0 limit=5"]),
    )
    .await;
    assert!(
        text.contains("Adjusted: `?offset` beside grep \u{2192} grep searched lines 1\u{2013}5")
            && text.contains("First")
            && !text.contains("does not combine"),
        "{text}"
    );

    let text = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/RB/issues?bogus=1&status=active"]),
    )
    .await;
    assert!(
        text.contains("Adjusted: `?bogus` `bogus` \u{2192} ignored (this resource reads status")
            && text.contains("First")
            && !text.contains("[error]"),
        "{text}"
    );
}

#[tokio::test]
async fn a_read_at_a_former_thread_address_is_read_at_the_current_one() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    let thread = cairn_core::threads::crud::create(
        &orch.db.local,
        cairn_core::models::CreateThread {
            project_id: "proj-rb".into(),
            name: Some("alpha".into()),
            jurisdiction: Some("Alias fixture".into()),
            definition: None,
            model: None,
            parent_thread_id: None,
        },
    )
    .await
    .unwrap();
    cairn_core::threads::crud::update(
        &orch.db.local,
        cairn_core::models::UpdateThread {
            id: thread.id,
            name: Some("beta".into()),
            jurisdiction: None,
            definition: None,
            status: None,
            model: None,
        },
    )
    .await
    .unwrap();

    let text = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/t/alpha"])).await;
    assert!(text.contains("=== cairn://p/rb/t/beta"), "{text}");
    assert!(
        text.contains("Adjusted: `target` `cairn://p/rb/t/alpha` \u{2192} `cairn://p/rb/t/beta`"),
        "{text}"
    );
    assert!(!text.contains("[error]"), "{text}");
}

#[tokio::test]
async fn a_legacy_web_search_teaches_the_new_address_and_keeps_its_redirect() {
    use cairn_core_base::storage::RowExt;
    use std::time::Duration;

    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    let db = &orch.db.local;
    let mut ready = false;
    for _ in 0..100 {
        read_batch_envelope_for_run(
            &orch,
            serde_json::json!(["cairn://search/web?q=rust"]),
            Some("run-rb"),
        )
        .await;
        ready = !db
            .query_all("SELECT id FROM search_reads LIMIT 1", (), |row| row.i64(0))
            .await
            .unwrap()
            .is_empty();
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ready, "the fixture did not reserve search IDs");

    let legacy = read_batch_envelope_for_run(
        &orch,
        serde_json::json!(["cairn://websearch?q=rust", "cairn://websearch"]),
        Some("run-rb"),
    )
    .await;
    let taught = |index: usize| legacy.segments[index].adjustments.first().unwrap();
    assert!(
        taught(0).contains(r#"search {"items":[{"query":"rust","scope":"web"}]}"#),
        "{}",
        taught(0)
    );
    assert!(taught(1).contains(r#""scope":"web""#), "{}", taught(1));
    assert_eq!(legacy.segments.len(), 2);
    assert!(legacy.text.contains("No web-search provider is configured"));
    assert!(legacy
        .text
        .contains("Web search needs the words to search for"));

    let mut redirected = Vec::new();
    for _ in 0..100 {
        redirected = db
            .query_all(
                "SELECT web, COALESCE(web_refusal, '') FROM search_reads
                 WHERE run_id = 'run-rb' AND redirected_from = 'websearch' ORDER BY web",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        if redirected.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        redirected,
        [
            ("failed".to_string(), String::new()),
            ("unconfigured".to_string(), String::new())
        ]
    );
}

async fn searched(
    orch: &Orchestrator,
    items: serde_json::Value,
) -> cairn_common::read::ReadBatchEnvelope {
    searched_from(orch, "run-rb", items).await
}

async fn searched_from(
    orch: &Orchestrator,
    run_id: &str,
    items: serde_json::Value,
) -> cairn_common::read::ReadBatchEnvelope {
    let mut request = agent_call("search", items);
    request.run_id = Some(run_id.to_string());
    let content = cairn_mcp::handlers::search_verb::handle_search(orch, &request).await;
    serde_json::from_str(&content).unwrap_or_else(|error| panic!("{error}: {content}"))
}

#[tokio::test]
async fn a_scoped_search_holds_only_its_scope_and_names_it() {
    use serde_json::json;

    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    for sql in [
        "UPDATE issues SET title = 'Quillword firstward' WHERE id = 'issue-rb-1'",
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-rb-2', 'proj-rb', 2, 'Quillword secondward', 'active', 1, 1)",
        "INSERT INTO threads(id, project_id, parent_thread_id, name, jurisdiction, created_at, updated_at)
         VALUES ('top-rb', 'proj-rb', NULL, 'harness', 'Quillword topward', 1, 1)",
        "INSERT INTO threads(id, project_id, parent_thread_id, name, jurisdiction, created_at, updated_at)
         VALUES ('child-rb', 'proj-rb', 'top-rb', 'refusals', 'Quillword childward', 1, 1)",
        "INSERT INTO jobs(id, project_id, thread_id, parent_job_id, node_name, status, created_at, updated_at, uri_segment)
         VALUES ('top-job', 'proj-rb', 'top-rb', NULL, 'Thread', 'running', 1, 1, 'thread'),
                ('child-job', 'proj-rb', 'child-rb', NULL, 'Thread', 'running', 1, 1, 'thread'),
                ('top-task', 'proj-rb', 'top-rb', 'top-job', 'Scan', 'running', 1, 1, 'scan'),
                ('child-task', 'proj-rb', 'child-rb', 'child-job', 'Scan', 'running', 1, 1, 'scan')",
        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at, start_mode)
         VALUES ('run-top', 'proj-rb', 'top-job', 'live', 1, 1, 'resume'),
                ('run-child', 'proj-rb', 'child-job', 'live', 1, 1, 'resume'),
                ('run-top-task', 'proj-rb', 'top-task', 'live', 1, 1, 'resume'),
                ('run-child-task', 'proj-rb', 'child-task', 'live', 1, 1, 'resume')",
    ] {
        exec(&orch, sql).await;
    }
    let index = orch.db.search_index();
    index.apply_pending(&orch.db.local).await.unwrap();

    let words = ["firstward", "secondward", "topward", "childward"];
    for (run, scope, place, held) in [
        ("run-rb", "here", "cairn://p/rb/1/1/builder", &words[..1]),
        ("run-top", "here", "cairn://p/rb/t/harness", &words[2..3]),
        (
            "run-child",
            "here",
            "cairn://p/rb/t/harness/refusals",
            &words[3..],
        ),
        (
            "run-top-task",
            "here",
            "cairn://p/rb/t/harness/task/scan",
            &words[2..3],
        ),
        (
            "run-child-task",
            "here",
            "cairn://p/rb/t/harness/refusals/task/scan",
            &words[3..],
        ),
        ("run-rb", "cairn://p/rb/2", "cairn://p/rb/2", &words[1..2]),
        (
            "run-rb",
            "cairn://p/rb/t/harness",
            "cairn://p/rb/t/harness",
            &words[2..3],
        ),
        (
            "run-rb",
            "cairn://p/rb/t/harness/refusals",
            "cairn://p/rb/t/harness/refusals",
            &words[3..],
        ),
        ("run-rb", "cairn://p/rb", "cairn://p/rb", &words[..]),
        ("run-top", "project", "cairn://p/rb", &words[..]),
    ] {
        let found = searched_from(
            &orch,
            run,
            json!({"items": [{"query": "Quillword", "scope": scope}]}),
        )
        .await;
        let text = &found.text;
        assert_eq!(found.segments[0].kind, SegmentKind::Resource, "{text}");
        assert!(
            text.contains(&format!("=== search \"Quillword\" in {place} [")),
            "{run} {scope}: {text}"
        );
        for word in words {
            assert_eq!(
                text.contains(word),
                held.contains(&word),
                "{run} {scope} {word}: {text}"
            );
        }
    }
}

fn agent_call(
    tool: &str,
    mut payload: serde_json::Value,
) -> cairn_core::internal::callback::types::McpCallbackRequest {
    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
    cairn_core::internal::callback::types::McpCallbackRequest {
        tool: tool.to_string(),
        run_id: Some("run-rb".to_string()),
        cwd: std::env::temp_dir().display().to_string(),
        payload,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_file_search_is_kept_and_paged_and_an_old_read_is_carried_out_as_one() {
    use cairn_core_base::storage::RowExt;
    use serde_json::json;

    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    let tree = tempfile::tempdir().unwrap();
    std::fs::write(tree.path().join("a.txt"), "needle one\nplain\nneedle two\n").unwrap();
    std::fs::write(tree.path().join("b.txt"), "needle three\n").unwrap();
    let root = tree.path().display().to_string();
    let call = json!({"items": [{
        "pattern": "needle", "path": root, "output_mode": "content", "limit": 2
    }]});

    let mut found = searched(&orch, call.clone()).await;
    for _ in 0..100 {
        if found.text.contains("Kept at cairn://searches/") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        found = searched(&orch, call.clone()).await;
    }
    let text = &found.text;
    assert!(
        text.contains("3 matches in 2 files; 2 of 3 matches shown"),
        "{text}"
    );
    assert!(text.contains("Every match. Kept at"), "{text}");
    assert!(text.contains(&format!("file:{root}/a.txt")), "{text}");
    assert!(text.contains("3:needle two"), "{text}");
    assert!(!text.contains("needle three"), "{text}");
    let next = found.segments[0].continuation.clone().unwrap();
    assert!(next.ends_with("?offset=2"), "{next}");

    let page = cairn_mcp::handlers::read::handle_read_batch(
        &orch,
        &agent_call("read_batch", json!({"paths": [next]})),
    )
    .await;
    let page: cairn_common::read::ReadBatchEnvelope = serde_json::from_str(&page).unwrap();
    assert!(
        page.text.contains(&format!("\nfile:{root}/b.txt\n1:")),
        "{}",
        page.text
    );
    assert!(!page.text.contains("a.txt"), "{}", page.text);
    assert!(page.text.contains("run afresh"), "{}", page.text);

    let read = |uri: String, run: Option<&str>| {
        let mut request = agent_call("read_batch", json!({"paths": [uri]}));
        request.run_id = run.map(str::to_string);
        let orch = &orch;
        async move {
            let page = cairn_mcp::handlers::read::handle_read_batch(orch, &request).await;
            serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(&page).unwrap()
        }
    };
    for mode in ["files_with_matches", "count"] {
        let files = searched(
            &orch,
            json!({"items": [{"pattern": "needle", "path": root, "output_mode": mode, "limit": 1}]}),
        )
        .await;
        let next = files.segments[0].continuation.clone().unwrap();
        assert!(next.ends_with("?offset=1"), "{next}");
        for reader in [Some("run-rb"), None] {
            let page = read(next.clone(), reader).await.text;
            assert!(page.contains("2 of 2 kept"), "{mode}: {page}");
            assert!(page.contains(&format!("\nfile:{root}/b.txt\n")), "{page}");
            assert!(!page.contains("a.txt"), "{page}");
        }
    }

    std::fs::write(tree.path().join("long.log"), "straw\n".repeat(10_050)).unwrap();
    let deep = searched(
        &orch,
        json!({"items": [{
            "pattern": "straw", "path": root, "output_mode": "content", "limit": 20, "offset": 10_000
        }]}),
    )
    .await;
    let next = deep.segments[0].continuation.clone().unwrap();
    assert!(next.ends_with("?offset=10020"), "{next}");
    let page = read(next, Some("run-rb")).await.text;
    assert!(
        page.contains(&format!("\nfile:{root}/long.log\n10021:\n")),
        "{page}"
    );
    assert!(page.contains("10001 to 10050 of 10050"), "{page}");

    let mixed = searched(
        &orch,
        json!({"items": [
            {"glob": "*.txt", "path": root}, {"scope": "web"}, {"pattern": "absent", "path": root}
        ]}),
    )
    .await;
    let kinds: Vec<_> = mixed.segments.iter().map(|segment| segment.kind).collect();
    assert_eq!(
        kinds,
        [SegmentKind::Resource, SegmentKind::Error, SegmentKind::Grep],
        "{}",
        mixed.text
    );
    assert!(mixed.text.contains("2 of 2 files") || mixed.text.contains("2 files"));

    std::fs::write(tree.path().join("c.ts"), "thread(one);\n").unwrap();
    let edges = searched(
        &orch,
        json!({"items": [
            {"ast": "thread($A)", "path": root},
            {"ast": "let a = 1; let b = 2;", "path": root},
            {"query": "zyzzyva"},
            {"query": "zyzzyva", "scope": "web"}
        ]}),
    )
    .await;
    let kinds: Vec<_> = edges.segments.iter().map(|segment| segment.kind).collect();
    assert_eq!(
        kinds,
        [
            SegmentKind::Grep,
            SegmentKind::Error,
            SegmentKind::Resource,
            SegmentKind::Error
        ],
        "{}",
        edges.text
    );
    assert!(
        edges.text.contains(&format!("file:{root}/c.ts")),
        "{}",
        edges.text
    );
    assert!(edges.text.contains("0 of 0 hits"), "{}", edges.text);
    assert!(
        edges.segments[2]
            .notes
            .iter()
            .any(|note| note.contains("Kept at cairn://searches/")),
        "{}",
        edges.text
    );
    assert!(
        edges.text.contains("Try scope \"workspace\""),
        "{}",
        edges.text
    );

    let old = cairn_mcp::handlers::read::handle_read_batch(
        &orch,
        &agent_call(
            "read_batch",
            json!({"paths": [format!("file:{root}?grep=needle&output_mode=content&head_limit=2")]}),
        ),
    )
    .await;
    let old: cairn_common::read::ReadBatchEnvelope = serde_json::from_str(&old).unwrap();
    let taught = &old.segments[0].adjustments[0];
    assert!(
        taught.contains("Next time call search {\"items\":[{")
            && taught.contains("\"pattern\":\"needle\""),
        "{taught}"
    );
    assert_eq!(old.segments[0].match_count, Some(3));
    assert_eq!(old.segments[0].grep_shown, Some(2));
    assert!(old.text.contains("3:needle two"), "{}", old.text);

    let mut rows = Vec::new();
    for _ in 0..100 {
        rows = orch
            .db
            .local
            .query_all(
                "SELECT DISTINCT carrier, mode, hits, stored, matched_files, \
                 COALESCE(redirected_from, '') FROM search_reads \
                 WHERE scope_kind = 'files' AND query = 'needle' AND hits = 3 ORDER BY carrier",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        (row.i64(2)?, row.i64(3)?, row.i64(4)?),
                        row.text(5)?,
                    ))
                },
            )
            .await
            .unwrap();
        if rows.len() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let row = |carrier: &str, from: &str| {
        (
            carrier.to_string(),
            "pattern".to_string(),
            (3, 3, 2),
            from.to_string(),
        )
    };
    assert_eq!(rows, [row("read", "directory_grep"), row("search", "")]);
}

#[tokio::test]
async fn an_exhaustive_search_shows_one_page_and_still_counts_everything() {
    use serde_json::json;

    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    let tree = tempfile::tempdir().unwrap();
    for file in 0..60 {
        std::fs::write(
            tree.path().join(format!("f{file:02}.ts")),
            "needle(1);\nneedle(2);\n",
        )
        .unwrap();
    }
    let root = tree.path().display().to_string();
    let mut kept = false;
    for _ in 0..100 {
        let probe = searched(&orch, json!({"items": [{"glob": "*.ts", "path": root}]})).await;
        kept = probe.text.contains("Kept at cairn://searches/");
        if kept {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(kept, "the fixture did not reserve search IDs");

    let matches = "120 matches in 60 files; 30 of 120 matches shown";
    for (item, header, next) in [
        (
            json!({"pattern": "needle", "output_mode": "content"}),
            matches,
            "?offset=30",
        ),
        (json!({"ast": "needle($A)"}), matches, "?offset=30"),
        (
            json!({"pattern": "needle"}),
            "60 files; 50 of 60 files shown",
            "?offset=50",
        ),
        (
            json!({"pattern": "needle", "output_mode": "count"}),
            "120 matches in 60 files; 50 of 60 files shown",
            "?offset=50",
        ),
        (json!({"glob": "*.ts"}), "50 of 60 files", "?offset=50"),
    ] {
        let mut item = item;
        item["path"] = json!(root);
        let found = searched(&orch, json!({"items": [item.clone()]})).await;
        assert!(found.text.contains(header), "{item}: {}", found.text);
        let continuation = found.segments[0].continuation.clone().unwrap();
        assert!(continuation.ends_with(next), "{item}: {continuation}");

        item["limit"] = json!(200);
        let whole = searched(&orch, json!({"items": [item.clone()]})).await;
        assert_eq!(
            whole.segments[0].continuation, None,
            "{item}: {}",
            whole.text
        );

        item.as_object_mut().unwrap().remove("limit");
        let mut code = agent_call("search", json!({}));
        code.payload = json!({"items": [item.clone()]});
        let code = cairn_mcp::handlers::search_verb::handle_search(&orch, &code).await;
        let code: cairn_common::read::ReadBatchEnvelope = serde_json::from_str(&code).unwrap();
        assert!(code.text.contains("f59.ts"), "{item}: {}", code.text);
    }

    let contents = searched(
        &orch,
        json!({"items": [{"glob": "*.ts", "path": root, "output_mode": "content"}]}),
    )
    .await;
    assert!(
        contents.text.contains(
            "Files 1–50 of 60 were selected; for more, search again with \"offset\": 50."
        ),
        "{}",
        contents.text
    );
}
