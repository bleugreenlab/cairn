use crate::common;
use crate::queued_direct_messages_fixtures::{callback_request, insert_dm_recipient};
use base64::Engine as _;
use cairn_common::delivery::{
    final_text_bytes, AGY_TOOL_RESULT_DELIVERY_BYTES, AGY_TOOL_RESULT_IMAGES,
    AGY_TOOL_RESULT_IMAGE_BYTES,
};
use cairn_common::read::{ImageBlock, ReadBatchEnvelope};
use cairn_core::internal::callback::dispatch_types::DispatchOutput;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_db::operator_deliveries::OperatorSource;
use cairn_db::turso::params;
use cairn_mcp::dispatch::dispatch_tool;

fn png(width: u32, height: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut encoder = png::Encoder::new(&mut bytes, width, height);
    encoder.set_color(png::ColorType::Rgb);
    encoder.set_depth(png::BitDepth::Eight);
    let mut state = width | 1;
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

fn decoded(image: &ImageBlock) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(&image.data)
        .unwrap()
}

async fn working_agent(provider: &str, model: &str) -> (tempfile::TempDir, Orchestrator) {
    let (temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "proj", "running").await;
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("session-1"),
        Some("job-1"),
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
        .register("run-1".to_string(), handle);
    (temp, orch)
}

async fn store(orch: &Orchestrator, bytes: &[u8]) -> String {
    let scope = cairn_core_base::attachments::AttachmentScope::new("proj-1", "proj");
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    cairn_core_base::attachments::store_image_base64(&orch.db.local, &scope, &encoded)
        .await
        .unwrap()
}

async fn steer(
    orch: &Orchestrator,
    id: &str,
    text: &str,
    attached: &[String],
    provenance: &str,
) -> String {
    let source = OperatorSource {
        text: text.to_string(),
        generated: attached
            .iter()
            .map(|uri| format!("![Pasted image]({uri})"))
            .collect::<Vec<_>>()
            .join("\n"),
        attachment_uris: attached.to_vec(),
        comment_ranges: None,
    };
    let content = source.compose();
    orch.db
        .local
        .execute(
            "INSERT INTO queued_messages(id, job_id, content, delivery, created_at,
                                         operator_author_provenance, operator_source_payload)
             VALUES (?1, 'job-1', ?2, 'steer', 5, ?3, ?4)",
            params![
                id,
                content.as_str(),
                provenance,
                serde_json::to_string(&source).unwrap()
            ],
        )
        .await
        .unwrap();
    content
}

async fn call(orch: &Orchestrator, tool: &str, payload: serde_json::Value) -> DispatchOutput {
    let mut request = callback_request(tool, Some("run-1"));
    request.payload = payload;
    cairn_common::protocol::stamp_callback_origin(
        &mut request.payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    dispatch_tool(orch, &request).await.into_inner()
}

async fn read(orch: &Orchestrator, paths: &[String]) -> (ReadBatchEnvelope, DispatchOutput) {
    let output = call(orch, "read_batch", serde_json::json!({ "paths": paths })).await;
    let envelope = serde_json::from_str(&output.content)
        .unwrap_or_else(|error| panic!("{error}: {}", output.content));
    (envelope, output)
}

fn help() -> Vec<String> {
    vec!["cairn://help".to_string()]
}

async fn recorded(orch: &Orchestrator, content: &str) -> i64 {
    use cairn_core_base::storage::RowExt;
    orch.db
        .local
        .query_one(
            "SELECT count(*) FROM events WHERE event_type = 'user'
               AND json_extract(data, '$.content') = ?1",
            params![content],
            |row| row.i64(0),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_picture_attached_to_a_mid_turn_message_arrives_with_it_on_every_provider() {
    let picture = png(300, 200);
    for (provider, model) in [
        ("claude", "opus"),
        ("codex", "gpt-5.5"),
        ("openrouter", "maker/model"),
        ("agy", "gemini-4-neon"),
    ] {
        let (_temp, orch) = working_agent(provider, model).await;
        let uri = store(&orch, &picture).await;
        let content = steer(
            &orch,
            "qm",
            "not like this",
            std::slice::from_ref(&uri),
            common::OPERATOR_PROVENANCE,
        )
        .await;

        let (_, output) = read(&orch, &help()).await;

        assert!(output.reminders[0].contains(&content), "{provider}");
        assert_eq!(output.reminder_images[0].uri.as_deref(), Some(uri.as_str()));
        if provider == "agy" {
            assert!(output.reminder_images.len() > 1, "an overview and parts");
            assert!(output.reminder_images.len() <= AGY_TOOL_RESULT_IMAGES);
            for image in &output.reminder_images {
                assert!(decoded(image).len() <= AGY_TOOL_RESULT_IMAGE_BYTES);
            }
            assert!(output.reminders[0].contains("Image 1 is all of it"));
        } else {
            assert_eq!(output.reminder_images.len(), 1, "{provider}");
            assert!(decoded(&output.reminder_images[0]) == picture, "{provider}");
        }
        assert_eq!(recorded(&orch, &content).await, 1, "{provider}");

        let (_, again) = read(&orch, &help()).await;
        assert!(again.reminder_images.is_empty(), "{provider}: sent once");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http_provider_receives_the_picture_beside_its_tool_result() {
    let (temp, orch) = working_agent("openrouter", "maker/model").await;
    let picture = png(60, 40);
    let uri = store(&orch, &picture).await;
    steer(&orch, "qm", "look", &[uri], common::OPERATOR_PROVENANCE).await;
    let cwd = temp.path().to_string_lossy().to_string();
    let images = tokio::task::spawn_blocking(move || {
        cairn_core::internal::backends::serve_provider_tool_call_for_test(
            &orch,
            (&cwd, "run-1", "session-1"),
            ("call-1", "read", r#"{"paths":["cairn://help"]}"#),
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(images.len(), 1);
    assert!(images[0].bytes == picture);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_address_that_is_only_quoted_sends_no_bytes() {
    let (_temp, orch) = working_agent("claude", "opus").await;
    let uri = store(&orch, &png(60, 40)).await;
    let quote = format!("they wrote ![shot]({uri})");
    steer(&orch, "qm-1", &quote, &[], common::OPERATOR_PROVENANCE).await;
    let unverified = r#"{"kind":"unverified"}"#;
    steer(&orch, "qm-2", "claims one", &[uri], unverified).await;

    let (_, output) = read(&orch, &help()).await;

    assert_eq!(output.reminders.len(), 2, "{:?}", output.reminders);
    assert!(output.reminders[0].contains(&quote));
    assert!(output.reminder_images.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_edited_message_keeps_the_pictures_still_in_its_text() {
    let (_temp, orch) = working_agent("claude", "opus").await;
    let kept = store(&orch, &png(60, 40)).await;
    let cut = store(&orch, &png(70, 40)).await;
    let both = [kept.clone(), cut];
    steer(&orch, "qm", "before", &both, common::OPERATOR_PROVENANCE).await;
    let edited = format!("after\n\n![Pasted image]({kept})");
    assert!(cairn_core::messages::queued::update_content(&orch.db.local, "qm", &edited).unwrap());

    let (_, output) = read(&orch, &help()).await;

    assert!(output.reminders[0].contains(&edited));
    let sent: Vec<_> = output
        .reminder_images
        .iter()
        .map(|image| image.uri.as_deref())
        .collect();
    assert_eq!(sent, [Some(kept.as_str())]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_picture_that_cannot_be_read_is_named_in_the_text() {
    let (_temp, orch) = working_agent("claude", "opus").await;
    let missing = "cairn://p/proj/images/999".to_string();
    let foreign = "cairn://p/other/1/images/1".to_string();
    steer(
        &orch,
        "qm",
        "look",
        &[missing.clone(), foreign.clone()],
        common::OPERATOR_PROVENANCE,
    )
    .await;

    let (_, output) = read(&orch, &help()).await;

    assert!(output.reminder_images.is_empty());
    let text = &output.reminders[0];
    assert!(text.contains("Not attached by Cairn"), "{text}");
    assert!(
        text.contains(&format!("{missing} could not be read")),
        "{text}"
    );
    assert!(
        text.contains(&format!("{foreign} belongs to another project")),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_text_only_model_is_told_it_was_not_shown_the_picture() {
    let (_temp, orch) = working_agent("openrouter", "maker/text").await;
    orch.seed_model_catalog_for_test(
        serde_json::from_value(serde_json::json!({
            "backend": "openrouter",
            "models": [{
                "id": "maker/text", "model": "maker/text", "displayName": "Text",
                "modalities": {"input": ["text"], "output": ["text"]},
            }],
            "options": [],
            "refreshedAt": 1,
            "error": null,
        }))
        .unwrap(),
    );
    let uri = store(&orch, &png(60, 40)).await;
    steer(
        &orch,
        "qm",
        "look",
        std::slice::from_ref(&uri),
        common::OPERATOR_PROVENANCE,
    )
    .await;

    let (_, output) = read(&orch, &help()).await;

    assert!(output.reminder_images.is_empty());
    assert!(
        output.reminders[0].contains(&format!("{uri} was not shown, because this model")),
        "{:?}",
        output.reminders
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn on_agy_the_tools_own_images_give_way_to_the_messages() {
    for in_a_cell in [false, true] {
        let (_temp, orch) = working_agent("agy", "gemini-4-neon").await;
        let mut own = Vec::new();
        for extra in 0..AGY_TOOL_RESULT_IMAGES as u32 {
            own.push(store(&orch, &png(200 + extra, 150)).await);
        }
        let pasted = store(&orch, &png(301, 200)).await;
        steer(
            &orch,
            "qm",
            "no, this",
            std::slice::from_ref(&pasted),
            common::OPERATOR_PROVENANCE,
        )
        .await;

        let (text, shown, output) = if in_a_cell {
            let shows: String = own.iter().map(|uri| format!("image({uri:?});")).collect();
            let output = call(&orch, "read_batch", serde_json::json!({ "js": shows })).await;
            let cell: cairn_common::js_call::CellEnvelope =
                serde_json::from_str(&output.content).unwrap();
            assert!(!cell.js_failed, "{}", cell.text);
            (cell.text, cell.images, output)
        } else {
            let (envelope, output) = read(&orch, &own).await;
            (envelope.text, envelope.images, output)
        };

        let sent = &output.reminder_images;
        assert_eq!(sent[0].uri.as_deref(), Some(pasted.as_str()));
        assert!(sent.len() <= AGY_TOOL_RESULT_IMAGES / 2, "{}", sent.len());
        assert!(shown.len() >= AGY_TOOL_RESULT_IMAGES / 2, "{}", shown.len());
        assert!(sent.len() + shown.len() <= AGY_TOOL_RESULT_IMAGES);
        assert!(text.contains("You have not seen"), "{text}");
        let bytes = final_text_bytes(&text, &shown, &output.reminders);
        assert!(bytes <= AGY_TOOL_RESULT_DELIVERY_BYTES, "{bytes}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn on_agy_pictures_beyond_the_room_are_named_as_unseen() {
    let (_temp, orch) = working_agent("agy", "gemini-4-neon").await;
    let mut pasted = Vec::new();
    for extra in 0..AGY_TOOL_RESULT_IMAGES as u32 + 2 {
        pasted.push(store(&orch, &png(200 + extra, 150)).await);
    }
    steer(&orch, "qm", "all", &pasted, common::OPERATOR_PROVENANCE).await;

    let (envelope, output) = read(&orch, &help()).await;

    assert_eq!(output.reminder_images.len(), AGY_TOOL_RESULT_IMAGES);
    let text = &output.reminders[0];
    assert_eq!(
        text.matches("You have not seen this image").count(),
        2,
        "{text}"
    );
    let bytes = final_text_bytes(&envelope.text, &envelope.images, &output.reminders);
    assert!(bytes <= AGY_TOOL_RESULT_DELIVERY_BYTES, "{bytes}");
}
