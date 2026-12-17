use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn assistant_call(id: &str, name: &str, input: Value) -> String {
    json!({
        "eventType": "assistant",
        "toolUses": [{ "id": id, "name": name, "input": input }]
    })
    .to_string()
}

pub fn assistant_read(id: &str, paths: &[&str]) -> String {
    assistant_call(id, "mcp__cairn__read", json!({ "paths": paths }))
}

// WHY: the a.txt and c.txt targets match the W1 commit the rewrite and reconstruct fixtures build,
// so the regenerated per-change diff reproduces git show W1.
pub fn assistant_write(id: &str) -> String {
    assistant_call(
        id,
        "mcp__cairn__write",
        json!({
            "changes": [
                { "target": "file:a.txt", "mode": "patch",
                  "payload": { "old_string": "alpha", "new_string": "HEAVYPAYLOADALPHA" } },
                { "target": "file:c.txt", "mode": "create",
                  "payload": { "content": "HEAVYPAYLOADNEWFILE\n" } }
            ],
            "commit_msg": "w"
        }),
    )
}

pub fn assistant_write_remainder(id: &str) -> String {
    assistant_call(
        id,
        "mcp__cairn__write",
        json!({
            "changes": [
                { "target": "file:a.txt", "mode": "patch" },
                { "target": "file:c.txt", "mode": "create" }
            ],
            "commit_msg": "w"
        }),
    )
}

// WHY: these targets match the W1 commit, as in assistant_write.
pub fn assistant_write_dup_tool_input(id: &str) -> String {
    let input = json!({
        "changes": [
            { "target": "file:a.txt", "mode": "patch",
              "payload": { "old_string": "alpha", "new_string": "HEAVYPAYLOADALPHA" } },
            { "target": "file:c.txt", "mode": "create",
              "payload": { "content": "HEAVYPAYLOADNEWFILE\n" } }
        ],
        "commit_msg": "w"
    });
    json!({
        "eventType": "assistant",
        "toolName": "mcp__cairn__write",
        "toolInput": input,
        "toolUses": [{ "id": id, "name": "mcp__cairn__write", "input": input }]
    })
    .to_string()
}

pub fn assistant_run(id: &str) -> String {
    assistant_call(
        id,
        "mcp__cairn__run",
        json!({ "commands": [{ "command": "git commit -am drift" }] }),
    )
}

pub fn assistant_tool(id: &str, name: &str, input: Value) -> String {
    assistant_call(id, name, input)
}

pub fn assistant_text(content: &str) -> String {
    json!({ "eventType": "assistant", "content": content }).to_string()
}

pub fn assistant_thinking(thinking: &str) -> String {
    json!({ "eventType": "assistant", "thinking": thinking }).to_string()
}

pub fn user_text(content: &str) -> String {
    json!({ "eventType": "user", "content": content }).to_string()
}

pub fn system_event(subtype: &str) -> String {
    json!({ "eventType": format!("system:{subtype}") }).to_string()
}

pub fn system_init_claude(session_id: &str, uuid: &str, cwd: &str, tools: &[&str]) -> String {
    // WHY: json! sorts keys (no preserve_order in this workspace), matching the recorder's raw; the
    // top level is built by hand because TranscriptEvent field order is not alphabetical.
    let raw = json!({
        "agents": ["general-purpose", "Explore", "Plan"],
        "apiKeySource": "none",
        "claude_code_version": "2.0.76",
        "cwd": cwd,
        "mcp_servers": [{ "name": "cairn", "status": "connected" }],
        "model": "claude-sonnet-4-5-20250929",
        "output_style": "default",
        "permissionMode": "default",
        "plugins": [{
            "name": "swift-lsp",
            "path": "/Users/x/.claude/plugins/cache/claude-plugins-official/swift-lsp/1.0.0"
        }],
        "session_id": session_id,
        "skills": ["frontend-design:frontend-design"],
        "slash_commands": ["compact", "context", "review"],
        "subtype": "init",
        "tools": tools,
        "type": "system",
        "uuid": uuid,
    });
    format!(
        concat!(
            "{{\"eventType\":\"system:init\",\"sessionId\":{},\"parentToolUseId\":null,",
            "\"content\":null,\"thinking\":null,\"toolName\":null,\"toolInput\":null,",
            "\"toolUses\":null,\"toolUseId\":null,\"toolResult\":null,\"isError\":false,",
            "\"raw\":{}}}"
        ),
        Value::String(session_id.to_string()),
        raw,
    )
}

pub fn system_init_codex(session_id: &str) -> String {
    format!(
        concat!(
            "{{\"eventType\":\"system:init\",\"sessionId\":{},\"parentToolUseId\":null,",
            "\"content\":\"Codex session started\",\"thinking\":null,\"toolName\":null,",
            "\"toolInput\":null,\"toolUses\":null,\"toolUseId\":null,\"toolResult\":null,",
            "\"isError\":false,\"raw\":null}}"
        ),
        Value::String(session_id.to_string()),
    )
}

pub fn system_prompt(segments: &[(&str, &str)]) -> (String, String) {
    let mut content = String::new();
    let mut seg_map = Vec::new();
    for (kind, text) in segments {
        let offset = content.len();
        content.push_str(text);
        seg_map.push(json!({ "kind": kind, "byteOffset": offset, "byteLen": text.len() }));
    }
    let data = json!({
        "eventType": "system:prompt",
        "content": content,
        "raw": {
            "backend": "claude",
            "bytes": content.len(),
            "hash": format!("{:x}", Sha256::digest(content.as_bytes())),
            "segments": seg_map,
        },
    })
    .to_string();
    (data, content)
}

pub fn tool_result(id: &str, result: &str) -> String {
    json!({
        "eventType": "tool_result",
        "toolUseId": id,
        "toolResult": result,
        "raw": {
            "type": "user",
            "message": { "role": "user" },
            "session_id": "sess-fixture",
            "tool_use_result": [{ "type": "text", "text": result }],
        },
    })
    .to_string()
}

fn change_report(sha: &str) -> String {
    json!({
        "applied": [
            { "index": 0, "target": "file:a.txt", "mode": "patch",
              "kind": "file", "summary": "patched a.txt" },
            { "index": 1, "target": "file:c.txt", "mode": "create",
              "kind": "file", "summary": "created c.txt" }
        ],
        "commit": { "status": "committed", "sha": sha, "prNumber": null, "message": null }
    })
    .to_string()
}

pub fn write_result(id: &str, sha: &str) -> String {
    tool_result(id, &change_report(sha))
}

// WHY: mirrors the writer's read_stub; reconstruction dispatches on toolInput.paths.
pub(crate) fn read_stub(id: &str, paths: &[&str]) -> String {
    json!({
        "eventType": "tool_result",
        "toolUseId": id,
        "toolName": "read",
        "toolInput": { "paths": paths },
        "toolResult": Value::Null,
    })
    .to_string()
}

pub fn render_targets(
    renderer: &dyn crate::storage::render::ArchivedFileRenderer,
    targets: &[(&str, &[u8])],
) -> String {
    let segments: Vec<cairn_common::read::ReadSegment> = targets
        .iter()
        .map(|(target, bytes)| {
            renderer
                .produce_archived_file_segment(
                    target,
                    bytes,
                    crate::storage::render::ReadComposition::Current,
                )
                .expect("produce archived file segment")
        })
        .collect();
    crate::storage::render::assemble(
        segments,
        crate::storage::render::ReadBudget::Context {
            byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
        },
        &crate::storage::render::ByteMeter,
    )
    .text
}

pub enum MixedSection<'a> {
    File(&'a str, &'a [u8]),
    Resource(&'a str, &'a str),
    PromotedImage(&'a str, &'a [u8], &'a str),
}

pub fn mixed_render_targets(
    renderer: &dyn crate::storage::render::ArchivedFileRenderer,
    sections: &[MixedSection],
) -> String {
    use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
    let segments: Vec<ReadSegment> = sections
        .iter()
        .map(|section| match section {
            MixedSection::File(target, bytes) => renderer
                .produce_archived_file_segment(
                    target,
                    bytes,
                    crate::storage::render::ReadComposition::Current,
                )
                .expect("produce archived file segment"),
            MixedSection::Resource(uri, body) => ReadSegment::text(
                *body,
                SegmentMeta::new(
                    *uri,
                    SegmentKind::Resource,
                    NaturalUnit::Line,
                    cairn_common::read::BodyFormat::Text,
                ),
            ),
            MixedSection::PromotedImage(target, bytes, uri) => {
                let mut segment = renderer
                    .produce_archived_file_segment(
                        target,
                        bytes,
                        crate::storage::render::ReadComposition::Current,
                    )
                    .expect("produce archived image segment");
                for image in &mut segment.images {
                    image.uri = Some(uri.to_string());
                }
                segment
            }
        })
        .collect();
    crate::storage::render::assemble(
        segments,
        crate::storage::render::ReadBudget::Context {
            byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
        },
        &crate::storage::render::ByteMeter,
    )
    .text
}

// WHY: mirrors the writer's hybrid_stub.
pub fn hybrid_read_stub(id: &str, paths: &[&str], indices: &[usize]) -> String {
    json!({
        "eventType": "tool_result",
        "toolUseId": id,
        "toolName": "read",
        "toolInput": { "paths": paths },
        "toolResult": Value::Null,
        "archived": "hybrid_read",
        "sections": indices,
    })
    .to_string()
}
