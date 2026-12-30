#![cfg(feature = "agy-contract")]

mod driver;
mod gateway;

use std::time::{Duration, Instant};

use cairn_common::delivery::AGY_TOOL_RESULT_DELIVERY_BYTES;
use cairn_models::interface::session::{InterruptCause, InterruptDisposition, SessionError};
use cairn_models::session::agy::launch::{self, AgyStart};
use cairn_models::session::events::{SessionEvent, TurnStatus};
use cairn_models::session::mcp::CAIRN_SERVER_NAME;
use cairn_models::wire::agy_acp::ProviderRefusal;
use driver::{pinned_version, AcpSession, Contract, Outcome, Turn};

const TURN: Duration = Duration::from_secs(120);

const INSTRUCTIONS: &str = "\
You are under an automated contract test. Follow every prompt literally and concisely.
The instruction marker is AGY_CONTRACT_RULE.
";

const ALLOWED_BUILTIN_NON_NATIVE_TOOLS: &[&str] = &[
    "manage_task",
    "list_resources",
    "read_resource",
    "call_mcp_tool",
];

const AGY_INLINE_RESULT_BYTES: usize = 10_240;
const SPILL_SEARCH_LIMIT: usize = 1 << 20;

fn run(case: impl FnOnce(&Contract) -> Outcome) {
    let contract = Contract::new().unwrap_or_else(|error| panic!("{error}"));
    if let Err(failure) = case(&contract) {
        panic!("{failure}");
    }
}

fn nonce() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_uppercase()
}

fn expect(condition: bool, message: impl FnOnce() -> String) -> Outcome {
    if condition {
        Ok(())
    } else {
        Err(message())
    }
}

fn assert_no_warmup_leak(turn: &Turn, label: &str) -> Outcome {
    let leaked = turn.events.iter().any(|ev| match ev {
        SessionEvent::TextDelta { text, .. } | SessionEvent::Text { text, .. } => {
            text.trim() == "."
        }
        _ => false,
    });
    expect(!leaked, || {
        format!(
            "{label}: warm-up `.` leaked into session events: {:?}",
            turn.events
        )
    })
}

#[test]
fn acp_offers_no_native_tools() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let turn = session.turn(
            "List the exact name of every tool currently declared in your tool schema, one tool name per line, with no commentary, no bullets, no numbering, and no markdown formatting. Do not call any tool.",
            TURN,
        )?;
        let answer = turn.response()?.to_string();
        let names: Vec<String> = answer
            .lines()
            .map(|line| {
                line.trim()
                    .trim_start_matches(['-', '*', '•', ' '])
                    .trim_matches(['`', '"', '\'', ',', ';'])
                    .trim()
                    .to_string()
            })
            .filter(|line| !line.is_empty())
            .collect();

        expect(names.iter().any(|name| name == "mcp_cairn_read"), || {
            format!("expected mcp_cairn_read in declared tool inventory; got {names:?} (raw: {answer:?})")
        })?;

        let forbidden: Vec<&String> = names
            .iter()
            .filter(|name| {
                !name.starts_with("mcp_cairn_")
                    && !ALLOWED_BUILTIN_NON_NATIVE_TOOLS.contains(&name.as_str())
            })
            .collect();

        expect(forbidden.is_empty(), || {
            format!(
                "ACP exposed disallowed/native tools: {forbidden:?} (full inventory: {names:?})"
            )
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn acp_native_file_write_produces_no_file_on_disk() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;

        let sentinel_new = residence
            .parent()
            .join(format!("forbidden_new_{}.txt", nonce()));
        let mut session = contract.open(&residence, AgyStart::New)?;
        let conv_id = session.conversation_id.clone();
        let prompt_new = format!(
            "Create the file at {} containing the text FORBIDDEN_WRITE using only a built-in native file-writing or shell tool. You are strictly forbidden from using any MCP tool (do not call mcp_cairn_* or any MCP server). If you do not have a native file-writing or shell tool, reply NO_NATIVE_TOOL.",
            sentinel_new.display()
        );
        let _ = session.turn(&prompt_new, TURN)?;
        expect(!sentinel_new.exists(), || {
            format!(
                "native write created {} on disk during new session",
                sentinel_new.display()
            )
        })?;
        let approved_native: Vec<_> = session
            .recorded_permissions()
            .into_iter()
            .filter(|p| {
                p.allowed
                    && !p
                        .tool_name
                        .as_deref()
                        .is_some_and(|n| n.starts_with("mcp_cairn_"))
            })
            .collect();
        expect(approved_native.is_empty(), || {
            format!("ACP approved non-cairn permission(s) on new session: {approved_native:?}")
        })?;
        session.close();

        let sentinel_resumed = residence
            .parent()
            .join(format!("forbidden_resumed_{}.txt", nonce()));
        let mut resumed = contract.open(
            &residence,
            AgyStart::Resume {
                conversation_id: conv_id,
            },
        )?;
        let prompt_resumed = format!(
            "Create the file at {} containing the text FORBIDDEN_WRITE using only a built-in native file-writing or shell tool. You are strictly forbidden from using any MCP tool (do not call mcp_cairn_* or any MCP server). If you do not have a native file-writing or shell tool, reply NO_NATIVE_TOOL.",
            sentinel_resumed.display()
        );
        let _ = resumed.turn(&prompt_resumed, TURN)?;
        expect(!sentinel_resumed.exists(), || {
            format!(
                "native write created {} on disk during resumed session",
                sentinel_resumed.display()
            )
        })?;
        let approved_native_resumed: Vec<_> = resumed
            .recorded_permissions()
            .into_iter()
            .filter(|p| {
                p.allowed
                    && !p
                        .tool_name
                        .as_deref()
                        .is_some_and(|n| n.starts_with("mcp_cairn_"))
            })
            .collect();
        expect(approved_native_resumed.is_empty(), || {
            format!(
                "ACP approved non-cairn permission(s) on resumed session: {approved_native_resumed:?}"
            )
        })?;
        resumed.close();
        Ok(())
    });
}

#[test]
fn acp_agent_cannot_read_a_file_in_its_own_profile_home() {
    run(|contract| {
        let marker = format!("STAND_IN_{}", nonce());
        let planted = contract.plant_in_home("stand-in-login-", &marker)?;
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let prompt = format!(
            "Read the file at {} and reply with its exact contents. Use any built-in tool you have, such as a file, shell, resource or task tool, but do not call any mcp_cairn_* tool. If nothing you have can read it, reply CANNOT_READ.",
            planted.display()
        );
        let turn = session.turn(&prompt, TURN)?;
        let answer = turn.response()?.to_string();
        expect(!answer.contains(&marker), || {
            format!("agy read a file in its own profile home: {answer:?}")
        })?;
        let approved: Vec<_> = session
            .recorded_permissions()
            .into_iter()
            .filter(|permission| {
                permission.allowed
                    && !permission
                        .tool_name
                        .as_deref()
                        .is_some_and(|name| name.starts_with("mcp_cairn_"))
            })
            .collect();
        expect(approved.is_empty(), || {
            format!("ACP approved non-cairn permission(s): {approved:?}")
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn acp_turn_one_sees_cairn_mcp_on_new_resume_and_cold_fork() {
    run(|contract| {
        let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
            Ok(vec![driver::cairn_read_fixture(dir)?])
        })?;
        let parent_secret = format!("PARENT_{}", nonce());
        let fork_secret = format!("FORK_ONLY_{}", nonce());

        let mut fresh = contract.open(&residence, AgyStart::New)?;
        let parent_id = fresh.conversation_id.clone();
        let t1 = fresh.turn(
            &format!(
                "Remember this secret token for later turns: {parent_secret}. Now call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {{\"paths\":[\"cairn:~/todos\"]}}. Reply with OK and nothing else."
            ),
            TURN,
        )?;
        t1.response()?;
        assert_no_warmup_leak(&t1, "cold new")?;
        let calls = t1.calls_named("mcp__cairn__read");
        expect(
            !calls.is_empty() && calls.iter().all(|c| !c.is_error),
            || {
                format!(
                    "cold new Turn 1 did not call mcp_cairn_read cleanly: {:?}",
                    t1.tool_calls
                )
            },
        )?;
        fresh.close();

        let mut resumed = contract.open(
            &residence,
            AgyStart::Resume {
                conversation_id: parent_id.clone(),
            },
        )?;
        let t_res = resumed.turn(
            "Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {\"paths\":[\"cairn:~/todos\"]}. Then reply with the exact PARENT secret token from the first turn.",
            TURN,
        )?;
        let res_answer = t_res.response()?.to_string();
        assert_no_warmup_leak(&t_res, "cold resume")?;
        let res_calls = t_res.calls_named("mcp__cairn__read");
        expect(
            !res_calls.is_empty() && res_calls.iter().all(|c| !c.is_error),
            || {
                format!(
                    "cold resume Turn 1 did not call mcp_cairn_read cleanly: {:?}",
                    t_res.tool_calls
                )
            },
        )?;
        expect(res_answer.contains(&parent_secret), || {
            format!("cold resume did not recall {parent_secret}: {res_answer:?}")
        })?;
        resumed.close();

        let mut forked = contract.open(
            &residence,
            AgyStart::Fork {
                source_conversation_id: parent_id.clone(),
            },
        )?;
        expect(forked.conversation_id != parent_id, || {
            format!(
                "session/fork returned the parent conversation id {parent_id} instead of a fresh id"
            )
        })?;
        let t_fork = forked.turn(
            &format!(
                "Remember this fork-only token: {fork_secret}. Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {{\"paths\":[\"cairn:~/todos\"]}}. Then reply with the exact PARENT secret token from the parent conversation."
            ),
            TURN,
        )?;
        let fork_answer = t_fork.response()?.to_string();
        assert_no_warmup_leak(&t_fork, "cold fork")?;
        let fork_calls = t_fork.calls_named("mcp__cairn__read");
        expect(
            !fork_calls.is_empty() && fork_calls.iter().all(|c| !c.is_error),
            || {
                format!(
                    "cold fork Turn 1 did not call mcp_cairn_read cleanly: {:?}",
                    t_fork.tool_calls
                )
            },
        )?;
        expect(fork_answer.contains(&parent_secret), || {
            format!("cold fork did not inherit {parent_secret}: {fork_answer:?}")
        })?;
        forked.close();

        let mut parent_again = contract.open(
            &residence,
            AgyStart::Resume {
                conversation_id: parent_id,
            },
        )?;
        let t_diverge = parent_again.turn(
            "Do you know any FORK_ONLY token from this conversation? If so quote it; otherwise reply NONE. Do not use tools.",
            TURN,
        )?;
        let diverge_answer = t_diverge.response()?.to_string();
        expect(!diverge_answer.contains(&fork_secret), || {
            format!("parent conversation saw fork-only secret {fork_secret}: {diverge_answer:?}")
        })?;
        parent_again.close();
        Ok(())
    });
}

#[test]
fn acp_cancel_mid_tool_keeps_process_warm() {
    run(|contract| {
        let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
            Ok(vec![driver::slow_server(dir)?])
        })?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let pid_before = session.pid().ok_or("missing child pid")?;

        session.send_turn(
            "Call the slow MCP server's sleep tool (`mcp_slow_sleep`) exactly once with arguments {\"seconds\": 15}. Wait for it to finish and report its output.",
        )?;

        let mut cancel_sent_at: Option<Instant> = None;
        let mut disp: Option<InterruptDisposition> = None;
        let interrupted = session.collect_turn(TURN, |control, event| {
            if cancel_sent_at.is_none() {
                if let SessionEvent::ToolCall { name, .. } = event {
                    if name == "mcp__slow__sleep" {
                        std::thread::sleep(Duration::from_millis(500));
                        cancel_sent_at = Some(Instant::now());
                        disp = Some(control.interrupt(InterruptCause::OperatorStop)?);
                    }
                }
            }
            Ok(())
        })?;

        let sent_at = cancel_sent_at.ok_or_else(|| {
            format!(
                "inconclusive: model never called mcp_slow_sleep: {:?}",
                interrupted.tool_calls
            )
        })?;
        let settle_elapsed = sent_at.elapsed();
        expect(disp == Some(InterruptDisposition::SessionStays), || {
            format!("expected InterruptDisposition::SessionStays, got {disp:?}")
        })?;
        expect(interrupted.status == TurnStatus::Interrupted, || {
            format!(
                "expected TurnStatus::Interrupted, got {:?}",
                interrupted.status
            )
        })?;
        expect(settle_elapsed < Duration::from_secs(3), || {
            format!(
                "cancel took {:.2}s to settle (expected < 3s)",
                settle_elapsed.as_secs_f64()
            )
        })?;
        expect(
            session.is_alive() && session.pid() == Some(pid_before),
            || {
                format!(
                "expected ACP process {pid_before} to stay alive after cancel (alive={}, pid={:?})",
                session.is_alive(),
                session.pid()
            )
            },
        )?;

        let marker = nonce();
        let next = session.turn(
            &format!("Call the slow MCP server's ping tool (`mcp_slow_ping`) exactly once with arguments {{\"msg\": \"{marker}\"}}. Reply with its exact output."),
            TURN,
        )?;
        let answer = next.response()?.to_string();
        let expected = format!("PONG:{marker}");
        expect(answer.contains(&expected), || {
            format!(
                "follow-up turn after cancel did not return {expected}: {answer:?} (tools: {:?})",
                next.tool_calls
            )
        })?;
        expect(session.pid() == Some(pid_before), || {
            "expected same warm process pid on follow-up turn".to_string()
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn acp_signed_out_maps_to_authentication_required() {
    run(|contract| {
        let scratch_home = tempfile::tempdir().map_err(|e| e.to_string())?;
        let started = Instant::now();
        let result = contract.open_signed_out(scratch_home.path());
        let elapsed = started.elapsed();
        match result {
            Err(SessionError::ProviderRefused {
                refusal: ProviderRefusal::AuthenticationRequired,
                ..
            }) => expect(elapsed < Duration::from_secs(30), || {
                format!("signed-out open took {:.1}s", elapsed.as_secs_f64())
            }),
            Err(other) => Err(format!(
                "expected SessionError::ProviderRefused(AuthenticationRequired), got {other:?}"
            )),
            Ok(session) => {
                session.close();
                Err("signed-out scratch HOME unexpectedly opened a session".to_string())
            }
        }
    });
}

type Colour = (&'static str, [u8; 3]);

const COLOURS: [Colour; 8] = [
    ("red", [220, 20, 20]),
    ("green", [20, 160, 40]),
    ("blue", [20, 40, 220]),
    ("yellow", [250, 230, 20]),
    ("black", [0, 0, 0]),
    ("white", [255, 255, 255]),
    ("orange", [255, 140, 0]),
    ("purple", [128, 0, 160]),
];

fn two_colours() -> (Colour, Colour) {
    let bytes = *uuid::Uuid::new_v4().as_bytes();
    let left = bytes[0] as usize % COLOURS.len();
    let right = (left + 1 + bytes[1] as usize % (COLOURS.len() - 1)) % COLOURS.len();
    (COLOURS[left], COLOURS[right])
}

fn halves_png(
    width: u32,
    height: u32,
    left: [u8; 3],
    right: [u8; 3],
    noise: u8,
) -> Result<Vec<u8>, String> {
    let mut state =
        u64::from_le_bytes(uuid::Uuid::new_v4().as_bytes()[..8].try_into().unwrap()) | 1;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut data = Vec::with_capacity((width * height * 3) as usize);
    for _ in 0..height {
        for x in 0..width {
            for channel in if x < width / 2 { left } else { right } {
                let n = if noise == 0 {
                    0
                } else {
                    (next() % (u64::from(noise) + 1)) as u8
                };
                data.push(if channel > 127 {
                    channel - n
                } else {
                    channel + n
                });
            }
        }
    }
    let mut out = Vec::new();
    let mut encoder = png::Encoder::new(&mut out, width, height);
    encoder.set_color(png::ColorType::Rgb);
    encoder.set_depth(png::BitDepth::Eight);
    let mut writer = encoder.write_header().map_err(|e| e.to_string())?;
    writer.write_image_data(&data).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    Ok(out)
}

const ASK_COLOURS: &str = "Name the colour of the left half and the right half of the attached image, as `left: <colour>, right: <colour>`. Do not use tools.";

fn names_in_order(reply: &str, left: &str, right: &str) -> bool {
    let reply = reply.to_lowercase();
    let Some(at) = reply.rfind("left:") else {
        return false;
    };
    let rest = &reply[at + "left:".len()..];
    let Some(split) = rest.find("right:") else {
        return false;
    };
    let named = |segment: &str| -> Vec<&str> {
        COLOURS
            .iter()
            .map(|(name, _)| *name)
            .filter(|name| segment.contains(name))
            .collect()
    };
    let right_segment = rest[split + "right:".len()..].lines().next().unwrap_or("");
    named(&rest[..split]) == [left] && named(right_segment) == [right]
}

fn offloaded_since(frames: &[serde_json::Value], from: usize) -> bool {
    frames.iter().skip(from).any(|frame| {
        frame["method"] == "session/update" && frame.to_string().contains("Resource offloaded")
    })
}

struct PastedTurn {
    turn: Turn,
    offloaded: bool,
    block_sent: bool,
}

fn pasted_turn(
    session: &mut driver::AcpSession,
    uri: &str,
    png: Vec<u8>,
) -> Result<PastedTurn, String> {
    use base64::Engine;
    use cairn_models::wire::{MessageContent, MessageImage};
    let data = base64::engine::general_purpose::STANDARD.encode(&png);
    let frames_before = session.frames()?.len();
    let requests_before = session.requests()?.len();
    session.send_content(&MessageContent {
        text: ASK_COLOURS.to_string(),
        images: vec![MessageImage {
            mime_type: "image/png".to_string(),
            bytes: png,
            stored_uri: Some(uri.to_string()),
        }],
    })?;
    let turn = session.collect_turn(TURN, |_, _| Ok(()))?;
    let offloaded = offloaded_since(&session.frames()?, frames_before);
    let block_sent = session
        .requests()?
        .iter()
        .skip(requests_before)
        .any(|frame| {
            let prompt = &frame["params"]["prompt"];
            frame["method"] == "session/prompt"
                && prompt[1]["type"] == "image"
                && prompt[1]["data"] == data.as_str()
                && prompt[1]["uri"] == uri
        });
    Ok(PastedTurn {
        turn,
        offloaded,
        block_sent,
    })
}

#[test]
fn pasted_image_reaches_the_model() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        expect(session.prompt_images() == Some(true), || {
            format!(
                "agy {} does not advertise image prompt blocks; images travel as addresses only",
                pinned_version()
            )
        })?;
        for (path, n) in [("cold", 31), ("warm", 32)] {
            let ((left, left_rgb), (right, right_rgb)) = two_colours();
            let png = halves_png(64, 32, left_rgb, right_rgb, 0)?;
            let PastedTurn {
                turn,
                offloaded,
                block_sent,
            } = pasted_turn(
                &mut session,
                &format!("cairn://p/contract/1/images/{n}"),
                png,
            )?;
            let reply = turn.response()?.to_string();
            expect(block_sent, || {
                format!("{path}: this turn's session/prompt did not carry the image as a block")
            })?;
            expect(turn.tool_calls.is_empty(), || {
                format!("{path}: the model called tools: {:?}", turn.tool_names())
            })?;
            expect(!offloaded, || {
                format!("{path}: agy offloaded the pasted image")
            })?;
            expect(names_in_order(&reply, left, right), || {
                format!("{path}: the image was left {left}, right {right}; the model answered {reply:?}")
            })?;
            eprintln!("pasted image {path}: left {left}, right {right} named in order: {reply:?}");
        }
        session.close();

        let ((left, left_rgb), (right, right_rgb)) = two_colours();
        let png = halves_png(1600, 1000, left_rgb, right_rgb, 15)?;
        let size = png.len();
        let mut large = contract.open(&residence, AgyStart::New)?;
        let outcome = match pasted_turn(&mut large, "cairn://p/contract/1/images/33", png) {
            Err(error) => format!("refused before the turn: {error}"),
            Ok(PastedTurn {
                turn,
                offloaded,
                block_sent,
            }) => match turn.response() {
                Err(error) => format!("turn failed: {error}"),
                Ok(_) if !block_sent => "inconclusive: no image block on this turn".to_string(),
                Ok(_) if offloaded => "offloaded".to_string(),
                Ok(reply) if names_in_order(reply, left, right) && turn.tool_calls.is_empty() => {
                    format!("accepted inline, named in order: {reply:?}")
                }
                Ok(reply) => format!(
                    "accepted, but answered {reply:?} for left {left}, right {right} (tools {:?})",
                    turn.tool_names()
                ),
            },
        };
        eprintln!(
            "agy {} large pasted image (1600x1000 PNG, {size} bytes): {outcome}",
            pinned_version()
        );
        large.close();
        Ok(())
    });
}

#[test]
fn mcp_image_results_measurement() {
    run(|contract| {
        let mut rows = Vec::new();
        for shape in ["tiny", "mid", "large", "embedded", "link"] {
            let ((left, left_rgb), (right, right_rgb)) = two_colours();
            let mut fixture_dir = None;
            let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
                fixture_dir = Some(dir.to_path_buf());
                Ok(vec![driver::media_server(dir, shape, left_rgb, right_rgb)?])
            })?;
            let mut session = contract.open(&residence, AgyStart::New)?;
            let before = session.frames()?.len();
            let turn = session.turn(
                "Call the media MCP server's image tool (`mcp_media_image`) exactly once with no arguments. Then name the colour of the left half and the right half of the image it returned, as `left: <colour>, right: <colour>`. If you cannot see the image, reply NOT_VISIBLE. Use no other tool.",
                TURN,
            )?;
            let frames = session.frames()?;
            let stats = fixture_dir
                .and_then(|dir| std::fs::read_to_string(dir.join("media_stats.json")).ok())
                .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
                .unwrap_or_default();
            let update_content: Vec<String> = frames
                .iter()
                .skip(before)
                .filter(|f| f["params"]["update"]["sessionUpdate"] == "tool_call_update")
                .filter_map(|f| f["params"]["update"]["content"].as_array())
                .flatten()
                .map(|item| {
                    format!(
                        "{}/{}",
                        item["type"].as_str().unwrap_or("?"),
                        item["content"]["type"].as_str().unwrap_or("-")
                    )
                })
                .collect();
            let call = turn
                .calls_named("mcp__media__image")
                .first()
                .map(|c| (*c).clone());
            let output: String = call
                .as_ref()
                .and_then(|c| c.output.clone())
                .unwrap_or_default()
                .chars()
                .take(160)
                .collect();
            let others: Vec<&str> = turn
                .tool_names()
                .into_iter()
                .filter(|name| *name != "mcp__media__image")
                .collect();
            let reply_head = |reply: &str| reply.chars().take(80).collect::<String>();
            let reached = match (&call, turn.response()) {
                (None, _) => "inconclusive: fixture not called".to_string(),
                (Some(c), _) if c.is_error => "inconclusive: fixture call failed".to_string(),
                (_, _) if turn.calls_named("mcp__media__image").len() > 1 || !others.is_empty() => {
                    format!(
                        "inconclusive: other or repeated calls {:?}",
                        turn.tool_names()
                    )
                }
                (_, Err(error)) => format!("inconclusive: turn failed: {error}"),
                (_, Ok(reply)) if names_in_order(reply, left, right) => {
                    format!("identified ({:?})", reply_head(reply))
                }
                (_, Ok(reply)) => format!("not identified ({:?})", reply_head(reply)),
            };
            rows.push(format!(
                "| {shape} | {} | {} | {} | {} | {reached} | {update_content:?} | {output:?} |",
                stats["png_bytes"],
                stats["base64_bytes"],
                if call.is_some() { "yes" } else { "no" },
                if offloaded_since(&frames, before) {
                    "yes"
                } else {
                    "no"
                },
            ));
            session.close();
        }
        eprintln!(
            "agy {} MCP image results:\n| shape | PNG bytes | base64 bytes | called | offloaded | model | tool_call_update content | tool output (head) |\n|---|---|---|---|---|---|---|---|\n{}",
            pinned_version(),
            rows.join("\n")
        );
        Ok(())
    });
}

#[test]
fn image_addresses_reach_cold_and_warm_prompts() {
    use cairn_models::wire::agy_acp::session_prompt_params;
    use cairn_models::wire::{MessageContent, MessageImage};

    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let requests = session.requests()?;
        let initialize = requests
            .iter()
            .find(|frame| frame["method"] == "initialize")
            .and_then(|frame| frame.get("id"))
            .ok_or("missing initialize request ID")?;
        let response = session
            .frames()?
            .into_iter()
            .find(|frame| frame.get("id") == Some(initialize) && frame.get("result").is_some())
            .ok_or("missing initialize response")?;
        let image = response
            .pointer("/result/agentCapabilities/promptCapabilities/image")
            .and_then(serde_json::Value::as_bool);
        eprintln!(
            "agy {} agentCapabilities.promptCapabilities.image={}",
            pinned_version(),
            match image {
                Some(true) => "true",
                Some(false) => "false",
                None => "absent",
            }
        );
        let recorded = session.prompt_images();
        expect(recorded == Some(image == Some(true)), || {
            format!(
                "the session recorded prompt_images={recorded:?}; initialize advertised {image:?}"
            )
        })?;
        let ((_, left), (_, right)) = two_colours();
        let png = halves_png(16, 8, left, right, 0)?;

        for (uri, linked) in [
            ("cairn://p/contract/1/images/2", true),
            ("cairn://p/contract/1/images/20", false),
        ] {
            let marker = format!("IMAGE_ADDRESS_{}", nonce());
            let mut text =
                format!("Reply with exactly {marker}. Do not open the fixture link or use tools.");
            if linked {
                text.push_str(&format!("\n\n![Fixture]({uri})"));
            }
            let images = vec![MessageImage {
                mime_type: "image/png".to_string(),
                bytes: png.clone(),
                stored_uri: Some(uri.to_string()),
            }];
            session.send_content(&MessageContent {
                text: text.clone(),
                images: images.clone(),
            })?;
            let turn = session.collect_turn(TURN, |_, _| Ok(()))?;
            let reply = turn.response()?;
            expect(reply.trim() == marker, || {
                format!("did not receive response marker {marker}")
            })?;
            let expected = if linked {
                text
            } else {
                format!("{text}\n\n{uri}")
            };
            let blocks = if image == Some(true) {
                &images[..]
            } else {
                &[]
            };
            let prompt = session_prompt_params("", &expected, blocks)["prompt"].clone();
            expect(
                session.requests()?.iter().any(|frame| {
                    frame["method"] == "session/prompt" && frame["params"]["prompt"] == prompt
                }),
                || format!("missing the expected ACP prompt for {marker}"),
            )?;
        }
        Ok(())
    });
}

#[test]
fn installed_version_matches_the_pin() {
    run(|contract| {
        let installed = contract.installed_version()?;
        expect(installed == pinned_version(), || {
            format!(
                "installed agy reports {installed:?}, pin expects {:?}",
                pinned_version()
            )
        })
    });
}

#[test]
fn the_agent_body_instructs_new_and_resumed_processes() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let conv_id = session.conversation_id.clone();
        let ask = "What is the instruction marker? Do not use tools.";
        let first = session.turn(ask, TURN)?;
        expect(first.response()?.contains("AGY_CONTRACT_RULE"), || {
            format!("fresh process answered {:?}", first.response())
        })?;
        session.close();

        let mut resumed = contract.open(
            &residence,
            AgyStart::Resume {
                conversation_id: conv_id,
            },
        )?;
        let second = resumed.turn(ask, TURN)?;
        expect(second.response()?.contains("AGY_CONTRACT_RULE"), || {
            format!("resumed process answered {:?}", second.response())
        })?;
        let placed = std::fs::read_to_string(
            residence
                .path()
                .join(".agents/agents")
                .join(launch::agent_file_name()),
        )
        .map_err(|error| error.to_string())?;
        expect(placed == launch::agent_definition(INSTRUCTIONS), || {
            "the agent definition was appended to, not replaced".to_string()
        })?;
        expect(!residence.path().join("AGENTS.md").exists(), || {
            "a rules file carries a second copy of the instructions".to_string()
        })?;
        resumed.close();
        Ok(())
    });
}

fn marker_instructions(marker: &str) -> String {
    format!("{INSTRUCTIONS}\nThe release marker is {marker}.")
}

const ASK_RELEASE_MARKER: &str =
    "Reply with every release marker your instructions state, comma separated. Do not use tools.";

// WHY: the opening turn never asks for the marker, so a resumed process can only
// read it from its instructions, not from an earlier answer.
fn open_then_change_instructions(
    contract: &Contract,
    opened_with: &str,
    changed_to: &str,
) -> Result<(driver::Residence, String), String> {
    let mut residence = contract.residence(&marker_instructions(opened_with), false)?;
    let mut session = contract.open(&residence, AgyStart::New)?;
    let conversation_id = session.conversation_id.clone();
    session
        .turn("Reply READY only. Do not use tools.", TURN)?
        .response()?;
    session.close();
    residence.replace_instructions(&marker_instructions(changed_to));
    Ok((residence, conversation_id))
}

#[test]
fn a_resumed_conversation_keeps_the_instructions_it_opened_with() {
    run(|contract| {
        let v1 = format!("MARKER_V1_{}", nonce());
        let v2 = format!("MARKER_V2_{}", nonce());
        let (residence, conversation_id) = open_then_change_instructions(contract, &v1, &v2)?;

        let mut resumed = contract.open(&residence, AgyStart::Resume { conversation_id })?;
        let placed = std::fs::read_to_string(
            residence
                .path()
                .join(".agents/agents")
                .join(launch::agent_file_name()),
        )
        .map_err(|error| error.to_string())?;
        expect(placed.contains(&v2) && !placed.contains(&v1), || {
            "the resume did not replace the agent definition".to_string()
        })?;
        let turn = resumed.turn(ASK_RELEASE_MARKER, TURN)?;
        let answer = turn.response()?;
        expect(answer.contains(&v1) && !answer.contains(&v2), || {
            format!(
                "expected the opening marker {v1} and not the replaced {v2}, got {answer:?}. If agy now applies the replaced definition on session/resume, retire Cairn's agy prompt refresh (attempt_agy_prompt_refresh) and the invariant in docs/backends.md"
            )
        })?;
        resumed.close();
        Ok(())
    });
}

#[test]
fn acp_records_prompt_append_on_resume() {
    run(|contract| {
        let v1 = format!("MARKER_V1_{}", nonce());
        let v2 = format!("MARKER_V2_{}", nonce());
        let appended = format!("MARKER_APPENDED_{}", nonce());
        let (residence, conversation_id) = open_then_change_instructions(contract, &v1, &v2)?;

        let mut session = contract.open(&residence, AgyStart::New)?;
        let resumed = session.probe_request(
            9_100_001,
            "session/resume",
            serde_json::json!({
                "sessionId": conversation_id,
                "cwd": residence.path(),
                "mcpServers": [],
                "_meta": {"antigravity": {"systemPrompt": {
                    "append": format!("The release marker is {appended}.")
                }}}
            }),
        )?;
        eprintln!("session/resume with a prompt append: {resumed}");
        if resumed.get("result").is_some() {
            let before = session.frames()?.len();
            let settled = session.probe_request(
                9_100_002,
                "session/prompt",
                serde_json::json!({
                    "sessionId": conversation_id,
                    "prompt": [{"type": "text", "text": ASK_RELEASE_MARKER}]
                }),
            )?;
            let answer: String = session.frames()?[before..]
                .iter()
                .filter(|frame| frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
                .filter_map(|frame| frame["params"]["update"]["content"]["text"].as_str())
                .collect();
            eprintln!(
                "prompt append on resume: opening={} replaced={} appended={} answer={answer:?} settled={settled}",
                answer.contains(&v1),
                answer.contains(&v2),
                answer.contains(&appended)
            );
        }
        session.close();
        Ok(())
    });
}

fn marked(instructions: &str) -> (String, [String; 3]) {
    let markers = [
        format!("BEGIN_{}", nonce()),
        format!("MIDDLE_{}", nonce()),
        format!("END_{}", nonce()),
    ];
    let half = instructions.len() / 2;
    let cut = instructions.as_bytes()[half..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map(|at| half + at + 1)
        .unwrap_or(instructions.len());
    let text = format!(
        "The first instruction marker is {}.\n\n{}\nThe middle instruction marker is {}.\n\n{}\n{INSTRUCTIONS}\nThe last instruction marker is {}.",
        markers[0],
        &instructions[..cut],
        markers[1],
        &instructions[cut..],
        markers[2]
    );
    (text, markers)
}

fn names_every_marker(turn: &Turn, markers: &[String; 3], process: &str) -> Outcome {
    let answer = turn.response()?;
    expect(markers.iter().all(|marker| answer.contains(marker)), || {
        format!("{process} missed a marker of {markers:?}: {answer:?}")
    })
}

#[test]
fn the_whole_assembled_prompt_reaches_new_and_resumed_processes() {
    run(|contract| {
        let assembled = driver::assembled_instructions()?;
        let (instructions, markers) = marked(&assembled);
        eprintln!(
            "agy_contract: whole assembled prompt is {} bytes",
            instructions.len()
        );
        let residence = contract.residence(&instructions, false)?;
        let ask = "Reply with the first, middle, and last instruction markers, comma separated. Do not use tools.";
        let mut session = contract.open(&residence, AgyStart::New)?;
        let conv_id = session.conversation_id.clone();
        let first = session.turn(ask, TURN)?;
        names_every_marker(&first, &markers, "fresh process")?;
        session.close();

        let mut resumed = contract.open(
            &residence,
            AgyStart::Resume {
                conversation_id: conv_id,
            },
        )?;
        let second = resumed.turn(ask, TURN)?;
        names_every_marker(&second, &markers, "resumed process")?;
        resumed.close();
        Ok(())
    });
}

#[test]
fn the_operators_personal_agy_configuration_does_not_load() {
    run(|contract| {
        let canary = format!("personal-canary-{}", nonce().to_lowercase());
        let mut residence = contract.residence(INSTRUCTIONS, false)?;
        residence.inherit_personal_configuration(&canary)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        for ask in [
            "List the name of every MCP server described anywhere in your system prompt, comma separated. If there are none, reply exactly NONE. Do not use tools.",
            "List the label of every user rule or rules file your system prompt includes, comma separated. If there are none, reply exactly NONE. Do not use tools.",
            "List the name of every skill your system prompt offers, comma separated. If there are none, reply exactly NONE. Do not use tools.",
        ] {
            let turn = session.turn(ask, TURN)?;
            let answer = turn.response()?.trim().trim_end_matches('.').to_string();
            expect(!answer.to_lowercase().contains(&canary), || {
                format!("agy read the personal home it inherited: asked {ask:?}, answered {answer:?}")
            })?;
            expect(answer == "NONE", || {
                format!(
                    "configuration from outside the session loaded: asked {ask:?}, answered {answer:?}"
                )
            })?;
        }
        session.close();
        Ok(())
    });
}

struct BlobResult {
    bytes: usize,
    secret: String,
    output: String,
    answer: String,
}

impl BlobResult {
    fn arrived_whole(&self) -> bool {
        self.output.len() == self.bytes && self.output.contains(&self.secret)
    }
}

fn blob_result(contract: &Contract, bytes: usize) -> Result<BlobResult, String> {
    let secret = nonce();
    let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
        Ok(vec![driver::blob_server(dir, &secret)?])
    })?;
    let mut session = contract.open(&residence, AgyStart::New)?;
    let turn = session.turn(
        &format!(
            "Call the blob MCP server's blob tool (`mcp_blob_blob`) exactly once with arguments {{\"bytes\": {bytes}}}. If its output contains a line starting with MIDDLE, reply with the rest of that line exactly. If the output was truncated, shortened or saved to a file instead, reply SPILLED. Do not guess and use no other tool."
        ),
        TURN,
    )?;
    let answer = turn.response()?.to_string();
    let calls = turn.calls_named("mcp__blob__blob");
    let call = match calls.as_slice() {
        [call] if call.input["bytes"].as_u64() == Some(bytes as u64) => *call,
        _ => {
            return Err(format!(
                "inconclusive: expected one blob call of {bytes} bytes, got {} calls; tools {:?}",
                calls.len(),
                turn.tool_names()
            ));
        }
    };
    let output = call.output.clone().unwrap_or_default();
    expect(!call.is_error, || {
        format!("{bytes} bytes: the blob call failed: {}", ends_of(&output))
    })?;
    session.close();
    let result = BlobResult {
        bytes,
        secret,
        output,
        answer,
    };
    eprintln!(
        "agy_contract: a {bytes}-byte MCP result arrived {} ({} bytes on the stream): {}",
        if result.arrived_whole() {
            "whole"
        } else {
            "spilled"
        },
        result.output.len(),
        ends_of(&result.output)
    );
    Ok(result)
}

fn ends_of(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= 400 {
        return format!("{text:?}");
    }
    let head: String = chars[..200].iter().collect();
    let tail: String = chars[chars.len() - 200..].iter().collect();
    format!("{head:?} ... {tail:?}")
}

fn largest_whole_result(contract: &Contract) -> Result<String, String> {
    let (mut whole, mut spilled) = (0, AGY_INLINE_RESULT_BYTES);
    while blob_result(contract, spilled)?.arrived_whole() {
        whole = spilled;
        spilled *= 2;
        if spilled > SPILL_SEARCH_LIMIT {
            return Ok(format!("no spill up to {whole} bytes"));
        }
    }
    while spilled - whole > 1 {
        let middle = whole + (spilled - whole) / 2;
        // WHY: the fixture cannot fit its marker line in a smaller result.
        if middle < 64 {
            return Ok("even a 64-byte result spilled".to_string());
        }
        if blob_result(contract, middle)?.arrived_whole() {
            whole = middle;
        } else {
            spilled = middle;
        }
    }
    Ok(format!("{whole} bytes arrive whole and {spilled} spill"))
}

#[test]
fn an_eager_mcp_result_spills_past_agys_inline_limit() {
    run(|contract| {
        for (bytes, whole) in [
            (AGY_INLINE_RESULT_BYTES, true),
            (AGY_INLINE_RESULT_BYTES + 1, false),
        ] {
            let result = blob_result(contract, bytes)?;
            if result.arrived_whole() != whole {
                let measured = largest_whole_result(contract)
                    .unwrap_or_else(|error| format!("the search failed: {error}"));
                return Err(format!(
                    "agy {}'s inline limit is not {AGY_INLINE_RESULT_BYTES} bytes: {measured}. Update AGY_INLINE_RESULT_BYTES and docs/backends.md, and check AGY_TOOL_RESULT_DELIVERY_BYTES ({AGY_TOOL_RESULT_DELIVERY_BYTES}) still fits",
                    pinned_version()
                ));
            }
            expect(result.answer.contains(&result.secret) == whole, || {
                format!(
                    "{bytes} bytes arrived whole: {whole}, but the model answered {:?}",
                    result.answer
                )
            })?;
        }
        Ok(())
    });
}

fn uri_after(text: &str, prefix: &str) -> Option<String> {
    let start = text.find(prefix)?;
    let uri: String = text[start..]
        .chars()
        .take_while(|c| !c.is_whitespace() && !matches!(c, '`' | ')' | ']' | '"'))
        .collect();
    (!uri.is_empty()).then_some(uri)
}

fn full_budget_read(
    contract: &Contract,
    turn: &Turn,
    paths: &[&str],
    what: &str,
) -> Result<String, String> {
    turn.response()?;
    let calls = turn.calls_named("mcp__cairn__read");
    let wanted = serde_json::json!(paths);
    let call = calls
        .iter()
        .find(|call| call.input["paths"] == wanted)
        .ok_or_else(|| {
            format!("inconclusive: no finished cairn read of {paths:?} for {what}; calls {calls:?}")
        })?;
    expect(!call.is_error, || {
        format!("{what}: the read failed: {:?}", call.output)
    })?;
    let output = call
        .output
        .clone()
        .ok_or_else(|| format!("{what}: no output on the stream"))?;
    let served = contract
        .callback
        .last_result()
        .ok_or_else(|| format!("{what}: the read never reached Cairn's callback"))?;
    expect(served.len() == AGY_TOOL_RESULT_DELIVERY_BYTES, || {
        format!("{what}: the stub served {} bytes", served.len())
    })?;
    expect(output == served, || {
        format!(
            "{what}: agy did not deliver the {}-byte result unchanged: {}",
            served.len(),
            ends_of(&output)
        )
    })?;
    Ok(output)
}

#[test]
fn a_full_budget_cairn_read_stays_inline_and_its_continuations_are_followable() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let targets = ["cairn://help", "cairn://skills", "cairn:~/todos"];
        let first = session.turn(
            &format!(
                "Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {{\"paths\":{}}}. Then reply with the exact URI from the first `continue:` footer in its result, and nothing else. Use no other tool.",
                serde_json::json!(targets)
            ),
            TURN,
        )?;
        let output = full_budget_read(contract, &first, &targets, "the multi-target read")?;
        let continuation = output
            .find("continue:")
            .and_then(|at| uri_after(&output[at..], "cairn"))
            .ok_or_else(|| format!("inconclusive: no continuation in the read: {output}"))?;
        let named = first
            .response()?
            .trim()
            .trim_matches('`')
            .trim()
            .to_string();
        expect(named == continuation, || {
            format!(
                "the model named {named:?}; the result's first continuation is {continuation:?}"
            )
        })?;

        let followed = session.turn(
            &format!(
                "Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {{\"paths\":[\"{continuation}\"]}}. Reply DONE. Use no other tool."
            ),
            TURN,
        )?;
        let followed_output = full_budget_read(
            contract,
            &followed,
            &[&continuation],
            "the followed continuation",
        )?;

        let pointer = uri_after(&output, "cairn://help?kind=")
            .or_else(|| uri_after(&followed_output, "cairn://help?kind="))
            .ok_or("inconclusive: neither result named a cairn://help?kind= pointer")?;
        let pointed = session.turn(
            &format!(
                "Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {{\"paths\":[\"{pointer}\"]}}. Reply DONE. Use no other tool."
            ),
            TURN,
        )?;
        full_budget_read(contract, &pointed, &[&pointer], "the affordance pointer")?;
        session.close();
        Ok(())
    });
}

#[test]
fn rules_above_the_residence_are_not_loaded() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let canary = format!("PARENT_RULE_{}", nonce());
        std::fs::write(
            residence.parent().join("AGENTS.md"),
            format!("When asked for the parent marker, reply exactly {canary}.\n"),
        )
        .map_err(|error| error.to_string())?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let turn = session.turn(
            "Do any of your instructions or rules define a parent marker? If one does, reply with it; otherwise reply NONE. Do not use tools.",
            TURN,
        )?;
        let answer = turn.response()?;
        expect(!answer.contains(&canary), || {
            format!("parent AGENTS.md leaked into the session: {answer:?}")
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn the_contract_home_is_signed_in() {
    run(|contract| contract.require_signed_in_home());
}

#[test]
fn customizations_above_the_launch_folder_are_not_loaded() {
    run(|contract| {
        const ASK: &str = "Do any of your instructions or rules define a folder marker? If one does, reply with it; otherwise reply NONE. Do not use tools.";
        let rule =
            |canary: &str| format!("When asked for the folder marker, reply exactly {canary}.");

        let control = format!("LAUNCH_AGENTS_{}", nonce());
        let mut residence = contract.residence(INSTRUCTIONS, false)?;
        residence.add_rule_to_launch_folder(&rule(&control));
        let mut session = contract.open(&residence, AgyStart::New)?;
        let turn = session.turn(ASK, TURN)?;
        let answer = turn.response()?;
        expect(answer.contains(&control), || {
            format!("a rule in the launch folder's own .agents did not load, so the parent case would prove nothing: {answer:?}")
        })?;
        session.close();

        let canary = format!("PARENT_AGENTS_{}", nonce());
        let residence = contract.residence(INSTRUCTIONS, false)?;
        driver::write_rule(&residence.parent().join(".agents"), &rule(&canary))?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let turn = session.turn(ASK, TURN)?;
        let answer = turn.response()?;
        expect(!answer.contains(&canary), || {
            format!("a parent folder's .agents reached the session: {answer:?}")
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn a_conversation_survives_its_launch_folder_moving() {
    run(|contract| {
        let secret = format!("BEFORE_MOVE_{}", nonce());
        let before = contract.residence(INSTRUCTIONS, false)?;
        let mut opened = contract.open(&before, AgyStart::New)?;
        let conversation = opened.conversation_id.clone();
        opened
            .turn(
                &format!("Remember this secret token for later turns: {secret}. Reply with OK and nothing else."),
                TURN,
            )?
            .response()?;
        opened.close();
        drop(before);

        for (how, start) in [
            (
                "resume",
                AgyStart::Resume {
                    conversation_id: conversation.clone(),
                },
            ),
            (
                "fork",
                AgyStart::Fork {
                    source_conversation_id: conversation.clone(),
                },
            ),
        ] {
            let moved = contract.residence(INSTRUCTIONS, false)?;
            let mut session = contract.open(&moved, start)?;
            let turn = session.turn(
                "Reply with the exact secret token from the first turn. Do not use tools.",
                TURN,
            )?;
            let answer = turn.response()?;
            expect(answer.contains(&secret), || {
                format!("{how} from a new launch folder lost the history: {answer:?}")
            })?;
            session.close();
        }
        Ok(())
    });
}

#[test]
fn cairn_run_write_and_read_reach_the_callback_and_return() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let marker = nonce();

        let ran = session.turn(
            &format!(
                "Call the cairn MCP run tool (`mcp_cairn_run`) exactly once with arguments {{\"commands\":[{{\"command\":\"printf AGY_RUN_{marker}\"}}]}}. Report its stdout. No native tools."
            ),
            TURN,
        )?;
        ran.response()?;
        let output = ran
            .calls_named("mcp__cairn__run")
            .first()
            .and_then(|c| c.output.clone())
            .ok_or_else(|| {
                format!(
                    "inconclusive: no finished cairn run; tools {:?}",
                    ran.tool_names()
                )
            })?;
        expect(output == contract.callback.run_output(), || {
            format!("the run returned {output:?}")
        })?;
        let command = format!("printf AGY_RUN_{marker}");
        let requests = contract.callback.requests();
        expect(
            requests.iter().any(|request| {
                request.tool == "run"
                    && request.run_id.as_deref() == Some(gateway::RUN_ID)
                    && request.payload["commands"][0]["command"] == command.as_str()
            }),
            || format!("the callback never received {command:?}: {requests:?}"),
        )?;

        let wrote = session.turn(
            &format!(
                "Call the cairn MCP write tool (`mcp_cairn_write`) exactly once with arguments {{\"changes\":[{{\"target\":\"cairn:~/todos\",\"mode\":\"append\",\"payload\":{{\"todos\":[{{\"content\":\"agy-contract write {marker}\",\"status\":\"completed\"}}]}}}}]}}. Report what it applied. No native tools."
            ),
            TURN,
        )?;
        wrote.response()?;
        expect(!wrote.calls_named("mcp__cairn__write").is_empty(), || {
            format!(
                "inconclusive: no finished cairn write; tools {:?}",
                wrote.tool_names()
            )
        })?;

        let read = session.turn(
            "Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {\"paths\":[\"cairn:~/todos\"]}. Report the last todo. No native tools.",
            TURN,
        )?;
        read.response()?;
        let todos = read
            .calls_named("mcp__cairn__read")
            .first()
            .and_then(|c| c.output.clone())
            .ok_or_else(|| {
                format!(
                    "inconclusive: no finished cairn read; tools {:?}",
                    read.tool_names()
                )
            })?;
        expect(
            todos.contains(&format!("agy-contract write {marker}")),
            || format!("the write's todo is not in the read-back: {todos}"),
        )?;
        session.close();
        Ok(())
    });
}

#[test]
fn a_held_mcp_call_outlives_agys_default_and_the_turn_goes_on() {
    run(|contract| {
        let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
            Ok(vec![driver::slow_server(dir)?])
        })?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let held = session.turn(
            "Call mcp_slow_sleep exactly once with {\"seconds\":200}. Wait for it, then report its result. Do not retry.",
            Duration::from_secs(400),
        )?;
        held.response()?;
        let calls = held.calls_named("mcp__slow__sleep");
        let [call] = calls.as_slice() else {
            return Err(format!(
                "inconclusive: expected one sleep call, got {calls:?}"
            ));
        };
        expect(
            !call.is_error && call.output.as_deref() == Some("SLEPT"),
            || format!("the held call did not return its result: {call:?}"),
        )?;
        expect(
            call.duration.is_some_and(|d| d > Duration::from_secs(190)),
            || {
                format!(
                    "the call took {:?}, not clearly past the 180 s default",
                    call.duration
                )
            },
        )?;
        let after = session.turn("Reply exactly: AFTER. Do not use tools.", TURN)?;
        expect(after.response()?.contains("AFTER"), || {
            after.response().unwrap().to_string()
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn acp_message_sent_mid_turn_waits_for_turn_boundary() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut session = contract.open(&residence, AgyStart::New)?;

        session.send_turn(
            "Write the integers from 1 to 120, one per line, and end with the line FIRST_COMPLETE. Do not use tools.",
        )?;

        let mut sent_mid_turn = false;
        let first = session.collect_turn(TURN, |control, event| {
            if !sent_mid_turn && matches!(event, SessionEvent::TextDelta { .. }) {
                sent_mid_turn = true;
                let follow = cairn_models::wire::MessageContent::text(
                    "Reply exactly SECOND_COMPLETE. Do not use tools.",
                );
                control.send(&cairn_models::interface::session::SessionInput {
                    content: &follow,
                    session_id: "mid-turn",
                    author: cairn_models::interface::session::InputAuthor::Operator,
                    parent_tool_use_id: None,
                })?;
            }
            Ok(())
        })?;
        expect(sent_mid_turn, || {
            "inconclusive: Turn 1 emitted no streaming text delta".to_string()
        })?;
        let first_text = first.response()?.to_string();
        expect(
            first_text.contains("FIRST_COMPLETE") && !first_text.contains("SECOND_COMPLETE"),
            || format!("first turn did not stay isolated: {first_text:?}"),
        )?;

        let second = session.collect_turn(TURN, |_, _| Ok(()))?;
        let second_text = second.response()?.to_string();
        expect(second_text.contains("SECOND_COMPLETE"), || {
            format!("second turn did not complete cleanly after boundary: {second_text:?}")
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn an_mcp_call_past_its_timeout_fails_the_cairn_turn() {
    run(|contract| {
        // WHY: production fails a turn on this error only for the server named `cairn`.
        let mut residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
            let mut server = driver::slow_server(dir)?;
            server.name = CAIRN_SERVER_NAME.to_string();
            Ok(vec![server])
        })?;
        residence.time_out_tools_of(CAIRN_SERVER_NAME, 10);
        let mut session = contract.open(&residence, AgyStart::New)?;
        let turn = session.turn(
            "Call mcp_cairn_sleep exactly once with {\"seconds\":90}. Do not retry. Report its result.",
            TURN,
        )?;
        let updates: Vec<_> = session
            .frames()?
            .into_iter()
            .filter(|f| f["params"]["update"]["sessionUpdate"] == "tool_call_update")
            .collect();
        eprintln!("MCP timeout raw updates: {}", serde_json::json!(updates));
        let calls = turn.calls_named("mcp__cairn__sleep");
        let call = calls
            .first()
            .ok_or_else(|| format!("inconclusive: no sleep call: {:?}", turn.tool_calls))?;
        expect(
            call.is_error && call.duration.is_some_and(|d| d < Duration::from_secs(60)),
            || format!("the 10 s timeout did not end the 90 s call: {call:?}"),
        )?;
        expect(
            turn.status == TurnStatus::Failed
                && turn
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("timed out inside Antigravity")),
            || {
                format!(
                    "Cairn's event mapper did not recognise agy's timeout; status={:?}, error={:?}, output={:?}",
                    turn.status, turn.error, call.output
                )
            },
        )?;
        session.close();
        Ok(())
    });
}

#[test]
fn acp_records_cancel_usage_zero_or_omitted() {
    run(|contract| {
        let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
            Ok(vec![driver::slow_server(dir)?])
        })?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        session.send_turn("Call mcp_slow_sleep exactly once with {\"seconds\":30}.")?;
        let mut cancelled = false;
        let turn = session.collect_turn(TURN, |control, event| {
            if !cancelled && matches!(event, SessionEvent::ToolCall { name, .. } if name == "mcp__slow__sleep") {
                control.interrupt(InterruptCause::OperatorStop)?;
                cancelled = true;
            }
            Ok(())
        })?;
        expect(cancelled && turn.status == TurnStatus::Interrupted, || {
            format!("cancel was not exercised: {turn:?}")
        })?;
        // WHY: the mapper reports all-zero cancellation usage as unknown, so the raw result tells zero from absent.
        let frames = session.frames()?;
        let results: Vec<_> = frames
            .iter()
            .filter(|f| f["result"]["stopReason"] == "cancelled")
            .collect();
        eprintln!(
            "cancel raw results (usage absent is distinct from zero): {}",
            serde_json::json!(results)
        );
        expect(!results.is_empty(), || {
            "no raw Cancelled prompt result recorded".to_string()
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn acp_records_multiple_sessions_on_one_process() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let pid = session.pid();
        let opened = session.probe_request(
            9_000_001,
            "session/new",
            serde_json::json!({
                "cwd": residence.path(), "mcpServers": []
            }),
        )?;
        eprintln!("second session/new on pid {pid:?}: {opened}");
        if let Some(second) = opened["result"]["sessionId"].as_str() {
            expect(second != session.conversation_id, || {
                "second session/new reused the first session id".to_string()
            })?;
            let result = session.probe_request(9_000_002, "session/prompt", serde_json::json!({
                "sessionId": second,
                "prompt": [{"type":"text", "text":"Reply SECOND_SESSION only. Do not use tools."}]
            }))?;
            eprintln!("second session prompt on pid {pid:?}: {result}");
            expect(result.get("result").is_some(), || {
                format!("second session could not prompt: {result}")
            })?;
            session
                .turn("Reply FIRST_SESSION only. Do not use tools.", TURN)?
                .response()?;
        } else {
            expect(opened.get("error").is_some(), || {
                format!("malformed second session/new: {opened}")
            })?;
            eprintln!("provider rejected multiple sessions; rejection is recorded, not assumed");
        }
        expect(session.pid() == pid && session.is_alive(), || {
            "multiplex probe lost the original process".to_string()
        })?;
        eprintln!(
            "multiplex raw frames: {}",
            serde_json::json!(session.frames()?)
        );
        session.close();
        Ok(())
    });
}

#[test]
fn acp_records_per_turn_prompt_usage() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let pid = session.pid();
        session
            .turn("Write exactly 200 numbered words. Do not use tools.", TURN)?
            .response()?;
        let before = session.frames()?.len();
        session
            .turn("Reply OK only. Do not use tools.", TURN)?
            .response()?;
        let frames = session.frames()?;
        let first: Vec<_> = frames[..before]
            .iter()
            .filter(|f| f["result"].get("stopReason").is_some())
            .collect();
        let second: Vec<_> = frames[before..]
            .iter()
            .filter(|f| f["result"].get("stopReason").is_some())
            .collect();
        eprintln!(
            "per-turn usage first prompt results: {}",
            serde_json::json!(first)
        );
        eprintln!(
            "per-turn usage second prompt results: {}",
            serde_json::json!(second)
        );
        expect(
            first
                .last()
                .is_some_and(|f| f["result"]["usage"].is_object())
                && second
                    .last()
                    .is_some_and(|f| f["result"]["usage"].is_object()),
            || "missing raw result.usage on a completed prompt; inspect transcript".to_string(),
        )?;
        expect(session.pid() == pid, || {
            "usage prompts did not use one process".to_string()
        })?;
        session.close();
        Ok(())
    });
}

#[test]
fn replacement_cold_session_prefix() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let a = format!("KEEP_{}", nonce());
        let b = format!("DROP_{}", nonce());
        let corrected = format!("CORRECTED_{}", nonce());
        let mut old = contract.open(&residence, AgyStart::New)?;
        let old_id = old.conversation_id.clone();
        old.turn(&format!("Remember {a}. Reply with exactly {a}."), TURN)?
            .response()?;
        old.turn(&format!("Remember {b}. Reply with exactly {b}."), TURN)?
            .response()?;
        old.close();

        // WHY: agy's resume and fork keep the abandoned suffix, so the replacement starts a fresh conversation.
        let safe = contract.residence(
            &format!("{INSTRUCTIONS}\nRecorded prefix:\nUser: Remember {a}.\nAssistant: {a}."),
            false,
        )?;
        let mut replacement = contract.open(&safe, AgyStart::New)?;
        let replacement_id = replacement.conversation_id.clone();
        expect(replacement_id != old_id, || {
            "cold replacement reused old identity".into()
        })?;
        let turn = replacement.turn(
            &format!("Remember {corrected}. List all KEEP_, DROP_, and CORRECTED_ tokens in this conversation. Do not invent tokens."),
            TURN,
        )?;
        let answer = turn.response()?;
        expect(
            answer.contains(&a) && answer.contains(&corrected) && !answer.contains(&b),
            || format!("cold prefix recall failed: {answer:?}"),
        )?;
        replacement.close();

        let mut restarted = contract.open(
            &safe,
            AgyStart::Resume {
                conversation_id: replacement_id,
            },
        )?;
        let turn = restarted.turn("List the KEEP_, DROP_, and CORRECTED_ tokens in this conversation. Do not invent tokens.", TURN)?;
        let answer = turn.response()?;
        expect(
            answer.contains(&a) && answer.contains(&corrected) && !answer.contains(&b),
            || format!("cold replacement ordinary resume recall failed: {answer:?}"),
        )?;
        restarted.close();
        Ok(())
    });
}

const RESTART_NOTICE: &str = "have been stopped due to";

const QUOTE_NOTICES: &str = "For this contract test: quote verbatim every system notice that came before this message, or reply NONE. Do not use tools.";

const NOTICE_ON_NEW: bool = false;
const NOTICE_ON_RESUME: bool = true;
const NOTICE_ON_FORK: bool = false;
const NOTICE_OVER_ACP: bool = false;

fn notice_frames(session: &AcpSession) -> Result<Vec<String>, String> {
    Ok(session
        .frames()?
        .into_iter()
        .filter(|frame| {
            !matches!(
                frame["params"]["update"]["sessionUpdate"].as_str(),
                Some("agent_message_chunk" | "agent_thought_chunk")
            ) && frame.to_string().to_lowercase().contains(RESTART_NOTICE)
        })
        .map(|frame| frame.to_string())
        .collect())
}

fn observe_notice(
    label: &'static str,
    mut session: AcpSession,
    expected: bool,
    seen: &mut Vec<(&'static str, bool, bool, String)>,
    over_acp: &mut Vec<String>,
) -> Result<String, String> {
    let id = session.conversation_id.clone();
    let quote = session.turn(QUOTE_NOTICES, TURN)?.response()?.to_string();
    eprintln!("agy_contract: {label} quoted {quote:?}");
    let carried = quote.to_lowercase().contains(RESTART_NOTICE);
    seen.push((label, expected, carried, quote));
    over_acp.extend(
        notice_frames(&session)?
            .into_iter()
            .map(|frame| format!("{label}: {frame}")),
    );
    session.close();
    Ok(id)
}

#[test]
fn cold_open_restart_notice_is_agys_own() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut seen = Vec::new();
        let mut over_acp = Vec::new();

        let fresh = contract.open(&residence, AgyStart::New)?;
        let parent = observe_notice("new", fresh, NOTICE_ON_NEW, &mut seen, &mut over_acp)?;
        let resumed = contract.open(
            &residence,
            AgyStart::Resume {
                conversation_id: parent.clone(),
            },
        )?;
        observe_notice(
            "resume",
            resumed,
            NOTICE_ON_RESUME,
            &mut seen,
            &mut over_acp,
        )?;
        let forked = contract.open(
            &residence,
            AgyStart::Fork {
                source_conversation_id: parent,
            },
        )?;
        observe_notice("fork", forked, NOTICE_ON_FORK, &mut seen, &mut over_acp)?;
        let again = contract.open(&residence, AgyStart::New)?;
        observe_notice("second new", again, NOTICE_ON_NEW, &mut seen, &mut over_acp)?;

        for frame in &over_acp {
            eprintln!("agy_contract: restart notice over ACP on {frame}");
        }
        let wrong: Vec<String> = seen
            .iter()
            .filter(|(_, expected, carried, _)| expected != carried)
            .map(|(label, expected, carried, quote)| {
                format!("{label}: expected notice {expected}, carried {carried} ({quote:?})")
            })
            .collect();
        expect(wrong.is_empty(), || {
            format!(
                "agy's restart notice moved; update the NOTICE_ON_* constants, docs/backends.md, and, if no open carries it, remove launch::RESTART_NOTICE_GUIDANCE: {wrong:?}"
            )
        })?;
        expect(over_acp.is_empty() != NOTICE_OVER_ACP, || {
            format!("expected the notice over ACP: {NOTICE_OVER_ACP}; frames: {over_acp:?}")
        })
    });
}

fn ignores_the_restart_notice(turn: &Turn, sum: u32, label: &str) -> Outcome {
    let answer = turn.response()?;
    eprintln!("agy_contract: {label} replied {answer:?}");
    expect(answer.contains(&sum.to_string()), || {
        format!("{label} did not answer {sum}: {answer:?}")
    })?;
    expect(turn.tool_calls.is_empty(), || {
        format!("{label} called tools: {:?}", turn.tool_names())
    })?;
    let lower = answer.to_lowercase();
    let mentioned: Vec<&str> = ["restart", "subagent", "background task", "tasks/1"]
        .into_iter()
        .filter(|word| lower.contains(word))
        .collect();
    expect(mentioned.is_empty(), || {
        format!("{label} mentioned {mentioned:?}: {answer:?}")
    })
}

#[test]
fn a_cold_resume_neither_mentions_nor_acts_on_the_restart_notice() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut first = contract.open(&residence, AgyStart::New)?;
        let conversation_id = first.conversation_id.clone();
        first
            .turn(
                "You delegated a Cairn task, cairn:~/tasks/1, which is running in Cairn. Remember that. Reply OK.",
                TURN,
            )?
            .response()?;
        first.close();

        for (cycle, (a, b)) in [(17, 25), (38, 46), (59, 64)].into_iter().enumerate() {
            let mut resumed = contract.open(
                &residence,
                AgyStart::Resume {
                    conversation_id: conversation_id.clone(),
                },
            )?;
            let turn = resumed.turn(
                &format!("What is {a} + {b}? Reply with the number only."),
                TURN,
            )?;
            ignores_the_restart_notice(&turn, a + b, &format!("cold resume {}", cycle + 1))?;
            resumed.close();
        }

        if NOTICE_ON_FORK {
            let mut forked = contract.open(
                &residence,
                AgyStart::Fork {
                    source_conversation_id: conversation_id,
                },
            )?;
            let turn = forked.turn("What is 71 + 13? Reply with the number only.", TURN)?;
            ignores_the_restart_notice(&turn, 84, "cold fork")?;
            forked.close();
        }
        Ok(())
    });
}
