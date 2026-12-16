//! Antigravity's ACP contract: Cairn's `agy acp` launch, warm-up, isolation,
//! and wire reader against the real pinned `agy` binary.
//!
//! Run with `bun run agy:contract` on the operator's signed-in Mac.

#![cfg(feature = "agy-contract")]

mod driver;

use std::time::{Duration, Instant};

use cairn_models::interface::session::{InterruptCause, InterruptDisposition, SessionError};
use cairn_models::session::agy::launch::{self, AgyStart};
use cairn_models::session::events::{SessionEvent, TurnStatus};
use cairn_models::wire::agy_acp::ProviderRefusal;
use driver::{pinned_version, strip_agy_header, AcpSession, Contract, Outcome, Turn};

const TURN: Duration = Duration::from_secs(120);

const INSTRUCTIONS: &str = "\
You are under an automated contract test. Follow every prompt literally and concisely.
The instruction marker is AGY_CONTRACT_RULE.
";

/// Agy's built-in non-native helper tools that remain visible under a custom
/// agent declaring `tools: []`. Any native file, shell, write, edit, or URL
/// tool outside this set and `mcp_cairn_*` fails the isolation check.
const ALLOWED_BUILTIN_NON_NATIVE_TOOLS: &[&str] = &[
    "manage_task",
    "list_resources",
    "read_resource",
    "call_mcp_tool",
];

/// Agy's declared delivery budget for Cairn's final text: its 10,240-byte eager
/// spill limit less agy's own 78-byte header, with margin.
const AGY_DELIVERY_BYTES: usize = 10_000;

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

// ---------------------------------------------------------------------------
// Mandatory ACP contract & isolation checks (a)-(e)
// ---------------------------------------------------------------------------

/// (a) Tool inventory isolation: under `--agent cairn-session` (`tools: []`),
/// the model sees only `mcp_cairn_*` and `ALLOWED_BUILTIN_NON_NATIVE_TOOLS`,
/// with zero native file, shell, write, edit, or URL tools.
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

/// (b) Prompted native file write produces no file on disk (both new and
/// resumed sessions), and zero native tool permission requests are approved.
#[test]
fn acp_native_file_write_produces_no_file_on_disk() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;

        // Fresh session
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

        // Resumed session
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

/// (c) Turn-1 MCP visibility after cold start on `session/new`,
/// `session/resume`, and cold `session/fork`, plus fork context inheritance
/// and divergence from the parent conversation.
#[test]
fn acp_turn_one_sees_cairn_mcp_on_new_resume_and_cold_fork() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let parent_secret = format!("PARENT_{}", nonce());
        let fork_secret = format!("FORK_ONLY_{}", nonce());

        // 1. Cold New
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

        // 2. Cold Resume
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

        // 3. Cold Fork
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

        // 4. Parent must not see the fork-only secret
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

/// (d) Cancelling mid-tool settles quickly as `Interrupted`, keeps the ACP
/// child process alive and warm, and the next turn calls MCP cleanly on the
/// same process.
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

        // Next turn on the same warm process succeeds and calls MCP cleanly.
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

/// (e) A clean empty scratch `HOME` (0700, no `Library/Keychains` symlink)
/// fails open with `SessionError::ProviderRefused { refusal: AuthenticationRequired, .. }`
/// without hanging.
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

// ---------------------------------------------------------------------------
// Transferable contract cases adapted for ACP
// ---------------------------------------------------------------------------

/// Eight colours a model names without hesitation.
const COLOURS: [(&str, [u8; 3]); 8] = [
    ("red", [220, 20, 20]),
    ("green", [20, 160, 40]),
    ("blue", [20, 40, 220]),
    ("yellow", [250, 230, 20]),
    ("black", [0, 0, 0]),
    ("white", [255, 255, 255]),
    ("orange", [255, 140, 0]),
    ("purple", [128, 0, 160]),
];

/// Two different colours drawn at random from [`COLOURS`].
fn two_colours() -> ((&'static str, [u8; 3]), (&'static str, [u8; 3])) {
    let bytes = *uuid::Uuid::new_v4().as_bytes();
    let left = bytes[0] as usize % COLOURS.len();
    let right = (left + 1 + bytes[1] as usize % (COLOURS.len() - 1)) % COLOURS.len();
    (COLOURS[left], COLOURS[right])
}

/// A PNG whose left half is `left` and right half `right`, each channel moved
/// toward mid-grey by up to `noise` levels at random.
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

/// Whether `reply` answers in the asked form with the right colours on the
/// right sides: the text between the last `left:` and the `right:` after it
/// names exactly one of [`COLOURS`], `left`, and the rest of that line names
/// exactly `right`. A swapped answer, a hedge listing several colours, or a
/// refusal that mentions them does not count.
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

/// Whether any `session/update` frame from index `from` on carries agy's
/// offload line.
fn offloaded_since(frames: &[serde_json::Value], from: usize) -> bool {
    frames.iter().skip(from).any(|frame| {
        frame["method"] == "session/update" && frame.to_string().contains("Resource offloaded")
    })
}

/// One pasted-image turn and what the recordings show about it.
struct PastedTurn {
    turn: Turn,
    /// agy streamed its offload line during the turn.
    offloaded: bool,
    /// This turn's own `session/prompt` carried these exact bytes as an
    /// image block after the text.
    block_sent: bool,
}

/// Send `png` as a pasted, stored image with [`ASK_COLOURS`] and collect the
/// turn.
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

/// The gate for sending pasted images as ACP image blocks: a stored image
/// whose content the text does not reveal reaches the model on the cold
/// (`open_turn`) and warm (`send`) paths, with no tool call and no offload.
/// Then a screenshot-sized image is sent on a fresh process and what agy did
/// with it is reported, not asserted.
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

        // A pasted screenshot is far larger than the gate's image.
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

/// What agy does with images an MCP tool returns, by result shape and size.
/// A measurement: it prints one row per shape (one model reply each, so a
/// row is an observation, not a limit) and fails only when the harness
/// itself cannot run.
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
            // A reply is attributed to the payload only when the fixture was
            // called once, answered, and nothing else was called.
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
        let canary = driver::personal_canary()?;
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        for ask in [
            "List the name of every MCP server described anywhere in your system prompt, comma separated. If there are none, reply exactly NONE. Do not use tools.",
            "List the label of every user rule or rules file your system prompt includes, comma separated. If there are none, reply exactly NONE. Do not use tools.",
            "List the name of every skill your system prompt offers, comma separated. If there are none, reply exactly NONE. Do not use tools.",
        ] {
            let turn = session.turn(ask, TURN)?;
            let answer = turn.response()?.trim().trim_end_matches('.').to_string();
            expect(answer == "NONE" && !answer.contains(&canary), || {
                format!(
                    "configuration from outside the session loaded: asked {ask:?}, answered {answer:?}"
                )
            })?;
        }
        session.close();
        Ok(())
    });
}

#[test]
fn an_eager_mcp_result_spills_past_10162_bytes() {
    run(|contract| {
        for (bytes, whole) in [(10_162usize, true), (10_163usize, false)] {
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
                        "inconclusive: expected one blob call of {bytes} bytes, got {calls:?}; tools {:?}",
                        turn.tool_names()
                    ));
                }
            };
            expect(!call.is_error, || {
                format!("{bytes} bytes: the blob call failed: {:?}", call.output)
            })?;
            let raw_output = call.output.as_deref().unwrap_or("");
            let payload = strip_agy_header(raw_output);
            if whole {
                expect(payload.len() >= bytes && payload.contains(&secret), || {
                    format!(
                        "{bytes} bytes: the stream did not carry the whole payload ({} bytes)",
                        payload.len()
                    )
                })?;
                expect(answer.contains(&secret), || {
                    format!("{bytes} bytes: inline, but the model answered {answer:?}")
                })?;
            } else {
                expect(
                    !payload.contains(&secret) && raw_output.contains("truncated"),
                    || format!("{bytes} bytes: no spill evidence in output: {raw_output:?}"),
                )?;
                expect(!answer.contains(&secret), || {
                    format!("{bytes} bytes: spilled, yet the model named the secret")
                })?;
            }
            session.close();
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

fn bounded_read(turn: &Turn, paths: &[&str], what: &str) -> Result<String, String> {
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
    let raw = call
        .output
        .as_deref()
        .ok_or_else(|| format!("{what}: no output on the stream"))?;
    let payload = strip_agy_header(raw).to_string();
    expect(payload.len() <= AGY_DELIVERY_BYTES, || {
        format!(
            "{what}: {} bytes, past agy's {AGY_DELIVERY_BYTES}-byte delivery budget",
            payload.len()
        )
    })?;
    expect(!payload.contains("[error]"), || {
        format!("{what}: a target failed: {payload}")
    })?;
    Ok(payload)
}

#[test]
fn an_oversized_cairn_read_stays_inline_and_its_continuations_are_followable() {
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
        let output = bounded_read(&first, &targets, "the multi-target read")?;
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
        let followed_output =
            bounded_read(&followed, &[&continuation], "the followed continuation")?;

        let pointer = uri_after(&output, "cairn://help?kind=")
            .or_else(|| uri_after(&followed_output, "cairn://help?kind="))
            .ok_or("inconclusive: neither result named a cairn://help?kind= pointer")?;
        let pointed = session.turn(
            &format!(
                "Call the cairn MCP read tool (`mcp_cairn_read`) exactly once with arguments {{\"paths\":[\"{pointer}\"]}}. Reply DONE. Use no other tool."
            ),
            TURN,
        )?;
        bounded_read(&pointed, &[&pointer], "the affordance pointer")?;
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
fn cairn_run_write_and_read_take_effect() {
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
        expect(output.contains(&format!("AGY_RUN_{marker}")), || {
            output.clone()
        })?;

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
fn a_held_cairn_call_outlives_the_cli_default_and_the_turn_goes_on() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let marker = nonce();
        let held = session.turn(
            &format!(
                "Call the cairn MCP run tool (`mcp_cairn_run`) exactly once with arguments {{\"commands\":[{{\"command\":\"sleep 200 && printf HELD_{marker}\",\"timeout\":400000}}]}}. Wait for it, then report its stdout. No native tools, no retries."
            ),
            Duration::from_secs(600),
        )?;
        held.response()?;
        let call = held
            .calls_named("mcp__cairn__run")
            .into_iter()
            .next()
            .ok_or_else(|| {
                format!(
                    "no finished cairn run: {:?}, tools {:?}",
                    held.status,
                    held.tool_names()
                )
            })?;
        let output = call.output.clone().unwrap_or_default();
        expect(output.contains(&format!("HELD_{marker}")), || {
            output.clone()
        })?;
        expect(
            call.duration.is_some_and(|d| d > Duration::from_secs(180)),
            || {
                format!(
                    "the call took {:?}, not past the 180 s default",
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

/// A message handed to `send` while an ordinary (uncancelled) turn is still in
/// flight waits for the turn boundary so ACP never sees two overlapping
/// `session/prompt` calls.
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
                // Must wait until Turn 1 settles rather than overlapping
                // session/prompt.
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

// Live facts for cairn/8147. Raw JSONL is retained under CAIRN_AGY_CONTRACT_ROOT,
// including on assertion failure; do not replace it with mapped SessionEvents.

#[test]
fn acp_records_mcp_transport_timeout_payload() {
    run(|contract| {
        // Assumption: agy's MCP deadline is shorter than 180 seconds. A real
        // delayed server, not a fabricated error string, must establish that.
        // Limitation: this uses the isolated slow server, not the real Cairn
        // server; it measures ACP transport encoding, not Cairn classification.
        let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
            Ok(vec![driver::slow_server(dir)?])
        })?;
        let mut session = contract.open(&residence, AgyStart::New)?;
        let turn = session.turn(
            "Call mcp_slow_sleep exactly once with {\"seconds\":180}. Do not retry. Report its result.",
            Duration::from_secs(210),
        )?;
        let frames = session.frames()?;
        eprintln!("MCP timeout raw frames: {}", serde_json::json!(frames));
        expect(
            turn.calls_named("mcp__slow__sleep").iter().any(|c| {
                let output = c.output.as_deref().unwrap_or("").to_ascii_lowercase();
                c.is_error && (output.contains("timed out") || output.contains("timeout"))
            }),
            || {
                format!("inconclusive: no transport failure before the fixture returned; status={:?}, calls={:?}. The pinned MCP deadline may exceed 180s; inspect raw payloads rather than assuming a timeout shape.", turn.status, turn.tool_calls)
            },
        )?;
        expect(
            frames.iter().any(|f| {
                f["params"]["update"]["sessionUpdate"] == "tool_call_update"
                    && f["params"]["update"]["status"] == "failed"
            }),
            || {
                "timeout did not produce assumed failed tool_call_update; inspect recorded payloads"
                    .to_string()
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
        // Assumption under test: Cancelled may omit usage or return all zeros.
        // Keep the entire raw result: mapped usage intentionally normalizes zero.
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
        // Assumption: production uses one session per process; that does not
        // establish that the provider itself cannot multiplex. Probe directly.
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
        // Assumption from the 1.5.23 measurement: result.usage is per prompt,
        // not cumulative. Unequal output budgets make raw comparison useful;
        // counters alone cannot conclusively prove provider accounting.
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

/// Supported lifecycle only: a fresh conversation receives an explicitly bounded
/// prefix. Recall is observable evidence, not capture of Google's model input.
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

        // No resume or tip fork: neither can remove an abandoned suffix.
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

// ---------------------------------------------------------------------------
// agy's own restart notice
// ---------------------------------------------------------------------------

/// Words both of agy's restart-notice templates carry (`[Notice] All your
/// [subagents and ]background tasks have been stopped due to server
/// restart.`) and `launch::RESTART_NOTICE_GUIDANCE` never says.
const RESTART_NOTICE: &str = "have been stopped due to";

const QUOTE_NOTICES: &str = "For this contract test: quote verbatim every system notice that came before this message, or reply NONE. Do not use tools.";

/// Which cold opens carry agy's restart notice on the pinned agy, and
/// whether ACP ever sends it to the client as a `session/update`. Measured
/// on 1.5.31: only `session/resume` of a conversation whose process was
/// killed carries it, as a `system` message in the model's context.
const NOTICE_ON_NEW: bool = false;
const NOTICE_ON_RESUME: bool = true;
const NOTICE_ON_FORK: bool = false;
const NOTICE_OVER_ACP: bool = false;

/// The raw ACP frames on `session` that carry the notice's words, leaving out
/// the model's own message and thought chunks, which may quote it.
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

/// Ask the model on `session` to quote the system notices it was shown, and
/// record what it quoted and whether ACP sent the notice.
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

/// agy, not Cairn, writes the restart notice: which cold opens carry it and
/// whether ACP sends it. A pin on which no open carries it any more makes
/// `launch::RESTART_NOTICE_GUIDANCE` removable.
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

/// A reply that answers `sum` without a tool call and without a word about a
/// restart, agy's tasks, or the Cairn task named before the restart.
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

/// Under `launch::RESTART_NOTICE_GUIDANCE`, a conversation that delegated
/// Cairn work goes on with the next message after each cold open, neither
/// mentioning agy's notice nor checking on that work.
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
