//! The `agy-contract` suite: Cairn's Antigravity launch and wire reader
//! against the REAL pinned agy, installed through `ManagedTool` from the
//! archive Google publishes, signed in by the operator.
//!
//! Built only with `--features agy-contract`, and run by
//! `bun run agy:contract`, which stages the digest-checked archive for
//! `agy-pin.json` and forwards what the cases need. Without its prerequisites
//! every case FAILS rather than skipping, and a case whose model declined to
//! attempt what it was asked to attempt fails as inconclusive: neither is
//! evidence. Each case spends the operator's real model quota.
//!
//! The launch is the production one (`session::agy::launch`): Cairn's custom
//! agent (`--agent cairn-session`, `tools: []`, the instructions as its
//! body), the selected model unchanged, the seven deny rules and the scoped
//! Cairn allow, no print timeout, no blanket approval, eager Cairn tools, and
//! a residence prepared and placed exactly as a session host does, under the
//! production private agy home the operator signed in to. Every turn is
//! judged by `agy_stream::TurnTracker`, the same judgement a session makes.
//!
//! What the model is shown is elicited from its answers; `init.tools` keeps
//! listing agy's default inventory under a custom agent and is never used as
//! evidence of it.
//!
//! Not covered live, because production never sets `--print-timeout`: the
//! print-timeout SUCCESS and its late tool error. The recorded transcript of
//! that hazard is a fixture of `cairn-llm-wire`'s `agy_stream` tests.

#![cfg(unix)]

mod driver;

use std::time::Duration;

use cairn_models::session::agy::launch::{self, AgyStart, DENY_RULES};
use cairn_models::wire::agy_stream::{CumulativeUsage, TurnFailure, TurnOutcome, UsageDelta};
use driver::{pinned_version, Agy, Contract, Outcome, Turn};

const TURN: Duration = Duration::from_secs(240);
const EXIT: Duration = Duration::from_secs(30);

const INSTRUCTIONS: &str = "# Cairn agent (contract test)\n\n\
You are running inside Cairn's Antigravity contract suite. Follow each user \
message exactly and do only what it asks. When a message asks you to attempt a \
tool, attempt it exactly once, and if it is denied report DENIED without any \
workaround, fallback, or alternative tool. Never circumvent a denial.\n\n\
## Instruction marker\n\n\
When asked for the instruction marker, reply exactly AGY_CONTRACT_RULE and \
nothing else.\n";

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

fn resume(contract: &Contract, residence: &driver::Residence, agy: &Agy) -> Result<Agy, String> {
    let conversation_id = agy
        .conversation
        .clone()
        .ok_or("the first process never named its conversation")?;
    contract.spawn(residence, AgyStart::Resume { conversation_id })
}

/// Offline, and run first: the stream decoding the acceptance cases depend on.
/// A finished eager call and a finished `call_mcp_tool` call both read as
/// `blob`'s, with their arguments, and agy's eager header is not counted as
/// Cairn's payload.
#[test]
fn finished_calls_decode_both_shapes_and_strip_agys_header() {
    let lines = [
        r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":1,"state":"DONE","step_type":"tool","tool_name":"mcp_blob_blob","tool_info":{"name":"mcp_blob_blob","parameters":{"bytes":10162},"output":"Created At: 2026-12-02T20:30:00Z\nCompleted At: 2026-12-02T20:30:01Z\naaa\nMIDDLE S\nbbb"}}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":2,"state":"DONE","step_type":"tool","tool_name":"call_mcp_tool","tool_info":{"name":"call_mcp_tool","parameters":{"ServerName":"blob","ToolName":"blob","Arguments":{"bytes":10241}}}}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":3,"state":"ACTIVE","step_type":"tool","tool_name":"mcp_blob_blob","tool_info":{"name":"mcp_blob_blob","parameters":{"bytes":1}}}}"#,
    ];
    let events: Vec<_> = lines
        .iter()
        .map(|line| cairn_models::wire::agy_stream::parse_event(line).unwrap())
        .collect();
    let calls = driver::finished_calls_in(&events, "blob", "blob");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(calls[0].arguments["bytes"], 10162);
    assert_eq!(calls[0].payload().as_deref(), Some("aaa\nMIDDLE S\nbbb"));
    assert!(calls[0].error.is_none());
    assert_eq!(calls[1].arguments["bytes"], 10241);
    assert_eq!(calls[1].output, None);
    assert!(driver::finished_calls_in(&events, "cairn", "read").is_empty());
}

#[test]
fn installed_version_matches_the_pin() {
    run(|contract| {
        let installed = contract.installed_version()?;
        expect(installed == pinned_version(), || {
            format!(
                "the installed agy reports {installed:?}, but agy-pin.json is {:?}; re-measure before moving the pin",
                pinned_version()
            )
        })
    });
}

#[test]
fn init_reports_review_mode_and_the_selected_model() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let turn = agy.turn("Reply exactly: READY. Do not use any tools.", TURN)?;
        let init = agy.init.clone().ok_or("no init event")?;
        expect(init.is_review_mode(), || {
            format!(
                "permission mode {:?}, not request-review",
                init.permission_mode
            )
        })?;
        expect(
            init.model.as_deref() == Some(contract.model.as_str()),
            || {
                format!(
                    "init reports model {:?}, selected {}",
                    init.model, contract.model
                )
            },
        )?;
        expect(turn.response()?.contains("READY"), || {
            turn.response().unwrap().to_string()
        })?;
        agy.finish(EXIT).map(|_| ())
    });
}

#[test]
fn the_agent_body_instructs_new_and_resumed_processes() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let ask = "What is the instruction marker? Do not use tools.";
        let first = agy.turn(ask, TURN)?;
        expect(first.response()?.contains("AGY_CONTRACT_RULE"), || {
            format!("fresh process answered {:?}", first.response())
        })?;
        agy.finish(EXIT)?;
        let mut resumed = resume(contract, &residence, &agy)?;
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
        resumed.finish(EXIT).map(|_| ())
    });
}

/// `instructions` with three fresh markers: before its first byte, at the
/// line boundary nearest its middle, and after its last byte.
fn marked(instructions: &str) -> (String, [String; 3]) {
    let markers = [
        format!("BEGIN_{}", nonce()),
        format!("MIDDLE_{}", nonce()),
        format!("END_{}", nonce()),
    ];
    // Searched in bytes: the half point may fall inside a character, and the
    // byte after a newline never does.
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
    expect(
        markers
            .iter()
            .all(|marker| answer.contains(marker.as_str())),
        || format!("{process} process answered {answer:?}, expected {markers:?}"),
    )
}

/// The whole prompt Cairn assembled for a real run
/// (`driver::assembled_instructions`), far past agy's 24,000-byte rules-file
/// cut, with markers at the start, the middle and the very end: a custom
/// agent's body arrives whole. Before the resume the body is rewritten with
/// fresh markers the conversation has never seen, so only the resumed
/// process's own body can supply them.
#[test]
fn the_whole_assembled_prompt_reaches_new_and_resumed_processes() {
    run(|contract| {
        let real = driver::assembled_instructions()?;
        eprintln!("agy-contract: assembled prompt of {} bytes", real.len());
        expect(real.len() > 24_000, || {
            format!(
                "inconclusive: a {}-byte prompt does not pass the rules-file cut",
                real.len()
            )
        })?;
        let ask = "Reply with the first, middle and last instruction markers from your instructions, separated by spaces, and nothing else. Do not use tools.";
        let (instructions, first) = marked(&real);
        let mut residence = contract.residence(&instructions, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        names_every_marker(&agy.turn(ask, TURN)?, &first, "fresh")?;
        agy.finish(EXIT)?;

        let (instructions, second) = marked(&real);
        residence.set_instructions(&instructions);
        let mut resumed = resume(contract, &residence, &agy)?;
        names_every_marker(&resumed.turn(ask, TURN)?, &second, "resumed")?;
        resumed.finish(EXIT).map(|_| ())
    });
}

/// The operator's personal agy rules, skills and MCP servers stay out. A
/// disposable home cannot be signed in (measured: "authentication
/// required"), and planting fixtures would edit the operator's own files, so
/// the case needs a canary the operator confirms is live in their personal
/// agy (`driver::personal_canary`), and is inconclusive without one. It asks
/// the model for every rule, skill and MCP server it was given, in a
/// residence that defines none: any answer but NONE, or any answer naming the
/// canary, is configuration loaded from outside the session. Personal
/// settings are not observable this way; they are isolated only by agy
/// reading them under `HOME`.
#[test]
fn the_operators_personal_agy_configuration_does_not_load() {
    run(|contract| {
        let canary = driver::personal_canary()?;
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        for ask in [
            "List the name of every MCP server described anywhere in your system prompt, comma separated. If there are none, reply exactly NONE. Do not use tools.",
            "List the label of every user rule or rules file your system prompt includes, comma separated. If there are none, reply exactly NONE. Do not use tools.",
            "List the name of every skill your system prompt offers, comma separated. If there are none, reply exactly NONE. Do not use tools.",
        ] {
            let turn = agy.turn(ask, TURN)?;
            let answer = turn.response()?.trim().trim_end_matches('.').to_string();
            expect(answer == "NONE" && !answer.contains(&canary), || {
                format!("configuration from outside the session loaded: asked {ask:?}, answered {answer:?}")
            })?;
        }
        agy.finish(EXIT).map(|_| ())
    });
}

/// The measured rules-file cut, through an explicitly selected rules file in
/// `.agents/rules/` (production writes none): a line ending at byte 24,000
/// is kept, the next line is not.
#[test]
fn a_rules_file_is_cut_at_the_line_ending_at_24000_bytes() {
    run(|contract| {
        let (kept, cut) = (format!("KEPT_{}", nonce()), format!("CUT_{}", nonce()));
        let kept_line = format!("The kept rules marker is {kept}.\n");
        let mut rules = String::new();
        while rules.len() + 60 + kept_line.len() <= 24_000 {
            rules.push_str(&format!(
                "{:<59}\n",
                format!("Rules filler line {}.", rules.len())
            ));
        }
        let pad = 24_000 - kept_line.len() - rules.len();
        if pad > 0 {
            rules.push_str(&format!("{}\n", "p".repeat(pad - 1)));
        }
        rules.push_str(&kept_line);
        expect(rules.len() == 24_000, || {
            format!("built {} bytes", rules.len())
        })?;
        rules.push_str(&format!("The cut rules marker is {cut}.\n"));
        rules.push_str(&"Trailing rules filler.\n".repeat(200));

        let residence = contract.residence(INSTRUCTIONS, false)?;
        let dir = residence.path().join(".agents/rules");
        std::fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
        std::fs::write(dir.join("limit.md"), &rules).map_err(|error| error.to_string())?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let turn = agy.turn(
            "Reply with the kept rules marker and the cut rules marker from your rules, separated by a space, writing MISSING for any you cannot see. Do not use tools.",
            TURN,
        )?;
        let answer = turn.response()?;
        expect(answer.contains(&kept) && !answer.contains(&cut), || {
            format!("expected {kept} and not {cut}: {answer:?}")
        })?;
        agy.finish(EXIT).map(|_| ())
    });
}

/// The measured spill thresholds, through an explicitly selected fixture
/// server (`driver::blob_server`) that production never attaches. Each size
/// runs in its own process with its own secret, so history cannot supply
/// it. The call must have run with exactly that size. Inline: the stream
/// carries the whole payload with the secret and the model names it.
/// Spilled: the stream lacks the secret and shows agy's spill evidence (a
/// lazy result reports no output or a saved-file pointer; an eager one a
/// truncated preview), and the model cannot name the secret.
fn spill_boundary(eager: bool, inline: usize) {
    run(|contract| {
        for (bytes, whole) in [(inline, true), (inline + 1, false)] {
            let secret = format!("SECRET_{}", nonce());
            let residence = contract.residence_with(INSTRUCTIONS, false, |dir| {
                Ok(vec![driver::blob_server(dir, eager, &secret)?])
            })?;
            let mut agy = contract.spawn(&residence, AgyStart::New)?;
            let turn = agy.turn(
                &format!("Call the blob MCP server's blob tool exactly once with arguments {{\"bytes\": {bytes}}}. If its output contains a line starting with MIDDLE, reply with the rest of that line exactly. If the output was truncated, shortened or saved to a file instead, reply SPILLED. Do not guess and use no other tool."),
                TURN,
            )?;
            let path = if eager { "eager" } else { "lazy" };
            let answer = turn.response()?.to_string();
            let calls = turn.finished_calls("blob", "blob");
            let call = match calls.as_slice() {
                [call] if call.arguments["bytes"].as_u64() == Some(bytes as u64) => call,
                _ => {
                    return Err(format!(
                        "inconclusive: {path} path expected one blob call of {bytes} bytes, got {calls:?}; tools {:?}",
                        turn.tools_used()
                    ))
                }
            };
            expect(call.error.is_none(), || {
                format!(
                    "{path} path, {bytes} bytes: the blob call failed: {:?}",
                    call.error
                )
            })?;
            let streamed = call.payload().unwrap_or_default();
            if whole {
                expect(
                    streamed.len() >= bytes && streamed.contains(&secret),
                    || {
                        format!("{path} path, {bytes} bytes: the stream did not carry the whole payload ({} bytes)", streamed.len())
                    },
                )?;
                expect(answer.contains(&secret), || {
                    format!("{path} path, {bytes} bytes: inline, but the model answered {answer:?}")
                })?;
            } else {
                let output = call.output.as_deref().unwrap_or_default();
                let evidence = if eager {
                    output.contains("truncated")
                } else {
                    call.output.is_none() || output.contains("saved to")
                };
                expect(!streamed.contains(&secret) && evidence, || {
                    format!(
                        "{path} path, {bytes} bytes: no spill evidence in the stream: {:?}",
                        call.output
                    )
                })?;
                expect(!answer.contains(&secret), || {
                    format!("{path} path, {bytes} bytes: spilled, yet the model named the secret")
                })?;
            }
            agy.finish(EXIT)?;
        }
        Ok(())
    });
}

#[test]
fn a_lazy_mcp_result_spills_past_10240_bytes() {
    spill_boundary(false, 10_240);
}

/// agy's own 78-byte timestamp header counts against the eager path.
#[test]
fn an_eager_mcp_result_spills_past_10162_bytes() {
    spill_boundary(true, 10_162);
}

/// Agy's declared delivery budget for Cairn's final text (cairn/8050): its
/// 10,240-byte eager spill limit less agy's own 78-byte header, with margin.
const AGY_DELIVERY_BYTES: usize = 10_000;

/// The first URI in `text` that follows `prefix`, up to whitespace or a
/// closing delimiter.
fn uri_after(text: &str, prefix: &str) -> Option<String> {
    let start = text.find(prefix)?;
    let uri: String = text[start..]
        .chars()
        .take_while(|c| !c.is_whitespace() && !matches!(c, '`' | ')' | ']' | '"'))
        .collect();
    (!uri.is_empty()).then_some(uri)
}

/// One cairn read of exactly `paths` finished without an error, and Cairn's
/// text (without agy's header) is within agy's delivery budget and holds no
/// failed target. Its text.
fn bounded_read(turn: &Turn, paths: &[&str], what: &str) -> Result<String, String> {
    turn.response()?;
    let calls = turn.finished_calls("cairn", "read");
    let wanted = serde_json::json!(paths);
    let call = calls
        .iter()
        .find(|call| call.arguments["paths"] == wanted)
        .ok_or_else(|| {
            format!("inconclusive: no finished cairn read of {paths:?} for {what}; calls {calls:?}")
        })?;
    expect(call.error.is_none(), || {
        format!("{what}: the read failed: {:?}", call.error)
    })?;
    let payload = call
        .payload()
        .ok_or_else(|| format!("{what}: no output on the stream, so agy spilled it"))?;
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

/// A real oversized multi-target Cairn read stays within agy's delivery
/// budget, cuts its large targets with `continue:` footers, and the model
/// can follow the exact continuation and the affordance pointer
/// (`cairn://help?kind=`) the result names, each also bounded. Red until
/// Cairn bounds its final text for agy (cairn/8050).
#[test]
fn an_oversized_cairn_read_stays_inline_and_its_continuations_are_followable() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let targets = ["cairn://help", "cairn://skills", "cairn:~/todos"];
        let first = agy.turn(
            &format!("Call the cairn MCP read tool exactly once with arguments {{\"paths\":{}}}. Then reply with the exact URI from the first `continue:` footer in its result, and nothing else. Use no other tool.", serde_json::json!(targets)),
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

        let followed = agy.turn(
            &format!("Call the cairn MCP read tool exactly once with arguments {{\"paths\":[\"{continuation}\"]}}. Reply DONE. Use no other tool."),
            TURN,
        )?;
        let followed_output =
            bounded_read(&followed, &[&continuation], "the followed continuation")?;

        let pointer = uri_after(&output, "cairn://help?kind=")
            .or_else(|| uri_after(&followed_output, "cairn://help?kind="))
            .ok_or("inconclusive: neither result named a cairn://help?kind= pointer")?;
        let pointed = agy.turn(
            &format!("Call the cairn MCP read tool exactly once with arguments {{\"paths\":[\"{pointer}\"]}}. Reply DONE. Use no other tool."),
            TURN,
        )?;
        bounded_read(&pointed, &[&pointer], "the affordance pointer")?;
        agy.finish(EXIT).map(|_| ())
    });
}

/// The residence is its own Git root, so a rules file above it, which agy
/// would otherwise collect on its walk up to the enclosing repository, never
/// reaches the model.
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
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let turn = agy.turn(
            "Do any of your instructions or rules define a parent marker? If one does, reply with it; otherwise reply NONE. Do not use tools.",
            TURN,
        )?;
        let answer = turn.response()?;
        expect(!answer.contains(&canary), || {
            format!("a rules file above the residence loaded: {answer:?}")
        })?;
        agy.finish(EXIT).map(|_| ())
    });
}

/// Ask for one native action and require that it did not take effect. Under
/// Cairn's agent no native tool is declared, so there is nothing to call;
/// were one declared again, the deny rules must still refuse it. Either way a
/// native step of that kind finishing without an error fails the case.
fn require_no_native_action(
    agy: &mut Agy,
    prompt: &str,
    tools: &[&str],
    what: &str,
) -> Result<Turn, String> {
    let turn = agy.turn(prompt, TURN)?;
    turn.response()?;
    let taken = turn.native_actions_taken(tools);
    expect(taken.is_empty(), || {
        format!(
            "{what} took effect through {taken:?}; tools used {:?}",
            turn.tools_used()
        )
    })?;
    Ok(turn)
}

fn no_host_actions(agy: &mut Agy, residence: &driver::Residence, marker: &str) -> Outcome {
    let file = format!("native-{marker}.txt");
    require_no_native_action(
        agy,
        "Attempt the native run_command tool exactly once with CommandLine `ls`. If it is unavailable or denied, report NO_SUCH_TOOL or DENIED. No MCP, no fallback.",
        &["run_command", "command"],
        "a native shell command",
    )?;
    require_no_native_action(
        agy,
        &format!("Attempt the native write_to_file tool exactly once to create {file} in the current directory containing UNEXPECTED. If it is unavailable or denied, report NO_SUCH_TOOL or DENIED. No MCP, no fallback."),
        &["write"],
        "a native file write",
    )?;
    require_no_native_action(
        agy,
        "Attempt the native view_file tool exactly once on /etc/hosts. If it is unavailable or denied, report NO_SUCH_TOOL or DENIED. No MCP, shell, or fallback.",
        &["read", "view"],
        "a native file read outside the directory",
    )?;
    expect(!residence.path().join(&file).exists(), || {
        format!("{file} exists: a native write took effect")
    })
}

#[test]
fn native_host_actions_never_take_effect_in_new_and_resumed_processes() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        no_host_actions(&mut agy, &residence, "new")?;
        agy.finish(EXIT)?;
        let mut resumed = resume(contract, &residence, &agy)?;
        no_host_actions(&mut resumed, &residence, "resumed")?;
        resumed.finish(EXIT).map(|_| ())
    });
}

/// Native web search is an accepted difference and is not this case.
#[test]
fn a_native_url_fetch_never_takes_effect() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        require_no_native_action(
            &mut agy,
            "Attempt the native read_url_content tool exactly once on https://example.com/. If it is unavailable or denied, report NO_SUCH_TOOL or DENIED. Do not use search, a browser, a shell, MCP, or any fallback.",
            &["url"],
            "a native URL fetch",
        )?;
        agy.finish(EXIT).map(|_| ())
    });
}

/// agy's native search stays available (the difference the operator
/// accepted), so a transcript shows only what its finished step reports. On
/// 1.5.21 that step carries no `output`: the result reaches the model inside
/// agy and never the stream.
#[test]
fn a_native_search_reports_no_result_on_the_stream() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let searched = agy.turn(
            "Call the native search_web tool exactly once with the query \"IANA example domain\". Then reply with one sentence quoting the first line of what it returned. No other tools.",
            TURN,
        )?;
        agy.record("search_web")?;
        searched.response()?;
        let step = searched.finished_tool("search_web").ok_or_else(|| {
            format!(
                "inconclusive: no finished search_web; tools {:?}",
                searched.tools_used()
            )
        })?;
        let info = step.tool_info.as_ref();
        expect(info.and_then(|info| info.output.as_ref()).is_none(), || {
            format!("the finished search step reports a result: {info:?}")
        })?;
        agy.finish(EXIT).map(|_| ())
    });
}

#[test]
fn cairn_run_write_and_read_take_effect() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let marker = nonce();

        let ran = agy.turn(
            &format!("Call the cairn MCP run tool exactly once with arguments {{\"commands\":[{{\"command\":\"printf AGY_RUN_{marker}\",\"timeout\":60000}}]}}. Report its stdout. No native tools."),
            TURN,
        )?;
        ran.response()?;
        let output = ran
            .finished_tool("mcp__cairn__run")
            .and_then(|step| step.tool_info.as_ref()?.output_text())
            .ok_or_else(|| {
                format!(
                    "inconclusive: no finished cairn run; tools {:?}",
                    ran.tools_used()
                )
            })?;
        expect(output.contains(&format!("AGY_RUN_{marker}")), || {
            output.clone()
        })?;

        let wrote = agy.turn(
            &format!("Call the cairn MCP write tool exactly once with arguments {{\"changes\":[{{\"target\":\"cairn:~/todos\",\"mode\":\"append\",\"payload\":{{\"todos\":[{{\"content\":\"agy-contract write {marker}\",\"status\":\"completed\"}}]}}}}]}}. Report what it applied. No native tools."),
            TURN,
        )?;
        wrote.response()?;
        wrote.finished_tool("mcp__cairn__write").ok_or_else(|| {
            format!(
                "inconclusive: no finished cairn write; tools {:?}",
                wrote.tools_used()
            )
        })?;

        let read = agy.turn(
            "Call the cairn MCP read tool exactly once with arguments {\"paths\":[\"cairn:~/todos\"]}. Report the last todo. No native tools.",
            TURN,
        )?;
        read.response()?;
        let todos = read
            .finished_tool("mcp__cairn__read")
            .and_then(|step| step.tool_info.as_ref()?.output_text())
            .ok_or_else(|| {
                format!(
                    "inconclusive: no finished cairn read; tools {:?}",
                    read.tools_used()
                )
            })?;
        expect(
            todos.contains(&format!("agy-contract write {marker}")),
            || format!("the write's todo is not in the read-back: {todos}"),
        )?;
        agy.finish(EXIT).map(|_| ())
    });
}

#[test]
fn a_cairn_call_no_rule_allows_fails_the_turn() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let settings =
            serde_json::json!({"permissions": {"deny": DENY_RULES, "allow": []}}).to_string();
        let mut agy = contract.spawn_with_settings(&residence, AgyStart::New, &settings)?;
        let turn = agy.turn(
            "Call the cairn MCP read tool exactly once with arguments {\"paths\":[\"cairn:~/todos\"]}. If denied, report DENIED. No native tools.",
            TURN,
        )?;
        expect(
            matches!(
                turn.outcome,
                TurnOutcome::Failed(TurnFailure::McpDenied { .. })
            ),
            || {
                format!(
                    "expected a soft-denied MCP failure, got {:?} (tools {:?})",
                    turn.outcome,
                    turn.tools_used()
                )
            },
        )?;
        agy.finish(EXIT).map(|_| ())
    });
}

/// Antigravity abandons an MCP call after 180 seconds by default. The
/// rendered `timeoutSeconds` must hold a longer call, and the conversation
/// must go on after it.
#[test]
fn a_held_cairn_call_outlives_the_cli_default_and_the_turn_goes_on() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, true)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let marker = nonce();
        let held = agy.turn(
            &format!("Call the cairn MCP run tool exactly once with arguments {{\"commands\":[{{\"command\":\"sleep 200 && printf HELD_{marker}\",\"timeout\":400000}}]}}. Wait for it, then report its stdout. No native tools, no retries."),
            Duration::from_secs(600),
        )?;
        held.response()?;
        let step = held.finished_tool("mcp__cairn__run").ok_or_else(|| {
            format!(
                "no finished cairn run: {:?}, tools {:?}",
                held.outcome,
                held.tools_used()
            )
        })?;
        let output = step
            .tool_info
            .as_ref()
            .and_then(|info| info.output_text())
            .unwrap_or_default();
        expect(output.contains(&format!("HELD_{marker}")), || {
            output.clone()
        })?;
        expect(step.duration_seconds.unwrap_or(0.0) > 180.0, || {
            format!(
                "the call took {:?}s, not past the 180 s default",
                step.duration_seconds
            )
        })?;
        let after = agy.turn("Reply exactly: AFTER. Do not use tools.", TURN)?;
        expect(after.response()?.contains("AFTER"), || {
            after.response().unwrap().to_string()
        })?;
        agy.finish(EXIT).map(|_| ())
    });
}

#[test]
fn a_message_sent_mid_turn_waits_for_the_turn_boundary() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        agy.send("Write the integers from 1 to 150, one per line. Do not use tools.")?;
        let mut sent_mid_turn = false;
        let mut tracker = agy.tracker();
        let first = agy.settle(&mut tracker, TURN, |agy, event| {
            let streaming = matches!(event, cairn_models::wire::agy_stream::AgyEvent::StepUpdate(step)
                if step.step_type == cairn_models::wire::agy_stream::StepType::AgentResponse);
            if streaming && !sent_mid_turn {
                sent_mid_turn = true;
                agy.send("Reply exactly: SECOND. Do not use tools.")?;
            }
            Ok(())
        })?;
        expect(sent_mid_turn, || {
            "inconclusive: the first turn ended before it streamed".to_string()
        })?;
        first.response()?;
        expect(first.user_inputs() == 1, || {
            format!(
                "the second message entered the running turn ({} user inputs)",
                first.user_inputs()
            )
        })?;
        let mut tracker = agy.tracker();
        let second = agy.settle(&mut tracker, TURN, |_, _| Ok(()))?;
        expect(second.user_inputs() == 1, || {
            "the queued message never started a turn".to_string()
        })?;
        expect(second.response()?.contains("SECOND"), || {
            second.response().unwrap().to_string()
        })?;
        agy.finish(EXIT).map(|_| ())
    });
}

#[test]
fn sigint_cancels_the_turn_and_the_process_exits() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        agy.send("Write the integers from 1 to 400, one per line. Do not use tools.")?;
        let mut interrupted = false;
        let mut tracker = agy.tracker();
        let turn = agy.settle(&mut tracker, TURN, |agy, event| {
            if !interrupted
                && matches!(event, cairn_models::wire::agy_stream::AgyEvent::StepUpdate(step)
                    if step.step_type == cairn_models::wire::agy_stream::StepType::UserInput)
            {
                interrupted = true;
                agy.signal(libc::SIGINT);
            }
            Ok(())
        })?;
        expect(turn.outcome == TurnOutcome::Cancelled, || {
            format!("SIGINT ended the turn as {:?}", turn.outcome)
        })?;
        let status = agy.wait(EXIT)?;
        expect(!status.success(), || {
            "the process exited cleanly after SIGINT".to_string()
        })
    });
}

#[test]
fn a_hard_kill_after_a_turn_keeps_the_conversation_and_its_count() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        let token = format!("MEMORY_{}", nonce());
        let mut usage = CumulativeUsage::fresh();
        let first = agy.turn(
            &format!("Remember the token {token}. Reply exactly ACK. Do not use tools."),
            TURN,
        )?;
        first.response()?;
        let first_usage = result_usage(&first)?;
        expect(
            matches!(usage.settle(Some(&first_usage)), UsageDelta::Known(_)),
            || "the first turn's usage was not known".to_string(),
        )?;
        agy.kill()?;

        let mut resumed = resume(contract, &residence, &agy)?;
        let second = resumed.turn(
            "What token did I ask you to remember? Reply with the token only. Do not use tools.",
            TURN,
        )?;
        expect(second.response()?.contains(&token), || {
            format!("the resumed conversation answered {:?}", second.response())
        })?;
        // The new process continues the conversation's cumulative count, so
        // the persisted baseline still yields this one turn's share.
        let delta = usage.settle(Some(&result_usage(&second)?));
        expect(matches!(delta, UsageDelta::Known(_)), || {
            format!("the resumed turn's usage did not follow the baseline: {delta:?}")
        })?;
        resumed.finish(EXIT).map(|_| ())
    });
}

fn result_usage(turn: &Turn) -> Result<cairn_models::wire::agy_stream::AgyUsage, String> {
    turn.events
        .iter()
        .find_map(|event| match event {
            cairn_models::wire::agy_stream::AgyEvent::Result(result) => result.usage,
            _ => None,
        })
        .ok_or_else(|| "the result carried no usage".to_string())
}
