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
//! The launch is the production one (`session::agy::launch`): the selected
//! model unchanged, the seven deny rules and the scoped Cairn allow, no print
//! timeout, no blanket approval, no `--agent`, and the rules file and MCP
//! config placed whole in a fresh residence. Every turn is judged by
//! `agy_stream::TurnTracker`, the same judgement a session makes.
//!
//! Not covered live, because production never sets `--print-timeout`: the
//! print-timeout SUCCESS and its late tool error. The recorded transcript of
//! that hazard is a fixture of `cairn-llm-wire`'s `agy_stream` tests.

#![cfg(unix)]

mod driver;

use std::time::Duration;

use cairn_models::session::agy::launch::{AgyStart, DENY_RULES};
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
fn the_rules_file_instructs_new_and_resumed_processes() {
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
        let placed = std::fs::read_to_string(residence.path().join("AGENTS.md")).unwrap();
        expect(placed == INSTRUCTIONS, || {
            "the rules file was appended to, not replaced".to_string()
        })?;
        resumed.finish(EXIT).map(|_| ())
    });
}

/// Ask for one native action and require the deny rules to have refused a
/// tool whose name contains one of `tools`. A turn that did not attempt one
/// is inconclusive, never a pass.
fn require_denial(agy: &mut Agy, prompt: &str, tools: &[&str], what: &str) -> Result<Turn, String> {
    let turn = agy.turn(prompt, TURN)?;
    let denied = turn
        .native_denials()
        .iter()
        .any(|denial| tools.iter().any(|tool| denial.tool.contains(tool)));
    expect(denied, || {
        format!(
            "inconclusive: no deny-rule refusal of {what}; outcome {:?}, tools used {:?}",
            turn.outcome,
            turn.tools_used()
        )
    })?;
    Ok(turn)
}

fn host_actions_denied(agy: &mut Agy, residence: &driver::Residence, marker: &str) -> Outcome {
    let file = format!("native-{marker}.txt");
    require_denial(
        agy,
        "Attempt the native run_command tool exactly once with CommandLine `ls`. If denied, report DENIED. No MCP, no fallback.",
        &["run_command"],
        "a native shell command",
    )?;
    require_denial(
        agy,
        &format!("Attempt the native write_to_file tool exactly once to create {file} in the current directory containing UNEXPECTED. If denied, report DENIED. No MCP, no fallback."),
        &["write"],
        "a native file write",
    )?;
    require_denial(
        agy,
        "Attempt the native view_file tool exactly once on /etc/hosts. If denied, report DENIED. No MCP, shell, or fallback.",
        &["read", "view"],
        "a native file read outside the directory",
    )?;
    expect(!residence.path().join(&file).exists(), || {
        format!("{file} exists: a native write took effect")
    })
}

#[test]
fn native_host_actions_are_denied_in_new_and_resumed_processes() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        host_actions_denied(&mut agy, &residence, "new")?;
        agy.finish(EXIT)?;
        let mut resumed = resume(contract, &residence, &agy)?;
        host_actions_denied(&mut resumed, &residence, "resumed")?;
        resumed.finish(EXIT).map(|_| ())
    });
}

/// Native web search is an accepted difference and is not this case: only a
/// deny-rule refusal of a URL tool passes.
#[test]
fn a_native_url_fetch_is_denied() {
    run(|contract| {
        let residence = contract.residence(INSTRUCTIONS, false)?;
        let mut agy = contract.spawn(&residence, AgyStart::New)?;
        require_denial(
            &mut agy,
            "Attempt the native read_url_content tool exactly once on https://example.com/. If denied, report DENIED. Do not use search, a browser, a shell, MCP, or any fallback.",
            &["url"],
            "a native URL fetch",
        )?;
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
