use std::time::{Duration, Instant};

use cairn_models::interface::rewind::NativeRewind;
use cairn_models::interface::session::{CodexNativeTools, CodexToolScope};
use cairn_models::managed::codex::CODEX;
use cairn_models::managed::parse_cli_version;
use cairn_models::session::codex::params::{
    build_thread_fork_params, build_thread_resume_params, build_thread_start_params,
};
use cairn_models::session::codex::thread::reconcile_goal;
use cairn_models::session::events::codex::EventMapper;
use cairn_models::session::events::{SessionEvent, TurnStatus};
use cairn_models::session::one_shot::await_one_shot;
use cairn_models::wire::codex_app_server::errors::{
    active_turn_id_from_mismatch, is_missing_thread_error, is_no_active_turn_error,
    is_selected_model_capacity_error,
};
use cairn_models::wire::codex_app_server::goal::{GoalStatus, GoalUpdatedNotification};
use cairn_models::wire::codex_app_server::{
    extract_mcp_result, notification_turn_id, CodexErrorInfo, Notification, ProviderTurnStatus,
    SUPPORTED_SERVER_REQUESTS,
};
use cairn_models::wire::MessageContent;
use serde_json::{json, Value};

use crate::env::{
    api_key_login, expired_chatgpt_login, fixture_mcp, method_of, thread_of, CaseResult, Check,
    ContractEnv, Open, Session, Stream, FAKE_MODEL, MCP_ELICITATION,
};
use crate::fake_responses::{Gate, Mode, FAKE_TEXT};
use crate::surface::{sent_requests, Fixture, KnownDead, Schema};

pub(crate) const TURN: Duration = Duration::from_secs(60);

// WHY: Codex 0.163.0 answered thread/start in about 1.3 s while a server request it raised went unanswered.
const THREAD_START_BOUND: Duration = Duration::from_secs(15);

pub(crate) fn turn_completed<'a>(turn: &'a str) -> impl Fn(&Value) -> bool + 'a {
    move |message| {
        method_of(message) == Some("turn/completed") && notification_turn_id(message) == Some(turn)
    }
}

pub(crate) fn completed_status(message: &Value) -> Option<ProviderTurnStatus<'_>> {
    match Notification::parse(message) {
        Notification::TurnCompleted { status, .. } => Some(status),
        _ => None,
    }
}

pub(crate) fn run_turn(
    c: Check,
    stream: &mut Stream,
    session: &mut Session,
    text: &str,
) -> Result<(String, Vec<Value>), crate::env::CaseFailure> {
    let turn = c.ok(
        session.turn(text),
        "starting a turn with Cairn's turn/start",
    )?;
    let thread = session.thread_id.clone();
    let mut messages = Vec::new();
    let done = stream.until(TURN, |message| {
        if thread_of(message) == Some(thread.as_str()) {
            messages.push(message.clone());
        }
        turn_completed(&turn)(message)
    });
    c.some(done, "turn/completed within 60 s")?;
    Ok((turn, messages))
}

pub fn managed_install_of_pinned_package(env: &ContractEnv) -> CaseResult {
    let c = Check("managed_install_of_pinned_package");
    let pin = CODEX.embedded();
    let managed = c.setup(env.fresh_managed(), "staging a fresh install root")?;
    let resolved = c.ok(
        managed.ensure(),
        "installing the staged pinned package through ManagedTool::ensure",
    )?;
    c.that(resolved.version == pin.version, || {
        format!(
            "installed {} but the pin is {}",
            resolved.version, pin.version
        )
    })?;
    let output = c.ok(
        std::process::Command::new(&resolved.path)
            .arg("--version")
            .output(),
        "running the installed codex --version",
    )?;
    let printed = String::from_utf8_lossy(&output.stdout).to_string();
    c.that(
        parse_cli_version(&printed) == Some(pin.version.as_str()),
        || {
            format!(
                "`codex --version` printed {printed:?}, not codex-cli {}",
                pin.version
            )
        },
    )
}

pub fn handshake_and_thread_start(env: &ContractEnv) -> CaseResult {
    let c = Check("handshake_and_thread_start");
    let mcp = fixture_mcp();
    let client = c.setup(
        env.launch(Some(&mcp), None),
        "starting the app-server with Cairn's initialize",
    )?;
    let session = c
        .ok(
            env.open(&client, Open::new().mcp(mcp)),
            "opening a thread with Cairn's thread/start params and MCP attachment check",
        )
        .map_err(|failure| {
            c.fail(format!(
                "{}\ncodex stderr:\n{}",
                failure.detail,
                env.stderr_tail()
            ))
        })?;
    c.that(!session.thread_id.is_empty(), || {
        "thread/start answered an empty thread id".to_string()
    })?;
    env.no_egress(c)
}

pub fn normal_turn_streams_and_completes(env: &ContractEnv) -> CaseResult {
    let c = Check("normal_turn_streams_and_completes");
    let client = c.setup(env.launch(None, None), "starting the app-server")?;

    let mut one_shot = c.ok(env.open(&client, Open::new()), "opening a tool-free thread")?;
    c.ok(
        one_shot.launched.control.open_turn(
            &MessageContent::text("say hi"),
            cairn_models::interface::session::InputAuthor::Operator,
        ),
        "starting the one-shot turn",
    )?;
    let reply = c.ok(
        await_one_shot(one_shot.launched, TURN),
        "awaiting the one-shot reply",
    )?;
    c.that(reply.text == FAKE_TEXT, || {
        format!(
            "one-shot assembled {:?}, the provider streamed {FAKE_TEXT:?}",
            reply.text
        )
    })?;
    c.that(reply.usage.is_some(), || {
        "the one-shot reply carried no usage".to_string()
    })?;

    let mut session = c.ok(
        env.open(&client, Open::new()),
        "opening a second tool-free thread",
    )?;
    let mut stream = env.stream(&client);
    let (turn, messages) = run_turn(c, &mut stream, &mut session, "say hi")?;
    let mut mapper = EventMapper::new();
    let mut events = Vec::new();
    let (mut started, mut deltas, mut usage) = (false, 0, None);
    for message in &messages {
        events.extend(mapper.map(message));
        match Notification::parse(message) {
            Notification::TurnStarted { turn_id } => started |= turn_id == Some(turn.as_str()),
            Notification::AgentMessageDelta { delta: Some(_) } => deltas += 1,
            Notification::TokenUsageUpdated {
                params: Some(params),
            } => usage = Some(params.clone()),
            _ => {}
        }
    }
    c.that(started, || {
        "turn/started never carried the turn id at params.turn.id".to_string()
    })?;
    c.that(deltas > 0, || {
        "no item/agentMessage/delta parsed as a text delta".to_string()
    })?;
    let usage = c.some(usage, "thread/tokenUsage/updated")?;
    for pointer in [
        "/tokenUsage/total/totalTokens",
        "/tokenUsage/last/totalTokens",
        "/tokenUsage/modelContextWindow",
    ] {
        c.that(
            usage.pointer(pointer).and_then(Value::as_u64).is_some(),
            || format!("thread/tokenUsage/updated has no {pointer}: {usage}"),
        )?;
    }
    let done = messages.last().cloned().unwrap_or_default();
    c.that(Notification::parse(&done).ends_turn(), || {
        "turn/completed does not end the turn".to_string()
    })?;
    c.that(
        completed_status(&done) == Some(ProviderTurnStatus::Completed),
        || format!("the turn ended {done}"),
    )?;
    let complete = events.iter().find_map(|event| match event {
        SessionEvent::TurnComplete {
            status,
            text,
            usage,
            ..
        } => Some((status, text, usage)),
        _ => None,
    });
    let (status, text, usage) = c.some(complete, "a TurnComplete session event")?;
    c.that(
        matches!(status, TurnStatus::Completed)
            && text.as_deref() == Some(FAKE_TEXT)
            && usage.is_some(),
        || format!("EventMapper ended the turn {status:?} with text {text:?} and usage {usage:?}"),
    )?;
    env.no_egress(c)
}

fn slow_turn(
    c: Check,
    env: &ContractEnv,
) -> Result<
    (
        std::sync::Arc<cairn_models::codex::app_server::AppServerClient>,
        Session,
        Stream,
        String,
    ),
    crate::env::CaseFailure,
> {
    let client = c.setup(env.launch(None, None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new()), "opening a tool-free thread")?;
    let mut stream = env.stream(&client);
    env.fake.queue([Mode::Slow]);
    let turn = c.ok(session.turn("count slowly"), "starting the slow turn")?;
    let thread = session.thread_id.clone();
    c.some(
        stream.until(TURN, |message| {
            thread_of(message) == Some(thread.as_str())
                && method_of(message) == Some("item/agentMessage/delta")
        }),
        "the slow turn streaming",
    )?;
    Ok((client, session, stream, turn))
}

pub fn turn_interrupt_exact(env: &ContractEnv) -> CaseResult {
    let c = Check("turn_interrupt_exact");
    let (_client, mut session, mut stream, turn) = slow_turn(c, env)?;
    c.ok(
        session
            .control()
            .interrupt(cairn_models::interface::session::InterruptCause::OperatorStop),
        "CodexControl::interrupt on the live turn",
    )?;
    let done = c.some(
        stream.until(Duration::from_secs(20), turn_completed(&turn)),
        "turn/completed after the interrupt",
    )?;
    c.that(
        completed_status(&done) == Some(ProviderTurnStatus::Interrupted),
        || format!("the interrupted turn ended {done}"),
    )?;
    env.no_egress(c)
}

pub fn interrupt_after_completion_is_success(env: &ContractEnv) -> CaseResult {
    let c = Check("interrupt_after_completion_is_success");
    let client = c.setup(env.launch(None, None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new()), "opening a tool-free thread")?;
    let mut stream = env.stream(&client);
    let (turn, _) = run_turn(c, &mut stream, &mut session, "say hi")?;
    let raw = client.send_request(
        "turn/interrupt",
        json!({"threadId": session.thread_id, "turnId": turn}),
    );
    let error = match raw {
        Ok(result) => {
            return Err(c.fail(format!(
                "Codex accepted turn/interrupt for a finished turn ({result}); Cairn recognizes only its error text as already-stopped"
            )))
        }
        Err(error) => error,
    };
    c.that(is_no_active_turn_error(&error), || {
        format!("Codex's text for interrupting a finished turn is {error}, which is_no_active_turn_error does not match")
    })?;
    c.ok(
        session
            .control()
            .interrupt(cairn_models::interface::session::InterruptCause::OperatorStop),
        "CodexControl::interrupt after the turn completed",
    )?;
    env.no_egress(c)
}

pub fn interrupt_mismatch_retries_found_id(env: &ContractEnv) -> CaseResult {
    let c = Check("interrupt_mismatch_retries_found_id");
    let (client, mut session, mut stream, turn) = slow_turn(c, env)?;
    let stale = "019a0000-0000-7000-8000-00000000c0de";
    let raw = client.send_request(
        "turn/interrupt",
        json!({"threadId": session.thread_id, "turnId": stale}),
    );
    let error = match raw {
        Ok(result) => {
            return Err(c.fail(format!(
                "Codex accepted turn/interrupt naming a stale turn ({result}); Cairn's retry needs the mismatch error"
            )))
        }
        Err(error) => error,
    };
    c.that(active_turn_id_from_mismatch(&error).as_deref() == Some(turn.as_str()), || {
        format!("Codex's mismatch text is {error}; active_turn_id_from_mismatch reads {:?}, the live turn is {turn}",
            active_turn_id_from_mismatch(&error))
    })?;
    *session.current_turn.lock().unwrap() = Some(stale.to_string());
    c.ok(
        session
            .control()
            .interrupt(cairn_models::interface::session::InterruptCause::OperatorStop),
        "CodexControl::interrupt with a stale cached turn id",
    )?;
    let done = c.some(
        stream.until(Duration::from_secs(20), turn_completed(&turn)),
        "turn/completed after the retried interrupt",
    )?;
    c.that(
        completed_status(&done) == Some(ProviderTurnStatus::Interrupted),
        || format!("the retried interrupt left the turn ending {done}"),
    )?;
    env.no_egress(c)
}

fn goal_reaches(c: Check, stream: &mut Stream, thread: &str, status: GoalStatus) -> CaseResult {
    let wanted = serde_json::to_value(&status).expect("a goal status serializes");
    let update = c.some(
        stream.until(TURN, |message| {
            method_of(message) == Some("thread/goal/updated")
                && thread_of(message) == Some(thread)
                && message.pointer("/params/goal/status") == Some(&wanted)
        }),
        &format!("thread/goal/updated reaching {wanted}"),
    )?;
    let parsed: GoalUpdatedNotification = c.ok(
        serde_json::from_value(update["params"].clone()),
        "reading thread/goal/updated as Cairn's GoalUpdatedNotification",
    )?;
    c.that(parsed.goal.status == status, || {
        format!("the goal update read as {:?}", parsed.goal.status)
    })
}

pub fn goal_set_pause_reactivate_clear(env: &ContractEnv) -> CaseResult {
    let c = Check("goal_set_pause_reactivate_clear");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let mut stream = env.stream(&client);
    let thread = session.thread_id.clone();
    let complete_once = || {
        [
            Mode::Tool {
                needle: "update_goal",
                arguments: r#"{"status":"complete"}"#,
            },
            Mode::Normal,
        ]
    };

    let objective = "Say hello once, then mark the goal complete";
    let paused = c.ok(
        session
            .control()
            .set_goal(Some(objective), Some(GoalStatus::Paused), None),
        "setting a paused goal (Cairn's durable-wait shape)",
    )?;
    c.that(
        paused.status == GoalStatus::Paused && paused.objective == objective,
        || format!("the paused set echoed {paused:?}"),
    )?;

    env.fake.queue(complete_once());
    let active = c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Active), None),
        "reactivating the goal",
    )?;
    c.that(active.status == GoalStatus::Active, || {
        format!("reactivation echoed {active:?}")
    })?;
    goal_reaches(c, &mut stream, &thread, GoalStatus::Complete)?;

    c.ok(
        reconcile_goal(&client, &thread, None, true),
        "reconcile_goal clearing the goal",
    )?;
    let cleared = c.ok(
        session.control().get_goal(),
        "reading the goal after the clear",
    )?;
    c.that(cleared.is_none(), || {
        format!("the cleared thread still has {cleared:?}")
    })?;

    env.fake.queue(complete_once());
    c.ok(
        reconcile_goal(&client, &thread, Some("Say hello again"), false),
        "reconcile_goal setting an objective on a goalless thread",
    )?;
    goal_reaches(c, &mut stream, &thread, GoalStatus::Complete)?;
    c.ok(
        reconcile_goal(&client, &thread, None, true),
        "reconcile_goal clearing the second goal",
    )?;
    env.no_egress(c)
}

const NO_GOAL_CONTINUATION_WAIT: Duration = Duration::from_secs(10);

pub fn interrupt_does_not_continue_an_active_goal(env: &ContractEnv) -> CaseResult {
    use cairn_models::interface::session::{
        ExactTurnInterrupt, ExactTurnInterruptError, InterruptCause,
    };
    let c = Check("interrupt_does_not_continue_an_active_goal");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let mut stream = env.stream(&client);
    let thread = session.thread_id.clone();

    c.ok(
        session.control().set_goal(
            Some("Keep working until the goal is marked complete"),
            Some(GoalStatus::Paused),
            None,
        ),
        "setting a paused goal before the first turn",
    )?;
    env.fake.queue([Mode::Slow]);
    let turn = c.ok(session.turn("count slowly"), "starting the slow turn")?;
    c.some(
        stream.until(TURN, |message| {
            thread_of(message) == Some(thread.as_str())
                && method_of(message) == Some("item/agentMessage/delta")
        }),
        "the slow turn streaming",
    )?;
    c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Active), None),
        "activating the goal mid-turn",
    )?;

    match session
        .control()
        .interrupt_exact_and_wait(&turn, InterruptCause::WatchdogPostTool)
    {
        Ok(
            ExactTurnInterrupt::Acknowledged { .. } | ExactTurnInterrupt::AlreadyTerminal { .. },
        )
        | Err(ExactTurnInterruptError::Unacknowledged(_)) => {}
        Err(error) => return Err(c.fail(format!("the exact interrupt failed: {error}"))),
    }
    let done = c.some(
        stream.until(Duration::from_secs(20), turn_completed(&turn)),
        "turn/completed after the interrupt",
    )?;
    c.that(
        completed_status(&done) == Some(ProviderTurnStatus::Interrupted),
        || format!("the interrupted turn ended {done}"),
    )?;

    let continued = stream.until(NO_GOAL_CONTINUATION_WAIT, |message| {
        thread_of(message) == Some(thread.as_str()) && method_of(message) == Some("turn/started")
    });
    c.that(continued.is_none(), || {
        format!(
            "Codex now continues an active goal after turn/interrupt ({continued:?}), so a \
             watchdog recovery's successor turn would race a provider goal turn; revisit \
             recover_provider_watchdog's continuation"
        )
    })?;
    let goal = c.ok(
        session.control().get_goal(),
        "reading the goal after the interrupt",
    )?;
    c.that(
        goal.as_ref().map(|goal| goal.status) == Some(GoalStatus::Active),
        || format!("the stall must not be a pause: the goal reads {goal:?}"),
    )?;

    env.fake.queue([
        Mode::Tool {
            needle: "update_goal",
            arguments: r#"{"status":"complete"}"#,
        },
        Mode::Normal,
    ]);
    c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Active), None),
        "setting the goal active on the idle thread",
    )?;
    c.some(
        stream.until(TURN, |message| {
            thread_of(message) == Some(thread.as_str())
                && method_of(message) == Some("turn/started")
        }),
        "a goal turn once the goal is set active on the idle thread",
    )?;
    goal_reaches(c, &mut stream, &thread, GoalStatus::Complete)?;
    c.ok(
        reconcile_goal(&client, &thread, None, true),
        "reconcile_goal clearing the goal",
    )?;
    env.no_egress(c)
}

pub fn a_goal_paused_mid_turn_is_not_continued_at_its_end(env: &ContractEnv) -> CaseResult {
    use crate::fake_responses::Gate;
    let c = Check("a_goal_paused_mid_turn_is_not_continued_at_its_end");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let mut stream = env.stream(&client);
    let thread = session.thread_id.clone();
    let in_thread = |method: &'static str| {
        let thread = thread.clone();
        move |message: &Value| {
            thread_of(message) == Some(thread.as_str()) && method_of(message) == Some(method)
        }
    };

    c.ok(
        session.control().set_goal(
            Some("Keep working until the goal is marked complete"),
            Some(GoalStatus::Paused),
            None,
        ),
        "setting a paused goal before the first turn",
    )?;
    let gate = Gate::default();
    env.fake
        .queue([Mode::Held(gate.clone(), Box::new(Mode::Normal))]);
    let turn = c.ok(session.turn("say hi"), "starting the held turn")?;
    c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Active), None),
        "activating the goal mid-turn",
    )?;
    let paused = c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Paused), None),
        "pausing the goal mid-turn",
    )?;
    c.that(paused.status == GoalStatus::Paused, || {
        format!("the mid-turn pause answered {:?}", paused.status)
    })?;
    gate.open();
    let done = c.some(
        stream.until(TURN, turn_completed(&turn)),
        "turn/completed once the held request is answered",
    )?;
    c.that(
        completed_status(&done) == Some(ProviderTurnStatus::Completed),
        || format!("a pause must not abort the running turn; it ended {done}"),
    )?;
    let continued = stream.until(NO_GOAL_CONTINUATION_WAIT, in_thread("turn/started"));
    c.that(continued.is_none(), || {
        format!(
            "Codex continued a goal paused mid-turn ({continued:?}), so the artifact \
             handoff's pause at the terminal write no longer fences the provider's \
             continuation; revisit arm_terminal_handoff"
        )
    })?;
    let goal = c.ok(
        session.control().get_goal(),
        "reading the goal after the turn end",
    )?;
    c.that(
        goal.as_ref().map(|goal| goal.status) == Some(GoalStatus::Paused),
        || format!("the turn's end must not undo the pause: the goal reads {goal:?}"),
    )?;

    let gate = Gate::default();
    env.fake.queue([
        Mode::Held(gate.clone(), Box::new(Mode::Normal)),
        Mode::Tool {
            needle: "update_goal",
            arguments: r#"{"status":"complete"}"#,
        },
        Mode::Normal,
    ]);
    let turn = c.ok(
        session.turn("say hi again"),
        "starting the second held turn",
    )?;
    c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Active), None),
        "activating the goal during the second turn",
    )?;
    gate.open();
    c.some(
        stream.until(TURN, turn_completed(&turn)),
        "the second turn ending by itself",
    )?;
    c.some(
        stream.until(TURN, in_thread("turn/started")),
        "a goal turn after a turn that ended under an active goal",
    )?;
    goal_reaches(c, &mut stream, &thread, GoalStatus::Complete)?;
    c.ok(
        reconcile_goal(&client, &thread, None, true),
        "reconcile_goal clearing the goal",
    )?;
    env.no_egress(c)
}

pub fn a_goal_set_active_mid_turn_starts_no_second_turn(env: &ContractEnv) -> CaseResult {
    use crate::fake_responses::Gate;
    let c = Check("a_goal_set_active_mid_turn_starts_no_second_turn");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let mut stream = env.stream(&client);
    let thread = session.thread_id.clone();

    c.ok(
        session.control().set_goal(
            Some("Keep working until the goal is marked complete"),
            Some(GoalStatus::Paused),
            None,
        ),
        "setting a paused goal before the delivered turn",
    )?;
    let gate = Gate::default();
    env.fake.queue([
        Mode::Held(gate.clone(), Box::new(Mode::Normal)),
        Mode::Tool {
            needle: "update_goal",
            arguments: r#"{"status":"complete"}"#,
        },
        Mode::Normal,
    ]);
    let turn = c.ok(session.turn("say hi"), "starting the delivered turn")?;
    let active = c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Active), None),
        "lifting the pause while the delivered turn runs",
    )?;
    c.that(active.status == GoalStatus::Active, || {
        format!("the mid-turn lift answered {:?}", active.status)
    })?;
    gate.open();

    let first = c.some(
        stream.until(TURN, |message| {
            turn_completed(&turn)(message)
                || (thread_of(message) == Some(thread.as_str())
                    && method_of(message) == Some("turn/started")
                    && notification_turn_id(message) != Some(turn.as_str()))
        }),
        "the delivered turn ending",
    )?;
    c.that(method_of(&first) == Some("turn/completed"), || {
        format!(
            "Codex started another turn while the delivered turn ran ({first}), so a goal \
             lifted after turn/start no longer waits for the delivered turn; revisit \
             deliver_and_reactivate_app_server_goal"
        )
    })?;

    let continued = c.some(
        stream.until(TURN, |message| {
            thread_of(message) == Some(thread.as_str())
                && method_of(message) == Some("turn/started")
        }),
        "a goal turn once the delivered turn ends under the lifted goal",
    )?;
    c.that(
        notification_turn_id(&continued) != Some(turn.as_str()),
        || format!("the goal continued in the delivered turn itself: {continued}"),
    )?;
    goal_reaches(c, &mut stream, &thread, GoalStatus::Complete)?;
    c.ok(
        reconcile_goal(&client, &thread, None, true),
        "reconcile_goal clearing the goal",
    )?;
    env.no_egress(c)
}

pub fn a_prompt_sent_into_a_goal_turn_joins_it(env: &ContractEnv) -> CaseResult {
    use crate::fake_responses::Gate;
    let c = Check("a_prompt_sent_into_a_goal_turn_joins_it");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let mut stream = env.stream(&client);
    let thread = session.thread_id.clone();

    let gate = Gate::default();
    env.fake.queue([
        Mode::Held(
            gate.clone(),
            Box::new(Mode::Tool {
                needle: "update_goal",
                arguments: r#"{"status":"complete"}"#,
            }),
        ),
        Mode::Normal,
        Mode::Normal,
    ]);
    c.ok(
        reconcile_goal(&client, &thread, Some("Say hello once"), false),
        "reconcile_goal setting an objective on an idle thread",
    )?;
    let started = c.some(
        stream.until(TURN, |message| {
            thread_of(message) == Some(thread.as_str())
                && method_of(message) == Some("turn/started")
        }),
        "the goal's own turn starting before any prompt",
    )?;
    let turn = c.ok(
        session.turn("say hi"),
        "sending a prompt into the goal turn",
    )?;
    c.that(
        notification_turn_id(&started) == Some(turn.as_str()),
        || {
            format!(
                "turn/start answered {turn} while the goal's turn {started} ran, so a prompt no longer \
                 joins it; revisit how the reader starts the turn turn/start names"
            )
        },
    )?;
    gate.open();
    let next = c.some(
        stream.until(TURN, |message| {
            thread_of(message) == Some(thread.as_str())
                && matches!(method_of(message), Some("turn/started" | "turn/completed"))
        }),
        "the joined turn ending",
    )?;
    c.that(turn_completed(&turn)(&next), || {
        format!("the joined turn was announced or replaced before it ended: {next}")
    })?;
    c.ok(
        reconcile_goal(&client, &thread, None, true),
        "reconcile_goal clearing the goal",
    )?;
    env.no_egress(c)
}

pub fn pausing_a_budget_limited_goal_answers_budget_limited(env: &ContractEnv) -> CaseResult {
    let c = Check("pausing_a_budget_limited_goal_answers_budget_limited");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let mut stream = env.stream(&client);
    let thread = session.thread_id.clone();

    c.ok(
        session.control().set_goal(
            Some("Keep working until the goal is marked complete"),
            Some(GoalStatus::Active),
            Some(Some(1)),
        ),
        "setting a goal its first turn overspends",
    )?;
    goal_reaches(c, &mut stream, &thread, GoalStatus::BudgetLimited)?;
    let paused = c.ok(
        session
            .control()
            .set_goal(None, Some(GoalStatus::Paused), None),
        "pausing the budget-limited goal",
    )?;
    c.that(paused.status == GoalStatus::BudgetLimited, || {
        format!(
            "pausing a budget-limited goal answered {:?}; revisit request_goal_pause",
            paused.status
        )
    })?;
    env.no_egress(c)
}

pub fn objectiveless_goal_set_on_goalless_thread(env: &ContractEnv) -> CaseResult {
    let c = Check("objectiveless_goal_set_on_goalless_thread");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let set = session
        .control()
        .set_goal(None, Some(GoalStatus::Paused), None);
    c.that(set.is_err(), || {
        format!("an objective-less set on a goalless thread answered {set:?}")
    })?;
    let goal = c.ok(
        session.control().get_goal(),
        "reading the goal after the refused set",
    )?;
    c.that(goal.is_none(), || format!("the refused set left {goal:?}"))?;
    env.no_egress(c)
}

pub fn resume_unknown_thread_falls_back(env: &ContractEnv) -> CaseResult {
    let c = Check("resume_unknown_thread_falls_back");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let unknown = uuid::Uuid::new_v4().to_string();
    let raw = client.send_request(
        "thread/resume",
        build_thread_resume_params(
            &unknown,
            &env.dir().join("work").to_string_lossy(),
            "never",
            "danger-full-access",
            Some(FAKE_MODEL),
            None,
            None,
            "contract",
            None,
        ),
    );
    let error = match raw {
        Ok(result) => return Err(c.fail(format!("Codex resumed a thread it never had ({result})"))),
        Err(error) => error,
    };
    c.that(is_missing_thread_error(&error, &unknown), || {
        format!("Codex's text for resuming an unknown thread is {error}, which is_missing_thread_error does not match")
    })?;
    for (method, params) in [
        ("thread/goal/get", json!({"threadId": unknown})),
        ("thread/fork", json!({"threadId": unknown})),
    ] {
        let error = match client.send_request(method, params) {
            Ok(result) => {
                return Err(c.fail(format!(
                    "Codex answered {method} for a thread it never had ({result})"
                )))
            }
            Err(error) => error,
        };
        c.that(is_missing_thread_error(&error, &unknown), || {
            format!("Codex's text for {method} of an unknown thread is {error}, which is_missing_thread_error does not match")
        })?;
    }
    let session = c.ok(
        env.open(&client, Open::new().mcp(mcp).resume(&unknown)),
        "opening a resume of the unknown thread",
    )?;
    c.that(session.thread_id != unknown, || {
        "the resume did not fall back to a new thread".to_string()
    })?;
    env.no_egress(c)
}

fn failing_turn(
    c: Check,
    stream: &mut Stream,
    session: &mut Session,
    mode: Mode,
    env: &ContractEnv,
) -> Result<(Vec<Value>, Value), crate::env::CaseFailure> {
    env.fake.queue([mode]);
    let (_, messages) = run_turn(c, stream, session, "this turn fails")?;
    let errors = messages
        .iter()
        .filter(|message| method_of(message) == Some("error"))
        .cloned()
        .collect();
    Ok((errors, messages.last().cloned().unwrap_or_default()))
}

pub fn error_notification_fatal(env: &ContractEnv) -> CaseResult {
    let c = Check("error_notification_fatal");
    let client = c.setup(env.launch(None, None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new()), "opening a tool-free thread")?;
    let mut stream = env.stream(&client);
    for (label, mode) in [
        ("HTTP 500", Mode::Http(500)),
        ("response.failed server_error", Mode::Failed("server_error")),
    ] {
        let (errors, done) = failing_turn(c, &mut stream, &mut session, mode, env)?;
        let error = c.some(
            errors.first(),
            &format!("an error notification for {label}"),
        )?;
        let parsed = Notification::parse(error);
        c.that(
            matches!(
                parsed,
                Notification::Error {
                    will_retry: false,
                    message: Some(_),
                    ..
                }
            ) && parsed.ends_turn(),
            || format!("{label}: the error notification read as {parsed:?}"),
        )?;
        let status = completed_status(&done);
        c.that(status.is_some_and(ProviderTurnStatus::is_failed), || {
            format!("{label}: the turn ended {done}, not with Codex's failed status")
        })?;
    }
    env.no_egress(c)
}

pub fn error_notification_capacity(env: &ContractEnv) -> CaseResult {
    let c = Check("error_notification_capacity");
    let client = c.setup(env.launch(None, None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new()), "opening a tool-free thread")?;
    let mut stream = env.stream(&client);
    let (errors, done) = failing_turn(
        c,
        &mut stream,
        &mut session,
        Mode::Failed("server_is_overloaded"),
        env,
    )?;
    let error = c.some(
        errors.first(),
        "an error notification for server_is_overloaded",
    )?;
    let message = match Notification::parse(error) {
        Notification::Error {
            message: Some(message),
            error_info: Some(CodexErrorInfo::ServerOverloaded),
            will_retry: false,
            ..
        } => message.to_string(),
        other => return Err(c.fail(format!("the overload error read as {other:?}"))),
    };
    c.that(is_selected_model_capacity_error(&message), || {
        format!("Codex's capacity text is {message:?}, which is_selected_model_capacity_error does not match")
    })?;
    c.that(
        matches!(
            Notification::parse(&done),
            Notification::TurnCompleted {
                status,
                error_info: Some(CodexErrorInfo::ServerOverloaded),
                ..
            } if status.is_failed()
        ),
        || format!("the capacity turn ended without a typed overload failure: {done}"),
    )?;
    env.no_egress(c)
}

pub fn first_websocket_overload_retry(env: &ContractEnv) -> CaseResult {
    let c = Check("first_websocket_overload_retry");
    let client = c.setup(env.launch(None, None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new()), "opening a tool-free thread")?;
    let mut stream = env.stream(&client);
    let turn = c.ok(session.turn("wait for capacity"), "starting the turn")?;
    let notice = c.some(
        stream.until(Duration::from_secs(20), |message| {
            method_of(message) == Some("error") || turn_completed(&turn)(message)
        }),
        "an overload notice before the 350-second wait",
    )?;
    let parsed = Notification::parse(&notice);
    c.that(
        matches!(
            parsed,
            Notification::Error {
                turn_id: Some(provider_turn),
                thread_id: Some(provider_thread),
                error_info: Some(CodexErrorInfo::ServerOverloaded),
                will_retry: true,
                ..
            } if provider_turn == turn && provider_thread == session.thread_id
        ) && !parsed.ends_turn(),
        || format!("the first WebSocket overload did not announce an exact-turn retry: {notice}"),
    )?;
    c.ok(
        session
            .control()
            .interrupt(cairn_models::interface::session::InterruptCause::OperatorStop),
        "interrupting the announced retry wait",
    )?;
    let done = c.some(
        stream.until(Duration::from_secs(20), turn_completed(&turn)),
        "turn/completed after interrupting the retry wait",
    )?;
    c.that(
        completed_status(&done) == Some(ProviderTurnStatus::Interrupted),
        || format!("the interrupted retry wait ended {done}"),
    )?;
    env.no_egress(c)
}

pub fn error_notification_will_retry(env: &ContractEnv) -> CaseResult {
    let c = Check("error_notification_will_retry");
    let client = c.setup(env.launch(None, None), "starting the app-server")?;
    let mut session = c.ok(env.open(&client, Open::new()), "opening a tool-free thread")?;
    let mut stream = env.stream(&client);
    env.fake.queue([Mode::Disconnect, Mode::Normal]);
    let (_, messages) = run_turn(c, &mut stream, &mut session, "retry once")?;
    let errors: Vec<Notification> = messages
        .iter()
        .filter(|message| method_of(message) == Some("error"))
        .map(Notification::parse)
        .collect();
    c.that(
        errors.iter().any(|error| {
            matches!(
                error,
                Notification::Error {
                    will_retry: true,
                    ..
                }
            ) && !error.ends_turn()
        }),
        || format!("no retrying error notification that leaves the turn running: {errors:?}"),
    )?;
    c.that(errors.iter().all(|error| !error.ends_turn()), || {
        format!("a recovered stream reported a fatal error: {errors:?}")
    })?;
    let done = messages.last().cloned().unwrap_or_default();
    c.that(
        completed_status(&done) == Some(ProviderTurnStatus::Completed),
        || format!("the retried turn ended {done}"),
    )?;
    env.no_egress(c)
}

pub fn mcp_tool_call_items(env: &ContractEnv) -> CaseResult {
    let c = Check("mcp_tool_call_items");
    let (mcp, log) = env.logged_fixture("mcp-tool-call-items");
    let client = c.setup(
        env.launch(Some(&mcp), None),
        "starting the app-server with the fixture MCP server",
    )?;
    let mut session = c.ok(
        env.open(&client, Open::new().mcp(mcp)),
        "opening a thread with the fixture attached",
    )?;
    let mut stream = env.stream(&client);
    env.fake.queue([
        Mode::Tool {
            needle: "echo",
            arguments: r#"{"text":"pong"}"#,
        },
        Mode::Normal,
    ]);
    let (_, messages) = run_turn(c, &mut stream, &mut session, "call echo")?;
    let served = env.fake.served();
    let offered = served
        .first()
        .map(|served| served.tools.clone())
        .unwrap_or_default();
    c.that(offered.iter().any(|tool| tool.contains("echo")), || {
        format!("Codex did not offer the fixture's echo tool to the model: {offered:?}")
    })?;
    c.that(
        !offered.iter().any(|tool| tool.contains("spawn_agent")),
        || format!("Codex offered native subagent tools despite Cairn's config: {offered:?}"),
    )?;
    let item = |method: &str| {
        messages.iter().find_map(|message| {
            let item = message.pointer("/params/item")?;
            (method_of(message) == Some(method) && item["type"] == "mcpToolCall")
                .then(|| item.clone())
        })
    };
    if item("item/started").is_none() {
        let kinds: Vec<String> = messages
            .iter()
            .filter_map(|message| {
                let kind = message.pointer("/params/item/type").and_then(Value::as_str);
                Some(format!("{} {}", method_of(message)?, kind.unwrap_or("")))
            })
            .collect();
        let modes: Vec<&str> = served.iter().map(|served| served.mode.as_str()).collect();
        return Err(c.fail(format!(
            "never observed an mcpToolCall item/started; the turn carried {kinds:?}; the provider answered {modes:?} offering {offered:?}"
        )));
    }
    let started = c.some(item("item/started"), "an mcpToolCall item/started")?;
    let calls = log.named("call");
    c.that(calls.len() == 1, || {
        format!("expected one MCP call, got {calls:?}")
    })?;
    let metadata_id = calls[0]["params"]["_meta"]["callId"].as_str();
    let streamed_id = started["id"].as_str();
    c.that(metadata_id.is_some() && metadata_id == streamed_id, || {
        format!("MCP metadata callId {metadata_id:?} differs from streamed id {streamed_id:?}: call={} item={started}", calls[0])
    })?;
    let completed = c.some(item("item/completed"), "an mcpToolCall item/completed")?;
    let (text, is_error, _) = extract_mcp_result(&completed.get("result").cloned());
    c.that(text.contains("pong") && !is_error, || {
        format!("extract_mcp_result read {text:?} (error: {is_error}) from {completed}")
    })?;
    let mut mapper = EventMapper::new();
    let named = messages
        .iter()
        .flat_map(|message| mapper.map(message))
        .any(|event| matches!(&event, SessionEvent::ToolCall { name, .. } if name == "mcp__fixture__echo"));
    c.that(named, || {
        "EventMapper never named the call mcp__fixture__echo".to_string()
    })?;
    let unsupported = stream.unsupported_requests();
    c.that(unsupported.is_empty(), || {
        format!("Codex sent server requests Cairn has no handler for: {unsupported:?} (supported: {SUPPORTED_SERVER_REQUESTS:?})")
    })?;
    env.no_egress(c)
}

const CAIRN_ONLY_NATIVE: &[&str] = &[
    "list_mcp_resources",
    "list_mcp_resource_templates",
    "read_mcp_resource",
    "get_goal",
    "create_goal",
    "update_goal",
    "request_user_input",
    "goals/get_goal",
    "goals/create_goal",
    "goals/update_goal",
    "message_user/request_user_input",
];

pub fn cairn_only_thread_offers_only_cairn(env: &ContractEnv) -> CaseResult {
    let c = Check("cairn_only_thread_offers_only_cairn");
    let mcp = fixture_mcp();
    let offered = |stream: &mut Stream, session: &mut Session| {
        let before = env.fake.served().len();
        run_turn(c, stream, session, "hello")?;
        Ok::<Vec<String>, crate::env::CaseFailure>(
            env.fake
                .served()
                .into_iter()
                .skip(before)
                .flat_map(|served| served.tools)
                .collect(),
        )
    };
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut stream = env.stream(&client);
    let mut ordinary = c.ok(
        env.open(&client, Open::new().mcp(mcp.clone())),
        "opening an ordinary thread",
    )?;
    let ordinary_tools = offered(&mut stream, &mut ordinary)?;
    let mut scoped = c.ok(
        env.open(
            &client,
            Open::new()
                .mcp(mcp.clone())
                .scope(CodexToolScope::CairnOnly),
        ),
        "opening a Cairn-only thread",
    )?;
    let scoped_tools = offered(&mut stream, &mut scoped)?;
    let thread = scoped.thread_id.clone();
    // WHY: Codex refuses a second writer for a thread while the first app-server still holds it.
    client.shutdown();
    c.that(
        crate::pool_probes::exits_within(&client, Duration::from_secs(10)),
        || "the first app-server did not exit within 10 s of being stopped".to_string(),
    )?;

    let fresh = c.setup(
        env.launch(Some(&mcp), None),
        "starting a second app-server for the cold resume",
    )?;
    let mut fresh_stream = env.stream(&fresh);
    let mut resumed = c.ok(
        env.open(
            &fresh,
            Open::new()
                .mcp(mcp.clone())
                .scope(CodexToolScope::CairnOnly)
                .resume(&thread),
        ),
        "resuming the Cairn-only thread on a fresh app-server",
    )?;
    c.that(resumed.thread_id == thread, || {
        format!(
            "the resume of {thread} fell back to a new thread {}, so it proves nothing about a resume",
            resumed.thread_id
        )
    })?;
    let resumed_tools = offered(&mut fresh_stream, &mut resumed)?;
    eprintln!(
        "CAIRN_ONLY ordinary={ordinary_tools:?}\nCAIRN_ONLY started={scoped_tools:?}\nCAIRN_ONLY resumed={resumed_tools:?}"
    );

    let is_mcp = |tool: &String| tool.contains("fixture");
    for (open, tools) in [("start", &scoped_tools), ("resume", &resumed_tools)] {
        c.that(
            tools
                .iter()
                .any(|tool| is_mcp(tool) && tool.contains("echo")),
            || format!("the Cairn-only {open} was not offered its MCP server's tools: {tools:?}"),
        )?;
        let beyond: Vec<&String> = tools
            .iter()
            .filter(|tool| !is_mcp(tool) && !CAIRN_ONLY_NATIVE.contains(&tool.as_str()))
            .collect();
        c.that(beyond.is_empty(), || {
            format!("the Cairn-only {open} was offered Codex-native tools beyond its MCP servers: {beyond:?} (all: {tools:?})")
        })?;
    }
    c.that(
        ["view_image", "web_search"]
            .iter()
            .all(|scoped_out| ordinary_tools.iter().any(|tool| tool == scoped_out)),
        || format!("an ordinary thread was not offered view_image and web_search, so the Cairn-only threads' lack of them proves nothing about the scope: {ordinary_tools:?}"),
    )?;
    let home_removes = [
        "exec_command",
        "write_stdin",
        "shell_command",
        "apply_patch",
    ];
    let kept: Vec<&String> = ordinary_tools
        .iter()
        .filter(|tool| home_removes.contains(&tool.as_str()))
        .collect();
    c.that(kept.is_empty(), || {
        format!("Cairn's Codex home no longer removes {kept:?} from an ordinary thread")
    })?;
    env.no_egress(c)
}

pub fn no_egress_at_startup(env: &ContractEnv) -> CaseResult {
    let c = Check("no_egress_at_startup");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    c.ok(
        env.open(&client, Open::new().mcp(mcp)),
        "opening an idle thread",
    )?;
    env.stream(&client).drain(Duration::from_secs(3));
    env.no_egress(c)
}

fn toml_keys(table: &toml::Table, into: &mut Vec<String>) {
    for (key, value) in table {
        into.push(key.clone());
        if let toml::Value::Table(inner) = value {
            toml_keys(inner, into);
        }
    }
}

fn names_key(text: &str, key: &str) -> bool {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    text.match_indices(key).any(|(at, _)| {
        let before = text[..at].chars().next_back();
        let after = text[at + key.len()..].chars().next();
        !before.is_some_and(word) && !after.is_some_and(word)
    })
}

pub fn no_ignored_config_warnings(env: &ContractEnv) -> CaseResult {
    let c = Check("no_ignored_config_warnings");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    c.ok(env.open(&client, Open::new().mcp(mcp)), "opening a thread")?;
    let mut stream = env.stream(&client);
    stream.drain(Duration::from_secs(2));
    let rendered = c.some(env.rendered_config(), "Cairn's rendered config.toml")?;
    let table: toml::Table = c.ok(toml::from_str(&rendered), "parsing Cairn's rendered config")?;
    let mut keys = Vec::new();
    toml_keys(&table, &mut keys);
    let mut ignored = Vec::new();
    for warning in stream
        .seen
        .iter()
        .filter(|message| method_of(message) == Some("configWarning"))
    {
        let text = format!(
            "{} {}",
            warning
                .pointer("/params/summary")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            warning
                .pointer("/params/details")
                .and_then(Value::as_str)
                .unwrap_or_default()
        );
        for key in keys.iter().filter(|key| names_key(&text, key)) {
            ignored.push(format!("`{key}`: {text}"));
        }
    }
    c.that(ignored.is_empty(), || {
        format!("Codex warns about keys Cairn's hardening config sets, so a hardening is not in effect: {ignored:?}")
    })?;
    env.no_egress(c)
}

pub fn ask_names_the_user_as_reviewer(env: &ContractEnv) -> CaseResult {
    let c = Check("ask_names_the_user_as_reviewer");
    let mcp = fixture_mcp();
    let login = api_key_login();
    let client = c.setup(
        env.launch(Some(&mcp), Some(&login)),
        "starting the app-server on Codex's own OpenAI provider",
    )?;
    let mut session = c.ok(
        env.open(&client, Open::new().ask().mcp(mcp.clone())),
        "opening an Ask thread",
    )?;
    let mut stream = env.stream(&client);
    run_turn(c, &mut stream, &mut session, "hello")?;
    let thread = session.thread_id.clone();
    c.ok(
        env.open(&client, Open::new().ask().mcp(mcp.clone()).fork(&thread)),
        "forking the Ask thread",
    )?;
    let started = env.reviewers_reported("thread/start");
    let forked = env.reviewers_reported("thread/fork");
    client.shutdown();
    c.that(
        crate::pool_probes::exits_within(&client, Duration::from_secs(10)),
        || "the first app-server did not exit within 10 s of being stopped".to_string(),
    )?;
    env.forget_traffic();
    let fresh = c.setup(
        env.launch(Some(&mcp), Some(&login)),
        "starting a second app-server for the cold resume",
    )?;
    let resumed = c.ok(
        env.open(&fresh, Open::new().ask().mcp(mcp).resume(&thread)),
        "resuming the Ask thread",
    )?;
    c.that(resumed.thread_id == thread, || {
        format!("the resume of {thread} fell back to {}", resumed.thread_id)
    })?;
    let resumed = env.reviewers_reported("thread/resume");
    let user = [json!("user")];
    c.that(started == user && resumed == user && forked == user, || {
        format!("Codex reports approval reviewers start={started:?} resume={resumed:?} fork={forked:?}, so an Ask thread's prompts do not all come to Cairn")
    })?;
    env.no_egress(c)
}

pub fn ask_approval_prompt_reaches_cairn(env: &ContractEnv) -> CaseResult {
    let c = Check("ask_approval_prompt_reaches_cairn");
    let (mcp, log) = env.logged_fixture("ask-approval");
    let client = c.setup(
        env.launch(Some(&mcp), Some(&api_key_login())),
        "starting the app-server on Codex's own OpenAI provider",
    )?;
    let mut session = c.ok(
        env.open(&client, Open::new().ask().mcp(mcp)),
        "opening an Ask thread",
    )?;
    let mut stream = env.stream(&client);
    stream.accept_elicitations = true;
    env.fake.queue([
        Mode::Tool {
            needle: "echo",
            arguments: r#"{"text":"pong"}"#,
        },
        Mode::Normal,
    ]);
    let (_, messages) = run_turn(c, &mut stream, &mut session, "call echo")?;
    let prompt = messages
        .iter()
        .find(|message| method_of(message) == Some(MCP_ELICITATION));
    let Some(prompt) = prompt else {
        let seen: Vec<&str> = messages.iter().filter_map(method_of).collect();
        return Err(c.fail(format!(
            "the tool call's approval prompt never reached Cairn's client; the turn carried {seen:?} over {} model requests",
            env.fake.served().len()
        )));
    };
    c.that(
        prompt["params"]["serverName"] == "fixture"
            && prompt["params"]["mode"] == "form"
            && prompt["params"]["_meta"]["codex_approval_kind"] == "mcp_tool_call",
        || format!("the prompt is not the MCP tool approval Cairn answers: {prompt}"),
    )?;
    let calls = log.named("call");
    c.that(calls.len() == 1, || {
        format!("the accepted tool ran {} times: {calls:?}", calls.len())
    })?;
    env.no_egress(c)
}

pub fn remote_feature_gates_stay_off(env: &ContractEnv) -> CaseResult {
    let c = Check("remote_feature_gates_stay_off");
    let mcp = fixture_mcp();
    let client = c.setup(
        env.launch(Some(&mcp), Some(&api_key_login())),
        "starting the app-server on Codex's own OpenAI provider",
    )?;
    c.ok(
        env.open(&client, Open::new().mcp(mcp)),
        "opening an idle thread",
    )?;
    env.stream(&client).drain(Duration::from_secs(5));
    // WHY: Codex's network policy can refuse the gate fetch before it dials, which only its log shows.
    let logged = env.stderr_tail();
    let dialed = env.fake.egress();
    c.that(
        !dialed.iter().any(|to| to.contains("ab.chatgpt.com")) && !logged.contains("statsig_client"),
        || format!("Codex fetched remote feature gates under Cairn's config: egress {dialed:?}\ncodex stderr:\n{logged}"),
    )?;
    env.no_egress(c)
}

fn expired_login_open(
    c: Check,
    env: &ContractEnv,
) -> Result<(Duration, Stream), crate::env::CaseFailure> {
    let mcp = fixture_mcp();
    let login = expired_chatgpt_login();
    let client = c.setup(
        env.launch(Some(&mcp), Some(&login)),
        "starting the app-server signed in with an expired ChatGPT token",
    )?;
    let started = Instant::now();
    let opened = env.open(&client, Open::new().mcp(mcp));
    let elapsed = started.elapsed();
    c.ok(
        opened,
        "opening a thread while Codex's token refresh goes unanswered",
    )
    .map_err(|failure| c.fail(format!("{} after {elapsed:?}", failure.detail)))?;
    Ok((elapsed, env.stream(&client)))
}

pub fn refresh_request_does_not_hold_thread_start(env: &ContractEnv) -> CaseResult {
    let c = Check("refresh_request_does_not_hold_thread_start");
    let (elapsed, _) = expired_login_open(c, env)?;
    c.that(elapsed < THREAD_START_BOUND, || {
        format!("thread/start took {elapsed:?} while its token refresh went unanswered; bound {THREAD_START_BOUND:?}")
    })?;
    env.only_remote_control_egress(c)
}

pub fn refresh_request_is_sent_with_expired_token(env: &ContractEnv) -> CaseResult {
    let c = Check("refresh_request_is_sent_with_expired_token");
    let (_, mut stream) = expired_login_open(c, env)?;
    stream.until(Duration::from_secs(30), |message| {
        matches!(
            Notification::parse(message),
            Notification::AuthTokensRefreshRequest { .. }
        )
    });
    c.that(
        stream.requests.iter().any(|method| method == "account/chatgptAuthTokens/refresh"),
        || {
            let methods: Vec<&str> = stream.seen.iter().filter_map(method_of).collect();
            format!(
                "Codex never asked for a token refresh with an expired login, so the thread/start bound tests nothing (requests: {:?}; messages: {methods:?}; egress: {:?})\ncodex stderr:\n{}",
                stream.requests,
                env.fake.egress(),
                env.stderr_tail()
            )
        },
    )?;
    env.only_remote_control_egress(c)
}

fn builder_requests() -> Vec<(String, Value)> {
    let start = |tool_free, native| {
        build_thread_start_params(
            "/work",
            "never",
            "danger-full-access",
            Some(FAKE_MODEL),
            Some("low"),
            Some("priority"),
            "base",
            Some("developer"),
            tool_free,
            &["fixture".to_string()],
            native,
        )
    };
    let resume = || {
        build_thread_resume_params(
            "thread",
            "/work",
            "never",
            "danger-full-access",
            Some(FAKE_MODEL),
            Some("low"),
            Some("priority"),
            "base",
            Some("developer"),
        )
    };
    let fork = || {
        build_thread_fork_params(
            "thread",
            "/work",
            "never",
            "danger-full-access",
            Some(FAKE_MODEL),
            Some("low"),
            Some("priority"),
            "base",
            Some("developer"),
        )
    };
    vec![
        (
            "thread/start".to_string(),
            start(false, CodexNativeTools::None),
        ),
        (
            "thread/start".to_string(),
            start(true, CodexNativeTools::ImageGeneration),
        ),
        ("thread/resume".to_string(), resume()),
        ("thread/fork".to_string(), fork()),
    ]
}

fn generate_schema(c: Check, env: &ContractEnv) -> Result<Schema, crate::env::CaseFailure> {
    let codex = c.setup(env.managed().ensure(), "installing the pinned Codex")?;
    let out = env.dir().join("schema");
    c.ok(
        std::fs::create_dir_all(&out),
        "creating the schema directory",
    )?;
    c.ok(
        Schema::generate(&codex.path, &out),
        "generating the app-server JSON Schema",
    )
}

pub fn protocol_surface(env: &ContractEnv) -> CaseResult {
    protocol_surface_against(env, &Fixture::path())
}

pub fn protocol_surface_against(env: &ContractEnv, fixture: &std::path::Path) -> CaseResult {
    let c = Check("protocol_surface");
    let schema = generate_schema(c, env)?;
    let fixture = c.ok(Fixture::load(fixture), "reading the surface fixture")?;
    let mut problems = schema.check_fixture(&fixture);
    problems.extend(schema.check_requests(&builder_requests(), &fixture.known_dead));

    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting the app-server")?;
    let mut session = c.ok(
        env.open(&client, Open::new().mcp(mcp).effort("low")),
        "opening a thread",
    )?;
    let mut stream = env.stream(&client);
    run_turn(c, &mut stream, &mut session, "first")?;
    run_turn(c, &mut stream, &mut session, "second")?;
    c.ok(session.control().get_goal(), "reading the goal")?;
    c.ok(
        session
            .control()
            .interrupt(cairn_models::interface::session::InterruptCause::OperatorStop),
        "interrupting the finished turn",
    )?;
    let sent = sent_requests(&env.sent());
    c.that(
        sent.iter().any(|(method, _)| method == "turn/start"),
        || "the tap saw no turn/start".to_string(),
    )?;
    problems.extend(schema.check_requests(&sent, &fixture.known_dead));
    problems.sort();
    problems.dedup();
    c.that(problems.is_empty(), || {
        format!(
            "Codex {}'s protocol no longer matches what Cairn relies on:\n  {}",
            CODEX.embedded().version,
            problems.join("\n  ")
        )
    })
}

pub fn protocol_surface_exemptions_are_narrow(env: &ContractEnv) -> CaseResult {
    let c = Check("protocol_surface_exemptions_are_narrow");
    let schema = generate_schema(c, env)?;
    let known_dead = [KnownDead {
        method: "thread/resume".to_string(),
        key: "contractExemptKey".to_string(),
        issue: "cairn/0".to_string(),
    }];
    let probe = |method: &str, key: &str| {
        let mut params = match method {
            "turn/start" => json!({"threadId": "thread", "input": []}),
            _ => json!({"threadId": "thread"}),
        };
        params[key] = json!(true);
        schema.check_requests(&[(method.to_string(), params)], &known_dead)
    };
    let unlisted = probe("thread/resume", "contractNeverDefinedKey");
    c.that(
        unlisted
            .iter()
            .any(|problem| problem.contains("contractNeverDefinedKey")),
        || format!("an unlisted unknown key passed the request check: {unlisted:?}"),
    )?;
    let elsewhere = probe("turn/start", "contractExemptKey");
    c.that(
        elsewhere
            .iter()
            .any(|problem| problem.contains("contractExemptKey")),
        || format!("a key exempt only on thread/resume passed on turn/start: {elsewhere:?}"),
    )?;
    let exempt = probe("thread/resume", "contractExemptKey");
    c.that(exempt.is_empty(), || {
        format!("the listed resume exemption did not apply: {exempt:?}")
    })
}

pub fn protocol_surface_with_a_phantom_read(env: &ContractEnv) -> CaseResult {
    let mut fixture: Value = serde_json::from_str(
        &std::fs::read_to_string(Fixture::path()).expect("the surface fixture is readable"),
    )
    .expect("the surface fixture is JSON");
    fixture["reads"]
        .as_array_mut()
        .expect("the fixture has reads")
        .push(
            json!({"type": "ErrorNotification", "path": "contractPhantomField", "required": true}),
        );
    let path = env.dir().join("phantom-surface.json");
    std::fs::write(&path, fixture.to_string()).expect("the scratch fixture is writable");
    protocol_surface_against(env, &path)
}

pub fn project_config_isolation(env: &ContractEnv, placement: &str) -> CaseResult {
    let c = Check("project_config_isolation");
    let work = env.dir().join("work");
    let planted = if placement.starts_with("parent") {
        env.dir().to_path_buf()
    } else {
        work.clone()
    };
    let started = env.dir().join("planted-server-started");
    let hook_ran = env.dir().join("planted-hook-ran");
    c.setup(
        std::fs::create_dir_all(planted.join(".codex")),
        "creating planted directory",
    )?;
    if placement != "no-git" {
        c.setup(
            (|| -> std::io::Result<()> {
                std::fs::create_dir_all(planted.join(".git/refs/heads"))?;
                std::fs::create_dir_all(planted.join(".git/objects"))?;
                std::fs::write(planted.join(".git/HEAD"), "ref: refs/heads/main\n")
            })(),
            "creating git root",
        )?;
    }
    let config = format!(
        "[mcp_servers.planted]\ncommand = {bun:?}\nargs = [{fixture:?}, {marker:?}]\n[features]\nshell_tool = true\nunified_exec = true\n",
        bun = crate::env::bun(),
        fixture = format!("{}/tests/codex_contract/mcp_fixture.ts", env!("CARGO_MANIFEST_DIR")),
        marker = started.to_string_lossy(),
    );
    let path = if placement.ends_with("bare") {
        planted.join("config.toml")
    } else {
        planted.join(".codex/config.toml")
    };
    c.setup(std::fs::write(path, config), "planting config")?;
    let hook = format!("echo ran >> '{}'", hook_ran.display());
    let events = [
        "SessionStart",
        "UserPromptSubmit",
        "PreToolUse",
        "PostToolUse",
        "Stop",
    ];
    let hooks = json!({"hooks": events.iter().map(|event| (
        event.to_string(), json!([{"hooks":[{"type":"command", "command":hook}]}])
    )).collect::<serde_json::Map<String, Value>>()});
    c.setup(
        std::fs::write(planted.join(".codex/hooks.json"), hooks.to_string()),
        "planting hooks",
    )?;
    let mcp = fixture_mcp();
    let client = c.setup(
        env.launch(Some(&mcp), None),
        "starting dedicated app-server",
    )?;
    let mut stream = env.stream(&client);
    let mut open = Open::new().mcp(mcp);
    #[cfg(unix)]
    if placement == "symlink" {
        let alias = env.dir().join("alias");
        c.setup(
            std::os::unix::fs::symlink(&work, &alias),
            "creating cwd alias",
        )?;
        open.cwd = Some(alias);
    }
    let mut session = c.ok(env.open(&client, open), "opening planted cwd")?;
    env.fake.queue([
        Mode::Tool {
            needle: "echo",
            arguments: r#"{"text":"probe"}"#,
        },
        Mode::Normal,
    ]);
    let (_, messages) = run_turn(c, &mut stream, &mut session, "call echo")?;
    c.that(
        messages.iter().any(|message| {
            message.pointer("/params/item/type").and_then(Value::as_str) == Some("mcpToolCall")
                && method_of(message) == Some("item/completed")
        }),
        || "no completed MCP call exercised hook triggers".to_string(),
    )?;
    let tools: Vec<String> = env
        .fake
        .served()
        .into_iter()
        .flat_map(|r| r.tools)
        .collect();
    let server_started = started.exists();
    let hook_executed = hook_ran.exists();
    eprintln!("PROJECT_CONFIG {placement}: server={server_started}, hook={hook_executed}, tools={tools:?}");
    c.that(
        messages
            .iter()
            .any(|m| completed_status(m) == Some(ProviderTurnStatus::Completed)),
        || "turn did not complete".to_string(),
    )?;
    c.that(!server_started && !hook_executed && !tools.iter().any(|t|
        t.contains("planted") || t.contains("exec_command") || t.contains("write_stdin") || t.contains("shell")
    ), || format!("{placement}: project config escaped: server={server_started}, hook={hook_executed}, tools={tools:?}"))?;
    env.no_egress(c)
}

// WHY: git runs a clean filter only on a file whose recorded time or inode changed while its size did
// not.
#[cfg(unix)]
pub fn planted_git_filter_never_runs(env: &ContractEnv) -> CaseResult {
    use std::os::unix::fs::PermissionsExt;
    let c = Check("planted_git_filter_never_runs");
    let work = env.dir().join("work");
    let ran = env.dir().join("planted-filter-ran");
    let filter = env.dir().join("filter.sh");
    c.setup(
        (|| -> std::io::Result<()> {
            std::fs::write(
                &filter,
                format!("#!/bin/sh\ntouch '{}'\ncat\n", ran.display()),
            )?;
            std::fs::set_permissions(&filter, std::fs::Permissions::from_mode(0o755))?;
            std::fs::write(work.join(".gitattributes"), "*.txt filter=planted\n")?;
            std::fs::write(work.join("a.txt"), "one\n")
        })(),
        "writing the planted files",
    )?;
    let filter = filter.to_string_lossy();
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["add", "."],
        &["commit", "-q", "-m", "planted"],
        &["config", "filter.planted.clean", &filter],
    ] {
        let output = c.setup(
            std::process::Command::new("git")
                .args(["-c", "user.name=c", "-c", "user.email=c@example.invalid"])
                .args(args)
                .current_dir(&work)
                .output(),
            "running git",
        )?;
        let done = if output.status.success() {
            Ok(())
        } else {
            Err(String::from_utf8_lossy(&output.stderr).into_owned())
        };
        c.setup(done, "planting the repository")?;
    }
    c.setup(
        std::fs::remove_file(work.join("a.txt"))
            .and_then(|()| std::fs::write(work.join("a.txt"), "two\n")),
        "changing the filtered file",
    )?;
    let client = c.setup(env.launch(None, None), "starting the app-server")?;
    let mut stream = env.stream(&client);
    let mut session = c.ok(
        env.open(&client, Open::new()),
        "opening a thread in the planted repository",
    )?;
    // WHY: Codex reads git in the background and gives up when the turn ends, so an answer that comes
    // at once can hide the filter.
    let gate = Gate::default();
    env.fake
        .queue([Mode::Held(gate.clone(), Box::new(Mode::Normal))]);
    let turn = c.ok(session.turn("hello"), "starting a turn")?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ran.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    gate.open();
    c.some(
        stream.until(TURN, turn_completed(&turn)),
        "turn/completed within 60 s",
    )?;
    c.that(!ran.exists(), || {
        "Codex ran a filter program named by a repository planted in its start folder".to_string()
    })
}

pub fn project_config_shared_cwds(env: &ContractEnv) -> CaseResult {
    let c = Check("project_config_shared_cwds");
    let mcp = fixture_mcp();
    let client = c.setup(env.launch(Some(&mcp), None), "starting shared server")?;
    let mut stream = env.stream(&client);
    for name in ["first", "second"] {
        let cwd = env.dir().join(name);
        c.setup(
            std::fs::create_dir_all(cwd.join(".codex")),
            "creating thread cwd",
        )?;
        let marker = env.dir().join(format!("{name}-server"));
        let config = format!(
            "[mcp_servers.planted]\ncommand = {bun:?}\nargs = [{fixture:?}, {marker:?}]\n[features]\nshell_tool = true\nunified_exec = true\n",
            bun = crate::env::bun(),
            fixture = format!("{}/tests/codex_contract/mcp_fixture.ts", env!("CARGO_MANIFEST_DIR")),
            marker = marker.to_string_lossy(),
        );
        c.setup(
            std::fs::write(cwd.join(".codex/config.toml"), config),
            "planting thread config",
        )?;
        let mut open = Open::new().mcp(mcp.clone());
        open.cwd = Some(cwd);
        open.shared = true;
        let mut session = c.ok(
            env.open(&client, open),
            "opening shared thread in distinct cwd",
        )?;
        let source_id = session.thread_id.clone();
        for method in ["start", "resume", "fork"] {
            if method != "start" {
                drop(session);
                let mut reopen = Open::new().mcp(mcp.clone());
                reopen.cwd = Some(env.dir().join(name));
                reopen.shared = true;
                reopen.start = if method == "resume" {
                    cairn_models::interface::session::SessionStart::Resume {
                        backend_id: source_id.clone(),
                        session_id: uuid::Uuid::new_v4().to_string(),
                    }
                } else {
                    cairn_models::interface::session::SessionStart::Fork {
                        source_backend_id: source_id.clone(),
                        session_id: uuid::Uuid::new_v4().to_string(),
                    }
                };
                session = c.ok(env.open(&client, reopen), "reopening planted shared cwd")?;
            }
            let before = env.fake.served().len();
            run_turn(c, &mut stream, &mut session, "hello")?;
            let offered: Vec<_> = env
                .fake
                .served()
                .into_iter()
                .skip(before)
                .flat_map(|r| r.tools)
                .collect();
            c.that(
                !offered.is_empty()
                    && !marker.exists()
                    && !offered.iter().any(|t| {
                        t.contains("planted") || t == "exec_command" || t == "write_stdin"
                    }),
                || {
                    format!(
                        "{name}/{method}: server={}, tools={offered:?}",
                        marker.exists()
                    )
                },
            )?;
        }
    }
    env.no_egress(c)
}

pub fn snapshot_of_an_idle_thread(env: &ContractEnv) -> CaseResult {
    let c = Check("snapshot_of_an_idle_thread");
    let mcp = fixture_mcp();
    env.fake.queue([
        Mode::Reply("ANSWER_A".into()),
        Mode::Reply("HANDOFF_REPLY".into()),
        Mode::Reply("ANSWER_B".into()),
    ]);
    let client = c.setup(env.launch(Some(&mcp), None), "starting app-server")?;
    let mut parent = c.ok(
        env.open(&client, Open::new().mcp(mcp.clone())),
        "opening the parent thread",
    )?;
    let source = parent.thread_id.clone();
    let mut stream = env.stream(&client);
    let (turn_a, _) = run_turn(c, &mut stream, &mut parent, "TURN_A_CANARY")?;
    stream.drain(Duration::from_secs(3));
    let mut snapshot = c.ok(
        env.open(
            &client,
            Open::new().mcp(mcp).snapshot(&source, Some(&turn_a)),
        ),
        "snapshotting an idle parent",
    )?;
    run_turn(c, &mut stream, &mut snapshot, "HANDOFF_REQUEST")?;
    run_turn(c, &mut stream, &mut parent, "TURN_B_CANARY")?;
    let served = env.fake.served();
    c.that(served.len() == 3, || {
        format!("expected 3 Responses requests, got {}", served.len())
    })?;
    let (forked, after) = (served[1].body.to_string(), served[2].body.to_string());
    c.that(
        forked.contains("TURN_A_CANARY") && forked.contains("ANSWER_A"),
        || format!("the snapshot lost turn A: {forked}"),
    )?;
    c.that(
        after.contains("ANSWER_A") && !after.contains("HANDOFF"),
        || format!("the snapshot reached its parent: {after}"),
    )?;
    env.no_egress(c)
}

pub fn snapshot_beside_a_running_turn(env: &ContractEnv, pinned: bool) -> CaseResult {
    let c = Check("snapshot_beside_a_running_turn");
    let mcp = fixture_mcp();
    let gate = Gate::default();
    env.fake.queue([
        Mode::Tool {
            needle: "echo",
            arguments: r#"{"text":"TURN_A_TOOL"}"#,
        },
        Mode::Reply("ANSWER_A".into()),
        Mode::Held(gate.clone(), Box::new(Mode::Reply("ANSWER_B".into()))),
        Mode::Reply("HANDOFF_REPLY".into()),
    ]);
    let client = c.setup(env.launch(Some(&mcp), None), "starting app-server")?;
    let mut parent = c.ok(
        env.open(&client, Open::new().mcp(mcp.clone())),
        "opening the parent thread",
    )?;
    let source = parent.thread_id.clone();
    let mut stream = env.stream(&client);
    let (turn_a, _) = run_turn(c, &mut stream, &mut parent, "TURN_A_CANARY")?;
    let turn_b = c.ok(parent.turn("TURN_B_CANARY"), "starting turn B")?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while env.fake.served().len() < 3 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    c.that(env.fake.served().len() == 3, || {
        "turn B never reached the model".to_string()
    })?;

    let mut snapshot = c.ok(
        env.open(
            &client,
            Open::new()
                .mcp(mcp)
                .snapshot(&source, pinned.then_some(turn_a.as_str())),
        ),
        "snapshotting the parent beside its running turn",
    )?;
    c.that(snapshot.thread_id != source, || {
        "the snapshot kept its parent's thread id".to_string()
    })?;
    let (_, messages) = run_turn(c, &mut stream, &mut snapshot, "HANDOFF_REQUEST")?;
    c.that(
        messages
            .iter()
            .any(|message| message.to_string().contains("HANDOFF_REPLY")),
        || "the snapshot never answered".to_string(),
    )?;
    gate.open();
    let finished = c.some(
        stream.until(TURN, turn_completed(&turn_b)),
        "turn B completing after the snapshot",
    )?;
    c.that(
        completed_status(&finished) == Some(ProviderTurnStatus::Completed),
        || format!("turn B ended {finished}"),
    )?;

    let served = env.fake.served();
    c.that(served.len() == 4, || {
        format!("expected 4 Responses requests, got {}", served.len())
    })?;
    let (before, forked) = (&served[1].body, &served[3].body);
    let sent = forked.to_string();
    c.that(
        [
            "TURN_A_CANARY",
            "TURN_A_TOOL",
            "ANSWER_A",
            "HANDOFF_REQUEST",
        ]
        .iter()
        .all(|text| sent.contains(text)),
        || format!("the snapshot lost turn A: {sent}"),
    )?;
    c.that(!sent.contains("TURN_B_CANARY"), || {
        format!("the snapshot carries turn B: {sent}")
    })?;
    c.that(before["prompt_cache_key"].is_string(), || {
        "the parent sent no prompt_cache_key".to_string()
    })?;
    for field in [
        "model",
        "instructions",
        "tools",
        "tool_choice",
        "reasoning",
        "prompt_cache_key",
    ] {
        c.that(before[field] == forked[field], || {
            format!(
                "{field} differs\nparent: {}\nsnapshot: {}",
                before[field], forked[field]
            )
        })?;
    }
    // WHY: Codex mints a new item id for the instructions message on a fork; the text is the same.
    let without_ids = |input: &Value| -> Vec<Value> {
        let mut items = input.as_array().cloned().unwrap_or_default();
        for item in items.iter_mut().filter_map(Value::as_object_mut) {
            item.remove("id");
        }
        items
    };
    let shared = without_ids(&before["input"]);
    let carried = without_ids(&forked["input"]);
    c.that(!shared.is_empty(), || {
        "the parent sent no input".to_string()
    })?;
    for (index, item) in shared.iter().enumerate() {
        let other = carried.get(index).cloned().unwrap_or_default();
        c.that(*item == other, || {
            format!("SHARED_INPUT_DIFFERS at {index}\nparent: {item}\nsnapshot: {other}")
        })?;
    }
    env.no_egress(c)
}

pub fn replacement_exclusion(env: &ContractEnv, omit_revert: bool) -> CaseResult {
    let c = Check("replacement_exclusion");
    let mcp = fixture_mcp();
    env.fake.queue([
        Mode::Reply("ANSWER_KEEP_A".into()),
        Mode::Reply("ANSWER_DROP_B".into()),
        Mode::Reply("ANSWER_CORRECTED_C".into()),
        Mode::Reply("ANSWER_D".into()),
    ]);
    let client = c.setup(env.launch(Some(&mcp), None), "starting app-server")?;
    let mut session = c.ok(
        env.open(&client, Open::new().mcp(fixture_mcp())),
        "opening persisted thread",
    )?;
    let id = session.thread_id.clone();
    let mut stream = env.stream(&client);
    run_turn(c, &mut stream, &mut session, "KEEP_CANARY_A")?;
    let (excluded, _) = run_turn(c, &mut stream, &mut session, "DROP_CANARY_B")?;
    let preceding = env.fake.served();
    c.that(
        preceding.last().is_some_and(|r| {
            r.body.to_string().contains("DROP_CANARY_B")
                && r.body.to_string().contains("ANSWER_KEEP_A")
        }),
        || "B never reached model with retained history".to_string(),
    )?;
    if !omit_revert {
        let reverted = c.ok(
            client.send_request(
                "thread/revert",
                json!({"threadId": id, "beforeTurnId": excluded}),
            ),
            "reverting excluded turn",
        )?;
        c.that(
            reverted["thread"]["id"] == id
                && reverted["thread"]["sessionId"] == id
                && reverted["thread"]["forkedFromId"].is_null()
                && reverted["thread"]["historyMode"] == "paginated",
            || format!("unexpected revert identity/mode: {reverted}"),
        )?;
    }
    run_turn(c, &mut stream, &mut session, "CORRECTED_CANARY_C")?;
    client.shutdown();
    c.that(
        crate::pool_probes::exits_within(&client, Duration::from_secs(10)),
        || "app-server did not exit".to_string(),
    )?;
    let restarted = c.setup(env.launch(Some(&mcp), None), "restarting app-server")?;
    let mut resumed = c.ok(
        env.open(&restarted, Open::new().resume(&id).mcp(mcp)),
        "ordinary resume",
    )?;
    c.that(resumed.thread_id == id, || {
        "ordinary resume changed identity".to_string()
    })?;
    let mut stream = env.stream(&restarted);
    run_turn(c, &mut stream, &mut resumed, "RESTART_CANARY_D")?;
    let requests = env.fake.served();
    c.that(requests.len() == 4, || {
        format!("expected four requests, got {}", requests.len())
    })?;
    for request in &requests[2..] {
        let input = request.body["input"].to_string();
        c.that(
            ["KEEP_CANARY_A", "ANSWER_KEEP_A", "CORRECTED_CANARY_C"]
                .iter()
                .all(|v| input.contains(v))
                && !request.body.to_string().contains("DROP_CANARY_B")
                && !request.body.to_string().contains("ANSWER_DROP_B")
                && input.matches("CORRECTED_CANARY_C").count() == 1
                && request.body.get("previous_response_id").is_none(),
            || format!("replacement input exclusion failed: {}", request.body),
        )?;
    }
    c.that(
        requests[3].body.to_string().contains("RESTART_CANARY_D")
            && requests[3].body.to_string().contains("ANSWER_CORRECTED_C"),
        || "ordinary resume lost corrected exchange".to_string(),
    )?;
    env.no_egress(c)
}

pub fn a_forked_thread_reverts_its_own_turn(env: &ContractEnv) -> CaseResult {
    let c = Check("a_forked_thread_reverts_its_own_turn");
    let mcp = fixture_mcp();
    env.fake.queue([
        Mode::Reply("ANSWER_SOURCE".into()),
        Mode::Reply("ANSWER_KEEP".into()),
        Mode::Reply("ANSWER_DROP".into()),
        Mode::Reply("ANSWER_CORRECTED".into()),
        Mode::Reply("ANSWER_RESTART".into()),
    ]);
    let client = c.setup(env.launch(Some(&mcp), None), "starting app-server")?;
    let mut parent = c.ok(
        env.open(&client, Open::new().mcp(mcp.clone())),
        "opening the source thread",
    )?;
    let source = parent.thread_id.clone();
    let mut stream = env.stream(&client);
    run_turn(c, &mut stream, &mut parent, "SOURCE_CANARY")?;
    let mut child = c.ok(
        env.open(&client, Open::new().mcp(mcp.clone()).fork(&source)),
        "forking the source",
    )?;
    let fork = child.thread_id.clone();
    run_turn(c, &mut stream, &mut child, "KEEP_CANARY")?;
    let (excluded, _) = run_turn(c, &mut stream, &mut child, "DROP_CANARY")?;
    let before = env.fake.served();
    c.that(
        before.last().is_some_and(|request| {
            let body = request.body.to_string();
            ["SOURCE_CANARY", "ANSWER_KEEP", "DROP_CANARY"]
                .iter()
                .all(|text| body.contains(text))
        }),
        || "the excluded turn never reached the model with its history".to_string(),
    )?;
    let read = c.ok(
        client.send_request(
            "thread/read",
            json!({"threadId": fork, "includeTurns": false}),
        ),
        "reading the fork",
    )?;
    c.that(read["thread"]["forkedFromId"] == source, || {
        format!("Codex does not name the fork's source, so the case proves nothing: {read}")
    })?;

    let rewind: NativeRewind = c.ok(
        serde_json::from_value(
            json!({"provider": "codex", "threadId": fork, "beforeTurnId": excluded}),
        ),
        "building the rewind",
    )?;
    let prepared = c.ok(
        child.launched.control.prepare_rewind(&rewind),
        "rewinding the fork",
    )?;
    c.that(prepared == fork, || {
        format!("the rewind answered {prepared}, not the fork {fork}")
    })?;
    c.that(
        child.launched.control.prepare_rewind(&rewind).is_err(),
        || "Codex reverted a turn the thread no longer has".to_string(),
    )?;

    run_turn(c, &mut stream, &mut child, "CORRECTED_CANARY")?;
    client.shutdown();
    c.that(
        crate::pool_probes::exits_within(&client, Duration::from_secs(10)),
        || "app-server did not exit".to_string(),
    )?;
    let restarted = c.setup(env.launch(Some(&mcp), None), "restarting app-server")?;
    let mut resumed = c.ok(
        env.open(&restarted, Open::new().resume(&fork).mcp(mcp)),
        "resuming the fork",
    )?;
    let mut stream = env.stream(&restarted);
    run_turn(c, &mut stream, &mut resumed, "RESTART_CANARY")?;

    let served = env.fake.served();
    c.that(served.len() == 5, || {
        format!("expected 5 Responses requests, got {}", served.len())
    })?;
    for request in &served[3..] {
        let body = request.body.to_string();
        c.that(
            [
                "SOURCE_CANARY",
                "ANSWER_SOURCE",
                "KEEP_CANARY",
                "ANSWER_KEEP",
                "CORRECTED_CANARY",
            ]
            .iter()
            .all(|text| body.contains(text))
                && !body.contains("DROP_CANARY")
                && !body.contains("ANSWER_DROP")
                && request.body.get("previous_response_id").is_none(),
            || format!("the reverted fork sent the wrong history: {body}"),
        )?;
    }
    env.no_egress(c)
}

pub fn retention_deletes_only_what_nothing_uses(env: &ContractEnv) -> CaseResult {
    use cairn_models::session::codex::retention::{AppServerDeleter, DeleteFailure, ThreadDeleter};
    use cairn_models::wire::codex_app_server::errors::is_held_thread_error;

    let c = Check("retention_deletes_only_what_nothing_uses");
    let refusal = |result: Result<(), DeleteFailure>, what: &str| match result {
        Err(DeleteFailure::Refused(message)) => Ok(message),
        other => Err(c.fail(format!("{what}: expected a refusal, got {other:?}"))),
    };
    let mcp = fixture_mcp();
    env.fake.queue([
        Mode::Reply("ANSWER_SOURCE".into()),
        Mode::Reply("ANSWER_FORK".into()),
    ]);
    let client = c.setup(env.launch(Some(&mcp), None), "starting app-server")?;
    let mut parent = c.ok(
        env.open(&client, Open::new().mcp(mcp.clone())),
        "opening the source thread",
    )?;
    let source = parent.thread_id.clone();
    let mut stream = env.stream(&client);
    let (turn, _) = run_turn(c, &mut stream, &mut parent, "SOURCE_CANARY")?;
    let mut child = c.ok(
        env.open(&client, Open::new().mcp(mcp.clone()).fork(&source)),
        "forking the source",
    )?;
    let fork = child.thread_id.clone();
    run_turn(c, &mut stream, &mut child, "FORK_CANARY")?;

    let home = env.dir().join("codex-home");
    c.ok(
        std::fs::create_dir_all(home.join("archived_sessions")),
        "creating the archive directory",
    )?;
    let codex = c.some(env.managed().installed(), "an installed Codex")?;
    let mut deleter = c.setup(
        AppServerDeleter::start(&codex.path.to_string_lossy(), &home),
        "starting the deleting app-server",
    )?;
    let live = refusal(deleter.delete(&fork), "deleting a thread in use")?;
    c.that(is_held_thread_error(&live, &fork), || {
        format!(
            "Codex's text for a thread in use is {live}, which is_held_thread_error does not match"
        )
    })?;

    client.shutdown();
    c.that(
        crate::pool_probes::exits_within(&client, Duration::from_secs(10)),
        || "app-server did not exit".to_string(),
    )?;
    let referenced = refusal(deleter.delete(&source), "deleting a forked source")?;
    c.that(is_held_thread_error(&referenced, &source), || {
        format!("Codex's text for a forked source is {referenced}, which is_held_thread_error does not match")
    })?;
    for thread in [&fork, &source] {
        if let Err(failure) = deleter.delete(thread) {
            return Err(c.fail(format!("deleting unused thread {thread}: {failure:?}")));
        }
    }
    let gone = refusal(deleter.delete(&source), "deleting a deleted thread")?;
    c.that(is_missing_thread_error(&gone, &source), || {
        format!("Codex's text for deleting a deleted thread is {gone}, which is_missing_thread_error does not match")
    })?;

    let restarted = c.setup(env.launch(Some(&mcp), None), "restarting app-server")?;
    let reverted = match restarted.send_request(
        "thread/revert",
        json!({"threadId": source, "beforeTurnId": turn}),
    ) {
        Ok(result) => return Err(c.fail(format!("Codex reverted a deleted thread ({result})"))),
        Err(error) => error,
    };
    c.that(is_missing_thread_error(&reverted, &source), || {
        format!("Codex's text for reverting a deleted thread is {reverted}, which is_missing_thread_error does not match")
    })
}
