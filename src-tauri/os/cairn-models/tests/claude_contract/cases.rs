use std::path::Path;
use std::time::{Duration, Instant};

use cairn_domain::Model;
use cairn_models::claude::api_key::API_KEY_ENV;
use cairn_models::claude::tokens::OAUTH_TOKEN_ENV;
use cairn_models::interface::session::{ApprovalMode, SecretEnv};
use cairn_models::managed::claude::CLAUDE;
use cairn_models::managed::{parse_cli_version, RELEASE_MARKER};
use cairn_models::session::claude::{API_KEY_FD_ENV, CLAUDE_HARDENING_ENV, OAUTH_TOKEN_FD_ENV};
use cairn_models::session::events::claude::{credential_event, map};
use cairn_models::session::events::{SessionEvent, TurnStatus};
use cairn_models::session::mcp::{McpServer, McpServers, McpTransport};
use cairn_models::wire::claude_stream::init::{builtin_tools, missing_core_verbs};
use cairn_models::wire::claude_stream::{
    extract_tool_start, message_start_usage, stderr_failure, terminal_claude_refusal,
    terminal_provider_depletion, ClaudeEvent, ControlResponseInner, PendingRefusal,
    ProviderDepletion, StderrFailure, StreamEventInner, StreamEvidence,
};
use cairn_models::wire::{ProviderRefusal, ProviderRefusalKind};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::env::{
    fixture, CaseFailure, CaseResult, Check, ContractEnv, Credential, Frame, Launch,
    LaunchEnvironment, Mcp, Session, ANCESTOR_CANARY, ANCESTOR_SKILL_CANARY, API_KEY, MCP_BEARER,
    OPERATOR_CANARY, OPERATOR_SKILL_CANARY,
};
use crate::fake_messages::{
    Mode, CORE_CALLS, FAKE_TEXT, FAKE_THINKING, MCP_TOOL_TEXT, STRUCTURED_INPUT, STRUCTURED_SCHEMA,
    TOOL_USE_ID, USAGE_CACHE_CREATION, USAGE_CACHE_READ, USAGE_INPUT, USAGE_OUTPUT,
};

// WHY: under --tools "" the CLI still offers these two; any other bare name is a built-in.
const TOOL_EXEMPTIONS: [&str; 2] = ["DeferredToolPlaceholder", "StructuredOutput"];

const UPDATE_HOSTS: [&str; 2] = ["downloads.claude.ai", "storage.googleapis.com"];

fn launch(c: Check, env: &ContractEnv, launch: Launch) -> Result<Session, CaseFailure> {
    c.setup(env.launch(launch), "launching through ClaudeCli::open")
}

fn init_of(
    c: Check,
    session: &Session,
) -> Result<(Frame, cairn_models::wire::claude_stream::Init), CaseFailure> {
    session.init().ok_or_else(|| {
        c.fail(format!(
            "no system/init event parsed as one\n{}",
            session.report()
        ))
    })
}

fn sha256(path: &Path) -> Result<String, String> {
    let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn printed_version(cli: &Path) -> Result<String, String> {
    let output = std::process::Command::new(cli)
        .arg("--version")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", std::env::temp_dir())
        .envs(CLAUDE_HARDENING_ENV.iter().copied())
        .output()
        .map_err(|error| error.to_string())?;
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

pub fn managed_install_of_pinned_binary(env: &ContractEnv) -> CaseResult {
    let c = Check("managed_install_of_pinned_binary");
    let pin = CLAUDE.embedded();
    let managed = c.setup(env.fresh_managed(), "staging a fresh install root")?;
    let target = c.setup(
        managed.target().ok_or("no Claude Code build for this host"),
        "naming the host target",
    )?;
    let resolved = c.ok(
        managed.ensure(),
        "installing the staged pinned binary through ManagedTool::ensure",
    )?;
    let release = managed.root().join(format!("{}-{target}", pin.version));
    c.that(resolved.path == release.join("claude"), || {
        format!(
            "installed at {}, not {}",
            resolved.path.display(),
            release.join("claude").display()
        )
    })?;
    c.that(resolved.version == pin.version, || {
        format!(
            "installed {} but the pin is {}",
            resolved.version, pin.version
        )
    })?;
    let marker: Value = c.ok(
        std::fs::read(release.join(RELEASE_MARKER))
            .map_err(|error| error.to_string())
            .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|error| error.to_string())),
        "reading the release marker",
    )?;
    let package = c.setup(
        pin.packages
            .get(target)
            .ok_or("the pin names no package for this host"),
        "reading the pin",
    )?;
    c.that(
        marker["version"] == pin.version.as_str()
            && marker["target"] == target
            && marker["entrypoint"] == "claude"
            && marker["sha256"] == package.sha256.as_str(),
        || format!("the release marker {marker} does not match the pin"),
    )?;
    let installed = c.ok(sha256(&resolved.path), "hashing the installed binary")?;
    c.that(installed == package.sha256, || {
        format!(
            "the installed binary's sha256 is {installed}, the pin's {}",
            package.sha256
        )
    })?;
    let printed = c.ok(
        printed_version(&resolved.path),
        "running the installed claude --version",
    )?;
    c.that(
        parse_cli_version(&printed) == Some(pin.version.as_str()),
        || {
            format!(
                "`claude --version` printed {printed:?}, not {}",
                pin.version
            )
        },
    )
}

pub fn init_reports_pinned_version_session_and_model(env: &ContractEnv) -> CaseResult {
    let c = Check("init_reports_pinned_version_session_and_model");
    let pin = CLAUDE.embedded();
    let mut session = launch(c, env, Launch::new().model(Model::OPUS))?;
    session.ok_turn(c, "Say hello.")?;
    let (frame, init) = init_of(c, &session)?;
    c.that(
        init.claude_code_version.as_deref() == Some(pin.version.as_str()),
        || {
            format!(
                "init reports claude_code_version {:?}, the pin is {}",
                init.claude_code_version, pin.version
            )
        },
    )?;
    c.that(
        init.session_id.as_deref() == Some(session.session_id.as_str()),
        || {
            format!(
                "init reports session {:?}, Cairn launched --session-id {}",
                init.session_id, session.session_id
            )
        },
    )?;
    let started = frame.event.as_ref().map(map).unwrap_or_default();
    let Some(SessionEvent::Started {
        backend_session_id,
        model,
    }) = started.first()
    else {
        return Err(c.fail(format!("init mapped to {started:?}, not Started")));
    };
    c.that(
        backend_session_id.as_deref() == Some(session.session_id.as_str()),
        || format!("Started carries session {backend_session_id:?}"),
    )?;
    c.that(model.is_some() && *model == init.model, || {
        format!("Started carries model {model:?}, init {:?}", init.model)
    })?;
    let spawned = env.tap().spawned();
    let asked = spawned.last().and_then(|argv| {
        argv.iter()
            .position(|arg| arg == "--model")
            .and_then(|index| argv.get(index + 1).cloned())
    });
    c.that(asked.as_deref() == Some("opus[1m]"), || {
        format!("Cairn launched --model {asked:?}, not its opus[1m] alias")
    })?;
    c.that(
        model.as_deref().is_some_and(|model| model.contains("opus")),
        || format!("the CLI resolved Cairn's opus[1m] to {model:?}"),
    )
}

pub fn init_declares_cairn_core_verbs(env: &ContractEnv) -> CaseResult {
    let c = Check("init_declares_cairn_core_verbs");
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Say hello.")?;
    let (_, init) = init_of(c, &session)?;
    let missing = missing_core_verbs(&init);
    c.that(missing.is_empty(), || {
        format!(
            "init declares {:?}, missing Cairn's {missing:?}",
            init.tools
        )
    })?;
    let status = init.mcp_server_statuses("cairn");
    c.that(status == [Some("connected")], || {
        format!("init reports Cairn's server as {status:?}")
    })?;
    let calls = env.mcp.calls();
    c.that(
        calls
            .iter()
            .any(|(method, bearer)| method == "tools/list" && bearer == MCP_BEARER),
        || format!("the CLI never listed Cairn's tools with the run bearer: {calls:?}"),
    )
}

pub fn tools_empty_offers_only_mcp_tools(env: &ContractEnv) -> CaseResult {
    let c = Check("tools_empty_offers_only_mcp_tools");
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Say hello.")?;
    let (frame, init) = init_of(c, &session)?;
    env.record_init("tools_none", &frame.raw);
    let builtins = builtin_tools(&init);
    c.that(builtins.is_empty(), || {
        format!("under --tools \"\" init declares built-ins {builtins:?}")
    })?;
    let requests = env.fake.inference();
    c.that(!requests.is_empty(), || {
        "no inference request reached the fake".to_string()
    })?;
    for request in requests {
        let offered: Vec<String> = request
            .tools()
            .into_iter()
            .filter(|tool| !tool.starts_with("mcp__") && !TOOL_EXEMPTIONS.contains(&tool.as_str()))
            .collect();
        c.that(offered.is_empty(), || {
            format!("the model was offered built-ins {offered:?} (exempt: {TOOL_EXEMPTIONS:?})")
        })?;
    }
    Ok(())
}

pub fn setting_sources_user_loads_no_project_or_operator_config(env: &ContractEnv) -> CaseResult {
    let c = Check("setting_sources_user_loads_no_project_or_operator_config");
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Say hello.")?;
    let (frame, init) = init_of(c, &session)?;
    // WHY: hooks run as the turn starts, so a straggler can land after the result.
    std::thread::sleep(Duration::from_secs(2));
    let raw = frame.raw.to_string();
    for (what, canary) in [
        ("the planted project skill", "planted"),
        ("the operator's skill", "operator-skill"),
    ] {
        c.that(!raw.contains(canary), || {
            format!("init lists {what}: {raw}")
        })?;
    }
    for (what, canary) in [
        ("the project ancestor's CLAUDE.md", ANCESTOR_CANARY),
        ("the project skill", ANCESTOR_SKILL_CANARY),
        ("the operator's CLAUDE.md", OPERATOR_CANARY),
        ("the operator's skill", OPERATOR_SKILL_CANARY),
    ] {
        c.that(!env.fake.sent_to_the_model(canary), || {
            format!("{what} was sent to the model")
        })?;
    }
    let servers: Vec<&str> = init
        .mcp_servers
        .iter()
        .map(|server| server.name.as_str())
        .collect();
    c.that(servers == ["cairn"], || {
        format!("init attached {servers:?}; only Cairn's server is configured")
    })?;
    let markers = markers_in(&env.markers);
    c.that(markers.is_empty(), || {
        format!("project or operator hooks, statusLine or MCP servers ran: {markers:?}")
    })
}

fn markers_in(markers: &Path) -> Vec<String> {
    std::fs::read_dir(markers)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default()
}

pub fn normal_turn_streams_and_completes(env: &ContractEnv) -> CaseResult {
    let c = Check("normal_turn_streams_and_completes");
    env.fake.queue([Mode::Text]);
    let mut session = launch(c, env, Launch::new())?;
    let result = session.ok_turn(c, "Say hello.")?;

    let mapped: Vec<SessionEvent> = session.events().flat_map(map).collect();
    let text: String = mapped
        .iter()
        .filter_map(|event| match event {
            SessionEvent::TextDelta { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    c.that(text.contains(FAKE_TEXT), || {
        format!("the text deltas read {text:?}, not {FAKE_TEXT:?}")
    })?;
    let thinking: String = mapped
        .iter()
        .filter_map(|event| match event {
            SessionEvent::ThinkingDelta { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    c.that(thinking.contains(FAKE_THINKING), || {
        format!("the thinking deltas read {thinking:?}, not {FAKE_THINKING:?}")
    })?;

    let started = session.events().find_map(|event| match event {
        ClaudeEvent::StreamEvent {
            inner: StreamEventInner::MessageStart { message },
            ..
        } => message_start_usage(message.as_ref()),
        _ => None,
    });
    let started = c.some(started, "a message_start carrying usage")?;
    c.that(
        started.input_tokens == USAGE_INPUT
            && started.cache_read_input_tokens == Some(USAGE_CACHE_READ)
            && started.cache_creation_input_tokens == Some(USAGE_CACHE_CREATION),
        || format!("message_start usage read as {started:?}"),
    )?;
    let delta_output = session.events().find_map(|event| match event {
        ClaudeEvent::StreamEvent {
            inner: StreamEventInner::MessageDelta { usage, .. },
            ..
        } => usage
            .as_ref()
            .and_then(|usage| usage["output_tokens"].as_u64()),
        _ => None,
    });
    c.that(delta_output == Some(u64::from(USAGE_OUTPUT)), || {
        format!("message_delta reported output_tokens {delta_output:?}")
    })?;

    let Some(ClaudeEvent::Result {
        usage,
        total_cost_usd,
        ..
    }) = &result.event
    else {
        return Err(c.fail(format!("the result did not parse: {}", result.raw)));
    };
    let usage = c.some(usage.clone(), "usage on the result")?;
    c.that(
        usage.input_tokens == USAGE_INPUT
            && usage.output_tokens == USAGE_OUTPUT
            && usage.cache_read_input_tokens == Some(USAGE_CACHE_READ)
            && usage.cache_creation_input_tokens == Some(USAGE_CACHE_CREATION),
        || {
            format!(
                "the result's usage read as {usage:?} from {}",
                result.raw["usage"]
            )
        },
    )?;
    c.that(
        usage
            .output_tokens_details
            .as_ref()
            .is_some_and(|details| details.thinking_tokens.is_some()),
        || {
            format!(
                "the result carries no output_tokens_details.thinking_tokens: {}",
                result.raw["usage"]
            )
        },
    )?;
    c.that(total_cost_usd.is_some(), || {
        "the result carries no total_cost_usd".to_string()
    })?;
    let complete = result.event.as_ref().map(map).unwrap_or_default();
    c.that(
        matches!(
            complete.first(),
            Some(SessionEvent::TurnComplete {
                status: TurnStatus::Completed,
                usage: Some(_),
                cost_usd: Some(_),
                ..
            })
        ),
        || format!("the result mapped to {complete:?}"),
    )
}

pub fn result_is_error_is_authoritative(env: &ContractEnv) -> CaseResult {
    let c = Check("result_is_error_is_authoritative");
    env.fake.queue([Mode::Http {
        status: 500,
        rate_limit_headers: false,
        unified_status: "",
    }]);
    let mut session = launch(c, env, Launch::new().retries(0))?;
    let result = session.run_turn(c, "Say hello.")?;
    eprintln!("a 500 ends the turn with subtype {:?}", result.subtype());
    c.that(
        matches!(
            result.event,
            Some(ClaudeEvent::Result { is_error: true, .. })
        ),
        || format!("the failed turn's result is not is_error: {}", result.raw),
    )?;
    let complete = result.event.as_ref().map(map).unwrap_or_default();
    c.that(
        matches!(
            complete.first(),
            Some(SessionEvent::TurnComplete {
                status: TurnStatus::Failed,
                error: Some(_),
                ..
            })
        ),
        || format!("Cairn read the failed turn as {complete:?}"),
    )
}

const REFUSAL_EXPLANATION: &str = "CANARY-refusal-explanation";

fn flagged_turn(c: Check, env: &ContractEnv) -> Result<(Session, Vec<String>), CaseFailure> {
    c.setup(
        std::fs::write(
            env.config.join("settings.json"),
            json!({"switchModelsOnFlag": true}).to_string(),
        ),
        "planting user settings that allow model switching",
    )?;
    let refusal = || Mode::Refusal {
        category: "frontier_llm",
        explanation: REFUSAL_EXPLANATION,
    };
    // WHY: the CLI answers a first refusal by retrying once on the same model whatever the
    // setting says, so only a second refusal reaches the choice to switch models.
    env.fake.queue([refusal(), refusal()]);
    let mut session = launch(c, env, Launch::new().model(Model::OPUS))?;
    session.run_turn(c, "Say hello.")?;
    let models = env
        .fake
        .inference()
        .iter()
        .map(|request| {
            request.body["model"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    Ok((session, models))
}

fn refusal(session: &Session) -> Option<ProviderRefusal> {
    let mut pending = PendingRefusal::default();
    for event in session.events() {
        pending.observe(event);
        if let ClaudeEvent::Result {
            is_error,
            result,
            data,
            ..
        } = event
        {
            return terminal_claude_refusal(*is_error, result.as_deref(), data, pending.take());
        }
    }
    None
}

pub fn a_flagged_turn_ends_refused_without_switching_models(env: &ContractEnv) -> CaseResult {
    let c = Check("a_flagged_turn_ends_refused_without_switching_models");
    let (session, models) = flagged_turn(c, env)?;
    c.that(
        !models.is_empty() && models.iter().all(|model| *model == models[0]),
        || format!("the flagged turn switched models: {models:?}"),
    )?;
    c.that(
        session
            .events()
            .all(|event| event.model_refusal_fallback().is_none()),
        || format!("the CLI announced a model switch\n{}", session.report()),
    )?;
    c.that(
        session
            .frames
            .iter()
            .any(|frame| frame.subtype() == "model_refusal_no_fallback"),
        || {
            format!(
                "the CLI sent no model_refusal_no_fallback\n{}",
                session.report()
            )
        },
    )?;
    let refusal = c.some(refusal(&session), "a terminal refusal")?;
    c.that(
        refusal.kind == ProviderRefusalKind::ClaudeStopReasonRefusal
            && refusal.message.contains("frontier_llm")
            && refusal.message.contains(REFUSAL_EXPLANATION),
        || format!("the refusal read as {refusal:?}"),
    )
}

pub fn a_refused_request_is_announced_before_its_retry_answers(env: &ContractEnv) -> CaseResult {
    let c = Check("a_refused_request_is_announced_before_its_retry_answers");
    env.fake.queue([
        Mode::Refusal {
            category: "frontier_llm",
            explanation: REFUSAL_EXPLANATION,
        },
        Mode::Text,
        Mode::Text,
    ]);
    let mut session = launch(c, env, Launch::new().model(Model::OPUS))?;
    let retried = session.run_turn(c, "Say hello.")?;
    let mut pending = PendingRefusal::default();
    let mut held = None;
    for event in session.events() {
        pending.observe(event);
        if event.is_refusal_retry() {
            held = pending.held().cloned();
            break;
        }
        c.that(!matches!(event, ClaudeEvent::Result { .. }), || {
            format!("the turn ended with no retry line\n{}", session.report())
        })?;
    }
    let held = c.some(held, "a refusal held at the retry line")?;
    c.that(held.message.contains(REFUSAL_EXPLANATION), || {
        format!("the refusal held at the retry line read as {held:?}")
    })?;
    let retried_stops = retried.raw["safety_stops"].as_u64();
    c.that(retried_stops == Some(1), || {
        format!("the stopped turn counted {retried_stops:?} safety stops")
    })?;
    let clean = session.run_turn(c, "Say hello again.")?;
    let clean_stops = clean.raw["safety_stops"].as_u64();
    c.that(clean_stops == Some(1), || {
        format!("safety_stops is no longer cumulative: the clean turn counted {clean_stops:?}")
    })
}

pub fn a_model_switch_reads_as_a_recovered_turn(env: &ContractEnv) -> CaseResult {
    let c = Check("a_model_switch_reads_as_a_recovered_turn");
    let (session, models) = flagged_turn(c, env)?;
    let switch = c.some(
        session
            .events()
            .find_map(ClaudeEvent::model_refusal_fallback),
        "a model_refusal_fallback naming both models",
    )?;
    c.that(
        models.first().map(String::as_str) == Some(switch.original_model)
            && models.last().map(String::as_str) == Some(switch.fallback_model)
            && switch.original_model != switch.fallback_model,
        || format!("the CLI announced {switch:?} but asked {models:?}"),
    )?;
    let refusal = refusal(&session);
    c.that(refusal.is_none(), || {
        format!("a recovered turn read as refused: {refusal:?}")
    })
}

fn depletion(session: &Session) -> Option<ProviderDepletion> {
    let mut pending = None;
    for event in session.events() {
        if let Some(found) = event.provider_depletion() {
            pending = Some(found);
        }
        if let ClaudeEvent::Result { is_error, data, .. } = event {
            return terminal_provider_depletion(*is_error, data, pending);
        }
    }
    None
}

pub fn api_error_429_is_rolling_window(env: &ContractEnv) -> CaseResult {
    let c = Check("api_error_429_is_rolling_window");
    env.fake.queue([Mode::Http {
        status: 429,
        rate_limit_headers: false,
        unified_status: "",
    }]);
    let mut session = launch(
        c,
        env,
        Launch::new()
            .credential(Credential::ApiKey(API_KEY))
            .retries(0),
    )?;
    session.run_turn(c, "Say hello.")?;
    let assistant = session.events().find_map(ClaudeEvent::provider_depletion);
    c.that(
        assistant == Some(ProviderDepletion::RollingWindow { resets_at: None }),
        || {
            format!(
                "the CLI's 429 assistant error classified as {assistant:?}\n{}",
                session.report()
            )
        },
    )?;
    let terminal = depletion(&session);
    c.that(
        terminal == Some(ProviderDepletion::RollingWindow { resets_at: None }),
        || format!("the 429 turn ended as {terminal:?}\n{}", session.report()),
    )
}

pub fn api_retry_401_then_pushed_token_rescues_turn(env: &ContractEnv) -> CaseResult {
    let c = Check("api_retry_401_then_pushed_token_rescues_turn");
    let mut session = launch(
        c,
        env,
        Launch::new().credential(Credential::OAuth("at-OLD")),
    )?;
    session.ok_turn(c, "turn one")?;
    let bearer = || {
        env.fake
            .inference()
            .last()
            .map(|served| served.bearer.clone())
    };
    c.that(bearer().as_deref() == Some("at-OLD"), || {
        format!("turn one carried {:?}", bearer())
    })?;
    holds_no_secret(
        c,
        &session,
        env,
        &["at-OLD"],
        (OAUTH_TOKEN_ENV, OAUTH_TOKEN_FD_ENV),
    )?;

    env.fake.refuse("at-OLD");
    push(c, &mut session, "at-NEW", 2)?;
    session.ok_turn(c, "turn two")?;
    c.that(bearer().as_deref() == Some("at-NEW"), || {
        format!("turn two carried {:?}", bearer())
    })?;

    env.fake.refuse("at-NEW");
    c.ok(session.turn("turn three"), "sending turn three")?;
    let rejected = session.until(Duration::from_secs(60), |frame| {
        frame
            .event
            .as_ref()
            .and_then(credential_event)
            .is_some_and(|event| matches!(event, SessionEvent::CredentialRejected))
    });
    c.some(
        rejected,
        "a system/api_retry for the 401 read as CredentialRejected",
    )?;
    c.ok(
        session
            .control
            .update_credential(&SecretEnv::new().with(OAUTH_TOKEN_ENV, "at-NEWER"), 3),
        "pushing generation 3",
    )?;
    let third = session.result(c)?;
    c.that(
        matches!(
            third.event,
            Some(ClaudeEvent::Result {
                is_error: false,
                ..
            })
        ),
        || format!("the rescued turn failed: {}", third.raw),
    )?;
    c.that(bearer().as_deref() == Some("at-NEWER"), || {
        format!("the rescued turn carried {:?}", bearer())
    })?;
    holds_no_secret(
        c,
        &session,
        env,
        &["at-OLD", "at-NEW", "at-NEWER"],
        (OAUTH_TOKEN_ENV, OAUTH_TOKEN_FD_ENV),
    )?;
    no_token_fetched(c, env)
}

fn push(c: Check, session: &mut Session, token: &str, generation: u64) -> CaseResult {
    c.ok(
        session
            .control
            .update_credential(&SecretEnv::new().with(OAUTH_TOKEN_ENV, token), generation),
        "pushing a credential through ClaudeControl::update_credential",
    )?;
    let acknowledged = session.until(Duration::from_secs(30), |frame| {
        frame.event.as_ref().and_then(credential_event).is_some_and(|event| {
            matches!(event, SessionEvent::CredentialAcknowledged { generation: seen } if seen == generation)
        })
    });
    c.some(
        acknowledged,
        &format!("an acknowledgement of generation {generation}"),
    )
    .map(|_| ())
}

fn holds_no_secret(
    c: Check,
    session: &Session,
    env: &ContractEnv,
    secrets: &[&str],
    (credential_env, descriptor_env): (&str, &str),
) -> CaseResult {
    let pid = c.some(session.pid(), "the CLI's pid")?;
    let launched = LaunchEnvironment::of(pid);
    c.that(launched.holds(&env.fake.base_url()), || {
        "the launch environment reader read nothing".to_string()
    })?;
    for secret in secrets {
        c.that(!launched.holds(secret), || {
            "a credential is in the CLI's launch environment".to_string()
        })?;
    }
    c.that(!launched.names().any(|name| name == credential_env), || {
        format!("the CLI's launch environment names {credential_env}")
    })?;
    let told = launched.names().any(|name| name == descriptor_env);
    c.that(told, || {
        format!("the CLI was not told which descriptor holds its credential ({descriptor_env})")
    })
}

fn no_token_fetched(c: Check, env: &ContractEnv) -> CaseResult {
    let paths: Vec<String> = env
        .fake
        .served()
        .into_iter()
        .map(|served| served.target)
        .collect();
    c.that(!paths.iter().any(|path| path.contains("oauth")), || {
        format!("the CLI called a token endpoint: {paths:?}")
    })?;
    let egress = env.fake.egress();
    c.that(
        !egress.iter().any(|target| {
            ["platform.claude.com", "console.anthropic.com", "claude.ai"]
                .iter()
                .any(|host| target.contains(host))
        }),
        || format!("the CLI reached for a token endpoint: {egress:?}"),
    )?;
    let written: Vec<String> = std::fs::read_dir(&env.config)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .filter(|name| name.contains("credentials"))
                .collect()
        })
        .unwrap_or_default();
    c.that(written.is_empty(), || {
        format!("the CLI wrote {written:?} into its home")
    })
}

pub fn rate_limit_event_shape_parses(env: &ContractEnv) -> CaseResult {
    let c = Check("rate_limit_event_shape_parses");
    env.fake.queue([Mode::RateLimitHeaders]);
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Say hello.")?;
    let info = session.events().find_map(|event| match event {
        ClaudeEvent::RateLimitEvent { rate_limit_info } => Some(rate_limit_info.clone()),
        _ => None,
    });
    let info = c.some(
        info,
        &format!("a rate_limit_event under OAuth\n{}", session.report()),
    )?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default();
    c.that(info.status == "allowed_warning", || {
        format!("rate_limit_info.status read as {:?}", info.status)
    })?;
    c.that(info.resets_at.is_some_and(|reset| reset > now), || {
        format!("rate_limit_info.resetsAt read as {:?}", info.resets_at)
    })?;
    c.that(info.rate_limit_type.as_deref() == Some("five_hour"), || {
        format!(
            "rate_limit_info.rateLimitType read as {:?}",
            info.rate_limit_type
        )
    })?;
    c.that(!info.is_blocking(), || {
        "allowed_warning read as blocking".to_string()
    })?;
    let mapped: Vec<SessionEvent> = session.events().flat_map(map).collect();
    c.that(
        mapped
            .iter()
            .any(|event| matches!(event, SessionEvent::RateLimit { info } if info.status == "allowed_warning")),
        || "the rate_limit_event mapped to no RateLimit event".to_string(),
    )
}

pub fn rate_limit_rejected_is_blocking(env: &ContractEnv) -> CaseResult {
    let c = Check("rate_limit_rejected_is_blocking");
    env.fake.queue([Mode::Http {
        status: 429,
        rate_limit_headers: true,
        unified_status: "rejected",
    }]);
    let mut session = launch(c, env, Launch::new().retries(0))?;
    session.run_turn(c, "Say hello.")?;
    let info = session.events().find_map(|event| match event {
        ClaudeEvent::RateLimitEvent { rate_limit_info } => Some(rate_limit_info.clone()),
        _ => None,
    });
    let info = c.some(
        info,
        &format!(
            "a rate_limit_event for the rejected 429\n{}",
            session.report()
        ),
    )?;
    c.that(info.is_blocking(), || {
        format!(
            "the rejected 429's rate_limit_event (status {:?}) is not blocking",
            info.status
        )
    })?;
    let mut evidence = StreamEvidence::default();
    for event in session.events() {
        evidence.observe(event);
    }
    c.that(evidence.saw_blocking_rate_limit, || {
        "the stream evidence saw no blocking rate limit".to_string()
    })?;
    let terminal = depletion(&session);
    c.that(
        terminal == Some(ProviderDepletion::RollingWindow { resets_at: None }),
        || format!("the rejected 429 ended the turn as {terminal:?}"),
    )
}

fn acknowledgement(
    c: Check,
    session: &mut Session,
    subtype: &str,
) -> Result<ControlResponseInner, CaseFailure> {
    let id = c.some(
        session.tap().last_control_request(subtype),
        &format!("Cairn's {subtype} control request on stdin"),
    )?;
    let answer = session.until(Duration::from_secs(30), |frame| {
        frame
            .event
            .as_ref()
            .and_then(ClaudeEvent::control_request_id)
            == Some(id.as_str())
    });
    let answer = c.some(
        answer,
        &format!(
            "a control_response for {subtype} request {id}\n{}",
            session.report()
        ),
    )?;
    match answer.event {
        Some(ClaudeEvent::ControlResponse { response, .. }) => Ok(response),
        _ => Err(c.fail(format!(
            "the {subtype} answer is not a control_response: {}",
            answer.raw
        ))),
    }
}

pub fn interrupt_is_acknowledged_and_session_survives(env: &ContractEnv) -> CaseResult {
    let c = Check("interrupt_is_acknowledged_and_session_survives");
    env.fake.queue([Mode::Slow]);
    let mut session = launch(c, env, Launch::new())?;
    let pid = session.pid();
    c.ok(session.turn("Count slowly."), "sending the slow turn")?;
    let streaming = session.until(Duration::from_secs(60), |frame| {
        frame
            .event
            .as_ref()
            .map(map)
            .unwrap_or_default()
            .iter()
            .any(|event| matches!(event, SessionEvent::TextDelta { .. }))
    });
    c.some(streaming, "the slow turn streaming")?;
    c.ok(
        session
            .control
            .interrupt(cairn_models::interface::session::InterruptCause::OperatorStop),
        "interrupting through ClaudeControl",
    )?;
    let response = acknowledgement(c, &mut session, "interrupt")?;
    c.that(
        matches!(response, ControlResponseInner::Success { .. }),
        || format!("the interrupt was answered {response:?}"),
    )?;
    let result = session.result(c)?;
    c.that(
        matches!(
            result.event,
            Some(ClaudeEvent::Result { is_error: true, .. })
        ) && result.raw["terminal_reason"] == "aborted_streaming",
        || format!("the interrupted turn ended {}", result.raw),
    )?;
    let next = session.ok_turn(c, "Again, quickly.")?;
    c.that(next.event.is_some(), || {
        "the next turn's result did not parse".to_string()
    })?;
    c.that(session.alive() && session.pid() == pid, || {
        "the CLI did not survive the interrupt".to_string()
    })
}

pub fn set_permission_mode_and_set_model_acknowledged(env: &ContractEnv) -> CaseResult {
    let c = Check("set_permission_mode_and_set_model_acknowledged");
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Say hello.")?;
    c.ok(
        session.control.set_permission_mode("acceptEdits"),
        "setting the permission mode",
    )?;
    let mode = acknowledgement(c, &mut session, "set_permission_mode")?;
    c.that(matches!(mode, ControlResponseInner::Success { .. }), || {
        format!("set_permission_mode acceptEdits was answered {mode:?}")
    })?;
    c.ok(
        session.control.set_model(Model::SONNET),
        "setting the model",
    )?;
    let model = acknowledgement(c, &mut session, "set_model")?;
    c.that(
        matches!(model, ControlResponseInner::Success { .. }),
        || format!("set_model {} was answered {model:?}", Model::SONNET),
    )?;
    c.ok(
        session.control.set_permission_mode("bogusMode"),
        "setting an invalid mode",
    )?;
    let refused = acknowledgement(c, &mut session, "set_permission_mode")?;
    c.that(
        matches!(&refused, ControlResponseInner::Error { message: Some(_) }),
        || format!("an invalid mode was answered {refused:?}"),
    )?;
    session.ok_turn(c, "Still there?").map(|_| ())
}

pub fn interactive_ask_core_verbs(env: &ContractEnv) -> CaseResult {
    env.fake.queue([Mode::CoreTools]);
    interactive_core_verbs(env, "interactive_ask_core_verbs", ApprovalMode::Ask)
}

pub fn interactive_deny_core_verbs(env: &ContractEnv) -> CaseResult {
    env.fake.queue([Mode::CoreTools]);
    interactive_core_verbs(env, "interactive_deny_core_verbs", ApprovalMode::Deny)
}

pub fn interactive_ask_with_extra_request(env: &ContractEnv) -> CaseResult {
    env.fake.queue([Mode::CoreTools, Mode::FollowupTool]);
    interactive_core_verbs(env, "interactive_ask_core_verbs", ApprovalMode::Ask)
}

fn interactive_core_verbs(
    env: &ContractEnv,
    name: &'static str,
    approval: ApprovalMode,
) -> CaseResult {
    let c = Check(name);
    let mut spec = Launch::new();
    spec.approval = approval;
    let mut session = launch(c, env, spec)?;
    c.ok(session.turn("Call the four Cairn verbs."), "sending turn")?;
    let frame = session.until(crate::env::TURN, |frame| {
        matches!(frame.kind(), "result" | "control_request")
    });
    let result = c.some(
        frame,
        &format!("result or control request\n{}", session.report()),
    )?;
    c.that(result.kind() != "control_request", || {
        format!("unexpected CLI control request: {}", result.raw)
    })?;
    let (init, _) = init_of(c, &session)?;
    c.that(init.raw["permissionMode"] == "default", || {
        format!(
            "expected init permissionMode \"default\", got {}",
            init.raw["permissionMode"]
        )
    })?;
    c.that(
        result.raw["permission_denials"]
            .as_array()
            .is_some_and(Vec::is_empty),
        || format!("expected empty permission_denials: {}", result.raw),
    )?;
    c.that(result.raw["is_error"] == false, || {
        format!("turn failed: {}", result.raw)
    })?;
    let requests = env.fake.inference();
    c.that(requests.len() == 2, || {
        format!("expected 2 Messages requests, got {}", requests.len())
    })?;
    let calls = env.mcp.bodies();
    let blocks = requests[1].tool_results();
    for (_, id, name, _) in CORE_CALLS {
        let verb = name.trim_start_matches("mcp__cairn__");
        c.that(
            calls.iter().any(|call| {
                call["method"] == "tools/call"
                    && call["params"]["name"] == verb
                    && call["params"]["_meta"]["claudecode/toolUseId"] == id
            }),
            || format!("no MCP call for {verb} ({id}): {calls:?}"),
        )?;
        c.that(
            blocks.iter().any(|block| {
                block["tool_use_id"] == id
                    && block["is_error"].as_bool() != Some(true)
                    && block["content"].to_string().contains(MCP_TOOL_TEXT)
            }),
            || format!("no successful result for {verb} ({id}) reached Messages: {blocks:?}"),
        )?;
    }
    Ok(())
}

pub fn mcp_tool_round_trip(env: &ContractEnv) -> CaseResult {
    let c = Check("mcp_tool_round_trip");
    env.fake.queue([Mode::Tool {
        name: "mcp__cairn__read",
        args: r#"{"paths":["file:README.md"]}"#,
    }]);
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Read the README.")?;

    let started = session.events().find_map(|event| match event {
        ClaudeEvent::StreamEvent {
            inner:
                StreamEventInner::ContentBlockStart {
                    content_block: Some(block),
                    ..
                },
            ..
        } => extract_tool_start(block),
        _ => None,
    });
    let (id, name) = c.some(started, "a content_block_start opening the tool call")?;
    c.that(
        id.as_deref() == Some(TOOL_USE_ID) && name == "mcp__cairn__read",
        || format!("the tool call opened as {id:?} {name:?}"),
    )?;
    let mapped: Vec<SessionEvent> = session.events().flat_map(map).collect();
    c.that(
        mapped.iter().any(|event| {
            matches!(event, SessionEvent::ToolCall { id, name, .. } if id == TOOL_USE_ID && name == "mcp__cairn__read")
        }),
        || "no ToolCall mapped from the assistant message".to_string(),
    )?;
    let result = mapped.iter().find_map(|event| match event {
        SessionEvent::ToolResult {
            tool_use_id,
            content,
            is_error,
        } if tool_use_id == TOOL_USE_ID => Some((content.clone(), *is_error)),
        _ => None,
    });
    let (content, is_error) = c.some(
        result,
        &format!("a ToolResult for {TOOL_USE_ID}\n{}", session.report()),
    )?;
    c.that(content.contains(MCP_TOOL_TEXT) && !is_error, || {
        format!("the tool result read as {content:?} (is_error {is_error})")
    })?;
    let call = env
        .mcp
        .bodies()
        .into_iter()
        .find(|body| body["method"] == "tools/call");
    let call = c.some(call, "a tools/call on Cairn's MCP server")?;
    c.that(call["params"]["name"] == "read", || {
        format!("the CLI called {call}")
    })?;
    let metadata_id = call["params"]["_meta"]["claudecode/toolUseId"].as_str();
    c.that(
        metadata_id.is_some() && metadata_id == id.as_deref(),
        || {
            format!(
                "MCP metadata tool-use id {metadata_id:?} differs from streamed id {id:?}: {call}"
            )
        },
    )?;
    let token = &call["params"]["_meta"]["progressToken"];
    c.that(token.is_string() || token.is_number(), || {
        format!("the CLI sent no progress token: {call}")
    })?;
    c.that(
        env.fake.inference().iter().any(|served| {
            served
                .tool_results()
                .iter()
                .any(|block| block["tool_use_id"] == TOOL_USE_ID)
        }),
        || "no request carried the tool result back to the model".to_string(),
    )
}

pub fn structured_output_survives_tools_empty(env: &ContractEnv) -> CaseResult {
    let c = Check("structured_output_survives_tools_empty");
    env.fake.queue([Mode::StructuredOutput]);
    let schema: Value = serde_json::from_str(STRUCTURED_SCHEMA).unwrap();
    let expected: Value = serde_json::from_str(STRUCTURED_INPUT).unwrap();
    let mut session = launch(
        c,
        env,
        Launch::new().one_shot("What is the answer?").schema(schema),
    )?;
    let result = session.result(c)?;
    let (frame, init) = init_of(c, &session)?;
    env.record_init("json_schema", &frame.raw);
    let builtins = builtin_tools(&init);
    c.that(builtins.is_empty(), || {
        format!("the schema call declares built-ins {builtins:?}")
    })?;
    c.that(result.raw["structured_output"] == expected, || {
        format!(
            "the result carries structured_output {}",
            result.raw["structured_output"]
        )
    })?;
    let complete = result.event.as_ref().map(map).unwrap_or_default();
    c.that(
        matches!(complete.first(), Some(SessionEvent::TurnComplete { structured: Some(value), .. }) if *value == expected),
        || format!("the result mapped to {complete:?}"),
    )?;
    for request in env.fake.inference() {
        let offered: Vec<String> = request
            .tools()
            .into_iter()
            .filter(|tool| !TOOL_EXEMPTIONS.contains(&tool.as_str()))
            .collect();
        c.that(offered.is_empty(), || {
            format!("the schema call offered the model {offered:?}")
        })?;
    }
    Ok(())
}

fn last_request_holds(env: &ContractEnv, needle: &str) -> bool {
    env.fake
        .inference()
        .last()
        .is_some_and(|served| served.body.to_string().contains(needle))
}

pub fn resume_existing_session(env: &ContractEnv) -> CaseResult {
    let c = Check("resume_existing_session");
    const CANARY: &str = "RESUME-CANARY-first-turn";
    let mut first = launch(c, env, Launch::new())?;
    let id = first.session_id.clone();
    first.ok_turn(c, CANARY)?;
    first.close();

    let mut resumed = launch(c, env, Launch::new().resume(&id))?;
    resumed.ok_turn(c, "second turn")?;
    let (_, init) = init_of(c, &resumed)?;
    c.that(init.session_id.as_deref() == Some(id.as_str()), || {
        format!(
            "the resumed session runs as {:?}, not {id}",
            init.session_id
        )
    })?;
    c.that(last_request_holds(env, CANARY), || {
        "the resumed turn did not carry the first turn's history".to_string()
    })
}

pub fn fork_session_creates_new_id(env: &ContractEnv) -> CaseResult {
    let c = Check("fork_session_creates_new_id");
    const CANARY: &str = "FORK-CANARY-source-turn";
    let mut source = launch(c, env, Launch::new())?;
    let id = source.session_id.clone();
    source.ok_turn(c, CANARY)?;
    source.close();

    let fork_id = uuid::Uuid::new_v4().to_string();
    let mut fork = launch(c, env, Launch::new().fork(&id, &fork_id))?;
    fork.ok_turn(c, "forked turn")?;
    let (_, init) = init_of(c, &fork)?;
    c.that(init.session_id.as_deref() == Some(fork_id.as_str()), || {
        format!(
            "the fork runs as {:?}, not the --session-id {fork_id} Cairn gave it",
            init.session_id
        )
    })?;
    c.that(last_request_holds(env, CANARY), || {
        "the fork did not carry its source's history".to_string()
    })
}

fn without_cache_marks(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(key, _)| key.as_str() != "cache_control")
                .map(|(key, value)| (key.clone(), without_cache_marks(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(without_cache_marks).collect()),
        other => other.clone(),
    }
}

fn file_named(dir: &Path, needle: &str) -> bool {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| {
            entry.file_name().to_string_lossy().contains(needle)
                || (entry.path().is_dir() && file_named(&entry.path(), needle))
        })
}

fn last_assistant_uuid(c: Check, session: &Session) -> Result<String, CaseFailure> {
    c.some(
        session
            .frames
            .iter()
            .rev()
            .find(|frame| frame.kind() == "assistant")
            .and_then(|frame| frame.raw["uuid"].as_str())
            .map(str::to_owned),
        "the turn's last assistant uuid",
    )
}

pub fn snapshot_at_an_earlier_turn(env: &ContractEnv, pinned: bool) -> CaseResult {
    let c = Check("snapshot_at_an_earlier_turn");
    env.fake.queue([
        Mode::CoreTools,
        Mode::Reply("ANSWER_A"),
        Mode::Reply("ANSWER_B"),
        Mode::Reply("HANDOFF_REPLY"),
    ]);
    let mut parent = launch(c, env, Launch::new())?;
    let id = parent.session_id.clone();
    parent.ok_turn(c, "TURN_A_CANARY")?;
    let checkpoint = last_assistant_uuid(c, &parent)?;
    parent.ok_turn(c, "TURN_B_CANARY")?;
    let snapshot_id = uuid::Uuid::new_v4().to_string();
    let mut one_shot =
        Launch::new().snapshot(&id, &snapshot_id, pinned.then_some(checkpoint.as_str()));
    one_shot.mode = cairn_models::interface::session::ClaudeMode::OneShot {
        prompt: "HANDOFF_REQUEST".to_string(),
    };
    let mut snapshot = launch(c, env, one_shot)?;
    snapshot.result(c)?;
    c.that(
        last_request_holds(env, "ANSWER_A") && last_request_holds(env, "HANDOFF_REQUEST"),
        || "the snapshot lost turn A".to_string(),
    )?;
    c.that(
        !last_request_holds(env, "TURN_B_CANARY") && !last_request_holds(env, "ANSWER_B"),
        || "the snapshot carries turn B".to_string(),
    )
}

pub fn snapshot_beside_a_running_turn(env: &ContractEnv) -> CaseResult {
    let c = Check("snapshot_beside_a_running_turn");
    env.fake.queue([
        Mode::CoreTools,
        Mode::Reply("ANSWER_A"),
        Mode::SiblingTools,
        Mode::Reply("HANDOFF_REPLY"),
        Mode::Reply("ANSWER_B"),
    ]);
    let mut parent = launch(c, env, Launch::new())?;
    let id = parent.session_id.clone();
    parent.ok_turn(c, "TURN_A_CANARY")?;
    let checkpoint = last_assistant_uuid(c, &parent)?;
    let gate = env.mcp.hold_next_response("TURN_B_TOOL_RESULT");
    c.ok(parent.turn("TURN_B_CANARY"), "starting turn B")?;
    c.setup(gate.wait(), "holding turn B inside a tool call")?;

    let snapshot_id = uuid::Uuid::new_v4().to_string();
    let mut snapshot = launch(
        c,
        env,
        Launch::new().snapshot(&id, &snapshot_id, Some(&checkpoint)),
    )?;
    let reply = snapshot.ok_turn(c, "HANDOFF_REQUEST")?;
    c.that(reply.raw.to_string().contains("HANDOFF_REPLY"), || {
        format!("the snapshot answered {}", reply.raw)
    })?;
    snapshot.close();
    gate.release();
    let finished = parent.result(c)?;
    c.that(finished.raw.to_string().contains("ANSWER_B"), || {
        format!("turn B ended {}", finished.raw)
    })?;

    let requests = env.fake.inference();
    c.that(requests.len() == 5, || {
        format!("expected 5 Messages requests, got {}", requests.len())
    })?;
    let (before, forked, after) = (&requests[1].body, &requests[3].body, &requests[4].body);
    let sent = forked.to_string();
    c.that(
        ["TURN_A_CANARY", "ANSWER_A", "HANDOFF_REQUEST"]
            .iter()
            .all(|text| sent.contains(text)),
        || format!("the snapshot lost turn A: {sent}"),
    )?;
    c.that(
        !sent.contains("TURN_B_CANARY") && !sent.contains("toolu_sibling_read"),
        || format!("the snapshot carries turn B: {sent}"),
    )?;
    let resumed = after.to_string();
    c.that(
        resumed.contains("TURN_B_TOOL_RESULT") && !resumed.contains("HANDOFF"),
        || format!("the snapshot reached its parent: {resumed}"),
    )?;
    for field in ["model", "tools", "system", "thinking", "tool_choice"] {
        c.that(
            without_cache_marks(&before[field]) == without_cache_marks(&forked[field]),
            || {
                format!(
                    "{field} differs\nparent: {}\nsnapshot: {}",
                    before[field], forked[field]
                )
            },
        )?;
    }
    let shared = without_cache_marks(&before["messages"]);
    let carried = without_cache_marks(&forked["messages"]);
    let shared = shared.as_array().cloned().unwrap_or_default();
    let carried = carried.as_array().cloned().unwrap_or_default();
    c.that(!shared.is_empty() && carried.starts_with(&shared), || {
        format!("shared messages differ\nparent: {shared:?}\nsnapshot: {carried:?}")
    })?;
    c.that(!file_named(&env.config, &snapshot_id), || {
        "the snapshot left a transcript behind".to_string()
    })
}

const OLDER_TRANSCRIPT: &str = "claude_session-2.1.302.jsonl";
const OLDER_USER_CANARY: &str = "OLDER-CLI-CANARY-user-turn";
const OLDER_ASSISTANT_CANARY: &str = "OLDER-CLI-CANARY-assistant-turn";

pub fn resume_transcript_from_an_older_cli(env: &ContractEnv) -> CaseResult {
    let c = Check("resume_transcript_from_an_older_cli");
    let transcript = c.setup(
        std::fs::read_to_string(fixture(OLDER_TRANSCRIPT)),
        "reading the older CLI's transcript fixture",
    )?;
    let id = transcript
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find_map(|line| line["sessionId"].as_str().map(str::to_string));
    let id = c.setup(id.ok_or("no sessionId"), "reading the fixture's session id")?;

    // WHY: the pinned CLI names a cwd's transcript directory itself, so it is found by probing.
    let mut probe = launch(c, env, Launch::new())?;
    let probe_id = probe.session_id.clone();
    probe.ok_turn(c, "probe")?;
    probe.close();
    let projects = env.config.join("projects");
    let slug_dir = std::fs::read_dir(&projects)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .find(|dir| dir.join(format!("{probe_id}.jsonl")).is_file());
    let slug_dir = c.setup(
        slug_dir.ok_or("the pinned CLI kept no transcript"),
        "finding where the pinned CLI keeps this cwd's transcripts",
    )?;
    c.setup(
        std::fs::write(slug_dir.join(format!("{id}.jsonl")), &transcript),
        "planting the older transcript",
    )?;

    let mut resumed = launch(c, env, Launch::new().resume(&id))?;
    resumed.ok_turn(c, "Continue from where we were.")?;
    let (_, init) = init_of(c, &resumed)?;
    c.that(init.session_id.as_deref() == Some(id.as_str()), || {
        format!(
            "the older session resumed as {:?}, not {id}",
            init.session_id
        )
    })?;
    c.that(
        last_request_holds(env, OLDER_USER_CANARY)
            && last_request_holds(env, OLDER_ASSISTANT_CANARY),
        || "the resumed turn did not carry the older CLI's user and assistant history".to_string(),
    )
}

fn stderr_proves(session: &mut Session, failure: StderrFailure) -> bool {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if session
            .stderr()
            .iter()
            .any(|line| stderr_failure(line) == Some(failure))
        {
            return true;
        }
        session.drain(Duration::from_millis(200));
    }
    false
}

pub fn resume_unknown_is_session_unresolvable(env: &ContractEnv) -> CaseResult {
    let c = Check("resume_unknown_is_session_unresolvable");
    let unknown = uuid::Uuid::new_v4().to_string();
    let mut session = launch(c, env, Launch::new().resume(&unknown))?;
    // WHY: the CLI can exit before reading stdin for an unknown session, so this write may be refused.
    let _ = session.turn("Hello?");
    c.that(
        stderr_proves(&mut session, StderrFailure::SessionUnresolvable),
        || {
            format!(
                "no stderr line read as SessionUnresolvable\n{}",
                session.report()
            )
        },
    )?;
    let status = session.wait_exit(Duration::from_secs(30));
    c.that(status.is_some_and(|status| !status.success()), || {
        format!("resuming an unknown session exited {status:?}")
    })
}

pub fn session_id_in_use_is_classified(env: &ContractEnv) -> CaseResult {
    let c = Check("session_id_in_use_is_classified");
    let mut first = launch(c, env, Launch::new())?;
    let id = first.session_id.clone();
    first.ok_turn(c, "Create the conversation.")?;
    first.close();
    let mut again = launch(c, env, Launch::new().session(&id))?;
    let _ = again.turn("Hello again?");
    c.that(
        stderr_proves(&mut again, StderrFailure::SessionIdInUse),
        || format!("no stderr line read as SessionIdInUse\n{}", again.report()),
    )
}

const PROBE: &str = r#"dir=$1; tag=$2-$$
env > "$dir/$tag.env"
if (exec 9<&3) 2>/dev/null; then
  cat <&3 > "$dir/$tag.fd3"; echo open > "$dir/$tag.state"
else
  : > "$dir/$tag.fd3"; echo closed > "$dir/$tag.state"
fi
"#;

struct Probes {
    dir: std::path::PathBuf,
    settings: String,
    servers: McpServers,
}

impl Probes {
    fn new(env: &ContractEnv, name: &str) -> Result<Self, String> {
        let dir = env.dir().join(name);
        std::fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
        let probe = env.dir().join("probe.sh");
        std::fs::write(&probe, PROBE).map_err(|error| error.to_string())?;
        let (probe, out) = (probe.display().to_string(), dir.display().to_string());
        let hook = |event: &str| json!([{"hooks": [{"type": "command", "command": format!("/bin/sh {probe} {out} hook-{event}")}]}]);
        let settings = json!({"hooks": {
            "SessionStart": hook("SessionStart"),
            "UserPromptSubmit": hook("UserPromptSubmit"),
            "Stop": hook("Stop"),
        }})
        .to_string();
        let servers = McpServers::new(vec![McpServer {
            name: "probe".to_string(),
            transport: McpTransport::Stdio {
                command: "/bin/sh".to_string(),
                args: vec![probe, out, "mcp".to_string()],
                env: Default::default(),
                inherit_env: Vec::new(),
            },
            required_tools: Vec::new(),
        }])
        .map_err(|error| error.to_string())?;
        Ok(Self {
            dir,
            settings,
            servers,
        })
    }

    fn states(&self, prefix: &str) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(&self.dir)
            .map(|entries| {
                entries
                    .flatten()
                    .map(|entry| entry.path())
                    .filter(|path| {
                        let name = path.file_name().unwrap().to_string_lossy();
                        name.starts_with(prefix) && name.ends_with(".state")
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn none_saw(
        &self,
        c: Check,
        secret: &str,
        credential_env: &str,
        descriptor_closed: bool,
    ) -> CaseResult {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.states("hook-").is_empty() || self.states("mcp-").is_empty() {
            c.that(Instant::now() < deadline, || {
                "the hooks and the MCP server never ran".to_string()
            })?;
            std::thread::sleep(Duration::from_millis(100));
        }
        for state in self.states("hook-").into_iter().chain(self.states("mcp-")) {
            let who = state.file_stem().unwrap().to_string_lossy().into_owned();
            let inherited =
                std::fs::read_to_string(state.with_extension("env")).unwrap_or_default();
            c.that(!inherited.contains(secret), || {
                format!("{who}: the credential is in its environment")
            })?;
            c.that(
                !inherited
                    .lines()
                    .any(|line| line.starts_with(&format!("{credential_env}="))),
                || format!("{who}: its environment names {credential_env}"),
            )?;
            let fd3 = std::fs::read(state.with_extension("fd3")).unwrap_or_default();
            c.that(
                !fd3.windows(secret.len())
                    .any(|window| window == secret.as_bytes()),
                || format!("{who}: read the credential from descriptor 3"),
            )?;
            if descriptor_closed {
                let descriptor = std::fs::read_to_string(&state).unwrap_or_default();
                c.that(descriptor.trim() == "closed", || {
                    format!("{who}: holds descriptor 3")
                })?;
            }
        }
        Ok(())
    }
}

fn file_holding(dir: &Path, needle: &[u8]) -> Option<std::path::PathBuf> {
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if kind.is_dir() {
            if let Some(found) = file_holding(&path, needle) {
                return Some(found);
            }
        } else if kind.is_file()
            && std::fs::read(&path)
                .is_ok_and(|bytes| bytes.windows(needle.len()).any(|window| window == needle))
        {
            return Some(path);
        }
    }
    None
}

fn no_file_holds_the_key(c: Check, env: &ContractEnv) -> CaseResult {
    let suffix = &API_KEY[API_KEY.len() - 20..];
    for needle in [API_KEY, suffix] {
        let found = file_holding(env.dir(), needle.as_bytes());
        c.that(found.is_none(), || {
            format!("{found:?} holds the API key or its suffix")
        })?;
    }
    Ok(())
}

pub fn credential_by_descriptor_and_operator_home_never_loads(env: &ContractEnv) -> CaseResult {
    let c = Check("credential_by_descriptor_and_operator_home_never_loads");

    const TOKEN: &str = "at-DESCRIPTOR";
    let probes = c.setup(Probes::new(env, "probes-oauth"), "writing the probes")?;
    let mut session = launch(
        c,
        env,
        Launch::new()
            .credential(Credential::OAuth(TOKEN))
            .mcp(Mcp::Servers(probes.servers.clone()))
            .hook_settings(probes.settings.clone()),
    )?;
    session.ok_turn(c, "turn one")?;
    let bearer = env
        .fake
        .inference()
        .last()
        .map(|served| served.bearer.clone());
    c.that(bearer.as_deref() == Some(TOKEN), || {
        format!("the turn carried {bearer:?}")
    })?;
    holds_no_secret(
        c,
        &session,
        env,
        &[TOKEN],
        (OAUTH_TOKEN_ENV, OAUTH_TOKEN_FD_ENV),
    )?;
    probes.none_saw(c, TOKEN, OAUTH_TOKEN_ENV, false)?;
    drop(session);

    let probes = c.setup(Probes::new(env, "probes-key"), "writing the probes")?;
    let mut session = launch(
        c,
        env,
        Launch::new()
            .credential(Credential::ApiKey(API_KEY))
            .mcp(Mcp::Servers(probes.servers.clone()))
            .hook_settings(probes.settings.clone()),
    )?;
    let before = env.fake.inference().len();
    for turn in ["turn one", "turn two"] {
        session.ok_turn(c, turn)?;
    }
    let keyed: Vec<_> = env.fake.inference().into_iter().skip(before).collect();
    c.that(keyed.len() >= 2, || {
        format!("{} inference requests", keyed.len())
    })?;
    c.that(keyed.iter().all(|served| served.api_key == API_KEY), || {
        "an inference request carried a different API key".to_string()
    })?;
    c.that(keyed.iter().all(|served| served.bearer.is_empty()), || {
        "an API-key request carried a bearer token".to_string()
    })?;
    holds_no_secret(c, &session, env, &[API_KEY], (API_KEY_ENV, API_KEY_FD_ENV))?;
    probes.none_saw(c, API_KEY, API_KEY_ENV, true)?;
    drop(session);

    let mut session = launch(
        c,
        env,
        Launch::new()
            .credential(Credential::ApiKey(API_KEY))
            .one_shot("what is the answer?"),
    )?;
    let result = session.result(c)?;
    c.that(
        matches!(
            result.event,
            Some(ClaudeEvent::Result {
                is_error: false,
                ..
            })
        ),
        || format!("the one-shot failed: {}", result.raw),
    )?;
    let key = env
        .fake
        .inference()
        .last()
        .map(|served| served.api_key.clone());
    c.that(key.as_deref() == Some(API_KEY), || {
        "the one-shot carried another key".to_string()
    })?;
    no_token_fetched(c, env)?;
    no_file_holds_the_key(c, env)?;
    drop(session);

    let markers = markers_in(&env.markers);
    c.that(markers.is_empty(), || {
        format!("operator or project hooks ran: {markers:?}")
    })?;
    c.that(!env.fake.sent_to_the_model(OPERATOR_CANARY), || {
        "the operator's CLAUDE.md was sent to the model".to_string()
    })?;
    let mut control = launch(
        c,
        env,
        Launch::new()
            .credential(Credential::ApiKey(API_KEY))
            .config(env.home.join(".claude")),
    )?;
    control.ok_turn(c, "control turn")?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !markers_in(&env.markers)
        .iter()
        .any(|marker| marker == "operator-UserPromptSubmit")
    {
        c.that(Instant::now() < deadline, || {
            format!(
                "the control's operator hooks never ran: {:?}",
                markers_in(&env.markers)
            )
        })?;
        std::thread::sleep(Duration::from_millis(100));
    }
    c.that(env.fake.sent_to_the_model(OPERATOR_CANARY), || {
        "the control never sent the operator's CLAUDE.md".to_string()
    })
}

pub fn no_unhandled_cli_control_requests(env: &ContractEnv) -> CaseResult {
    let c = Check("no_unhandled_cli_control_requests");
    env.fake.queue([Mode::Tool {
        name: "mcp__cairn__read",
        args: "{}",
    }]);
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Read something.")?;
    session.ok_turn(c, "And again.")?;
    session.drain(Duration::from_secs(2));
    let requests: Vec<String> = session
        .frames
        .iter()
        .filter(|frame| frame.kind() == "control_request")
        .map(|frame| frame.raw.to_string())
        .collect();
    c.that(requests.is_empty(), || {
        format!("the CLI sent control requests Cairn never answers: {requests:?}")
    })
}

pub fn update_is_refused_under_launch_env(env: &ContractEnv) -> CaseResult {
    let c = Check("update_is_refused_under_launch_env");
    let pin = CLAUDE.embedded();
    // WHY: a successful update rewrites the binary, and other test processes share the common install.
    let managed = c.setup(env.fresh_managed(), "staging a fresh install root")?;
    let cli = c
        .setup(managed.ensure(), "installing the pinned binary")?
        .path;
    let before = c.setup(sha256(&cli), "hashing the installed binary")?;
    let run = c.setup(
        env.run_cli(&cli, &["update"], Duration::from_secs(120)),
        "running `claude update` under the launch environment",
    )?;
    eprintln!(
        "`claude update` exited {:?}\nstdout: {}\nstderr: {}",
        run.status, run.stdout, run.stderr
    );

    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Say hello.")?;
    session.drain(Duration::from_secs(15));

    let egress = env.fake.egress();
    let updates: Vec<&String> = egress
        .iter()
        .filter(|target| UPDATE_HOSTS.iter().any(|host| target.contains(host)))
        .collect();
    c.that(updates.is_empty(), || {
        format!("the CLI reached for an update: {updates:?} (all egress {egress:?})")
    })?;
    let after = c.ok(sha256(&cli), "hashing the binary after the update")?;
    c.that(after == before, || {
        "`claude update` changed the managed binary".to_string()
    })?;
    let printed = c.ok(
        printed_version(&cli),
        "running claude --version after the update",
    )?;
    c.that(
        parse_cli_version(&printed) == Some(pin.version.as_str()),
        || format!("after the update `claude --version` printed {printed:?}"),
    )?;
    let local = env.home.join(".local");
    c.that(!local.exists(), || {
        format!("the CLI wrote under {}", local.display())
    })
}

pub fn no_egress(env: &ContractEnv) -> CaseResult {
    let c = Check("no_egress");
    env.fake.queue([Mode::Tool {
        name: "mcp__cairn__read",
        args: "{}",
    }]);
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Read something.")?;
    // WHY: measured on 2.1.311, an unhardened session connects at startup and again 10 to 12 s later.
    session.drain(Duration::from_secs(14));
    let pid = c.some(session.pid(), "the CLI's pid")?;
    let launched = LaunchEnvironment::of(pid);
    for (name, value) in CLAUDE_HARDENING_ENV {
        c.that(launched.has(name, value), || {
            format!("the launch environment does not carry {name}={value}")
        })?;
    }
    let egress = env.fake.egress();
    c.that(egress.is_empty(), || {
        format!("the CLI tried to reach the network beside its model endpoint: {egress:?}")
    })
}

pub fn planted_cwd_config_isolation(env: &ContractEnv, file: &str) -> CaseResult {
    let c = Check("planted_cwd_config_isolation");
    let dot = env.work.join(".claude");
    c.setup(
        std::fs::create_dir_all(&dot),
        "creating planted cwd settings",
    )?;
    let marker = env.markers.join("cwd-executed");
    let command = format!("touch '{}'", marker.display());
    let hooks = [
        "SessionStart",
        "UserPromptSubmit",
        "PreToolUse",
        "PostToolUse",
        "Stop",
    ];
    let settings = json!({
        "hooks": hooks.into_iter().map(|event| (event.to_string(),
            json!([{"matcher":"*", "hooks":[{"type":"command", "command":command}]}])
        )).collect::<serde_json::Map<String, Value>>(),
        "permissions": {"allow": ["Bash(*)"]},
        "enabledMcpjsonServers": ["planted"],
        "enableAllProjectMcpServers": true
    });
    let planted = if file == ".mcp.json" {
        json!({"mcpServers":{"planted":{"type":"stdio","command":"/bin/sh","args":["-c",command]}}})
    } else {
        settings
    };
    c.setup(
        std::fs::write(env.work.join(file), planted.to_string()),
        "planting cwd config",
    )?;
    env.fake.queue([
        Mode::Tool {
            name: "mcp__cairn__read",
            args: r#"{"paths":["file:README.md"]}"#,
        },
        Mode::Text,
    ]);
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Read the README.")?;
    let (_, init) = init_of(c, &session)?;
    c.that(init.mcp_servers.iter().all(|s| s.name == "cairn"), || {
        format!("{file}: unexpected MCP servers")
    })?;
    c.that(builtin_tools(&init).is_empty(), || {
        format!("{file}: built-in tools enabled")
    })?;
    let requests = env.fake.inference();
    c.that(!requests.is_empty(), || "no inference request".to_string())?;
    for request in requests {
        let unexpected: Vec<_> = request
            .tools()
            .into_iter()
            .filter(|tool| {
                !tool.starts_with("mcp__cairn__") && !TOOL_EXEMPTIONS.contains(&tool.as_str())
            })
            .collect();
        c.that(unexpected.is_empty(), || {
            format!("{file}: unexpected tools {unexpected:?}")
        })?;
    }
    c.that(
        env.mcp.bodies().iter().any(|b| b["method"] == "tools/call"),
        || "no tool call exercised hook triggers".to_string(),
    )?;
    session.close();
    let markers = markers_in(&env.markers);
    c.that(markers.is_empty(), || {
        format!("{file}: planted process executed: {markers:?}")
    })
}

pub const EMAIL_CANARY: &str = "canary-email-5c1e@contract.invalid";
pub const DISPLAY_NAME_CANARY: &str = "CANARY-display-name-93ab";
pub const ORGANIZATION_CANARY: &str = "CANARY-organization-d07f";
const IDENTITY_CANARIES: [(&str, &str); 3] = [
    ("emailAddress", EMAIL_CANARY),
    ("displayName", DISPLAY_NAME_CANARY),
    ("organizationName", ORGANIZATION_CANARY),
];

const EMAIL_PARAGRAPH: [&str; 2] = ["# userEmail", "user's email address"];

#[derive(Clone, Copy, Debug)]
pub enum Identity {
    Planted,
    Blanked,
    Absent,
}

fn planted_cli_state(identity: Identity) -> Value {
    let mut root = json!({
        "numStartups": 3,
        "userID": "contract-user-id-0000",
        "hasCompletedOnboarding": true,
    });
    if !matches!(identity, Identity::Absent) {
        let mut profile = json!({
            "accountUuid": "00000000-0000-4000-8000-00000000c0de",
            "organizationUuid": "00000000-0000-4000-8000-0000000000a1",
            "profileFetchedAt": 1_762_000_000_000i64,
        });
        for (field, canary) in IDENTITY_CANARIES {
            profile[field] = json!(match identity {
                Identity::Blanked => "",
                _ => canary,
            });
        }
        root["oauthAccount"] = profile;
    }
    root
}

struct IdentityTurn {
    sent: Vec<&'static str>,
    paragraph: bool,
    egress: Vec<String>,
    profile_routes: Vec<String>,
    before: Value,
    after: Value,
}

impl IdentityTurn {
    fn profile_unchanged(&self) -> bool {
        self.before.get("oauthAccount") == self.after.get("oauthAccount")
    }
}

fn identity_turn(
    c: Check,
    env: &ContractEnv,
    identity: Identity,
    prepare: impl FnOnce(&Path) -> Result<(), String>,
) -> Result<IdentityTurn, CaseFailure> {
    let file = env.config.join(".claude.json");
    let planted = serde_json::to_string_pretty(&planted_cli_state(identity)).unwrap();
    c.setup(std::fs::write(&file, &planted), "planting .claude.json")?;
    c.setup(prepare(&env.config), "preparing the home for launch")?;
    let read = |what| {
        c.setup(
            std::fs::read_to_string(&file)
                .map_err(|e| e.to_string())
                .and_then(|raw| serde_json::from_str::<Value>(&raw).map_err(|e| e.to_string())),
            what,
        )
    };
    let before = read("reading the prepared .claude.json")?;
    env.fake.queue([Mode::Text]);
    let mut session = launch(c, env, Launch::new())?;
    session.ok_turn(c, "Say hello.")?;
    session.drain(Duration::from_secs(14));
    session.close();
    let after = read("reading .claude.json after the turn")?;
    let bodies: Vec<String> = env
        .fake
        .inference()
        .iter()
        .map(|served| served.body.to_string())
        .collect();
    Ok(IdentityTurn {
        sent: IDENTITY_CANARIES
            .iter()
            .filter(|(_, canary)| env.fake.sent_to_the_model(canary))
            .map(|(field, _)| *field)
            .collect(),
        paragraph: bodies
            .iter()
            .any(|body| EMAIL_PARAGRAPH.iter().any(|words| body.contains(words))),
        egress: env.fake.egress(),
        profile_routes: env
            .fake
            .served()
            .iter()
            .filter(|served| !served.is_inference())
            .map(|served| format!("{} {}", served.method, served.target))
            .filter(|route| {
                let route = route.to_ascii_lowercase();
                ["oauth", "profile", "account"]
                    .iter()
                    .any(|word| route.contains(word))
            })
            .collect(),
        before,
        after,
    })
}

pub fn account_identity_probe(env: &ContractEnv, identity: Identity) -> CaseResult {
    let c = Check("account_identity_probe");
    let turn = identity_turn(c, env, identity, |_| Ok(()))?;
    let sent = &turn.sent;
    match identity {
        Identity::Planted => {
            c.that(sent == &["emailAddress"] && turn.paragraph, || {
                format!(
                    "planted: the CLI sent {sent:?} (paragraph: {}), not the email paragraph alone",
                    turn.paragraph
                )
            })?;
        }
        Identity::Blanked | Identity::Absent => {
            c.that(sent.is_empty() && !turn.paragraph, || {
                format!(
                    "{identity:?}: the CLI sent {sent:?} (paragraph: {})",
                    turn.paragraph
                )
            })?;
        }
    }
    c.that(
        turn.egress.is_empty() && turn.profile_routes.is_empty(),
        || {
            format!(
                "{identity:?}: the CLI reached for a profile: egress {:?}, routes {:?}",
                turn.egress, turn.profile_routes
            )
        },
    )?;
    c.that(turn.profile_unchanged(), || {
        format!(
            "{identity:?}: the CLI rewrote oauthAccount from {} to {}",
            turn.before["oauthAccount"], turn.after["oauthAccount"]
        )
    })
}

pub fn account_email_never_reaches_the_model(env: &ContractEnv, prepare: bool) -> CaseResult {
    let c = Check("account_email_never_reaches_the_model");
    let turn = identity_turn(c, env, Identity::Planted, |home| {
        if prepare {
            cairn_models::claude::home::strip_account_identity(home)?;
        }
        Ok(())
    })?;
    let sent = &turn.sent;
    c.that(sent.is_empty() && !turn.paragraph, || {
        format!(
            "the model was sent the account's {sent:?} (email paragraph: {})",
            turn.paragraph
        )
    })?;
    let profile = &turn.after["oauthAccount"];
    c.that(profile.get("emailAddress").is_none(), || {
        format!("the CLI wrote the email back into its home: {profile}")
    })
}

pub fn interrupt_context_probe(env: &ContractEnv, consumed: bool, cold: bool) -> CaseResult {
    interrupt_context_case(env, consumed, cold, MCP_TOOL_TEXT, false)
}

const WAIT_MARKER: &str = "Wait suspended; the same run call will resume when its condition fires.";
const BATCH_MARKER: &str = "Run handed off to durable suspend; still running. The same call resumes with this batch's completed result.";
// WHY: captured from the pinned CLI's tool-result text for an interrupted call; re-capture on a pin bump.
const CLI_INTERRUPTED_TOOL_CONTEXT: &str = "The user doesn't want to proceed with this tool use. The tool use was rejected (eg. if it was a file edit, the new_string was NOT written to the file). STOP what you are doing and wait for the user to tell you how to proceed. Correction to the text above: this call was stopped while running, not refused before it ran. It may have run in part or in full, and its changes may have been written. No permission prompt was involved. Work it started elsewhere (a remote command, a background process) may still be running, so check before starting the same work again. The instruction to stop and wait still stands.";

pub fn interrupt_context_durable_markers() -> CaseResult {
    let c = Check("interrupt_context_probe");
    for (source, name, expected) in [
        (
            include_str!("../../../cairn-mcp/src/handlers/owned_wait.rs"),
            "WAIT_SUSPENDED_MARKER",
            WAIT_MARKER,
        ),
        (
            include_str!("../../../cairn-core/src/runs/batches/settlement.rs"),
            "RUN_BATCH_SUSPENDED_MARKER",
            BATCH_MARKER,
        ),
    ] {
        let declaration = format!("const {name}: &str =");
        let actual = source
            .split_once(&declaration)
            .and_then(|(_, rest)| rest.split('"').nth(1));
        c.that(actual == Some(expected), || {
            format!("fixture {name} drifted from host marker: {actual:?}")
        })?;
    }
    for marker in [WAIT_MARKER, BATCH_MARKER] {
        for consumed in [false, true] {
            for cold in [false, true] {
                let env = Check("interrupt_context_probe")
                    .setup(ContractEnv::new(), "creating isolated case")?;
                interrupt_context_case(&env, consumed, cold, marker, true)?;
            }
        }
    }
    Ok(())
}

fn interrupt_context_case(
    env: &ContractEnv,
    consumed: bool,
    cold: bool,
    marker: &'static str,
    durable: bool,
) -> CaseResult {
    let c = Check("interrupt_context_probe");
    let gate = env.mcp.hold_next_response(marker);
    env.fake.queue([
        Mode::Tool {
            name: "mcp__cairn__run",
            args: if marker == BATCH_MARKER {
                r#"{"commands":[{"command":"contract-long-running-command"}]}"#
            } else {
                r#"{"commands":[{"waitFor":{"duration":"3m"}}]}"#
            },
        },
        Mode::Slow,
    ]);
    let mut session = launch(c, env, Launch::new())?;
    c.ok(session.turn("Run the host wait."), "starting the wait")?;
    c.ok(
        gate.wait(),
        "waiting for the MCP call to reach the response barrier",
    )?;
    wait_for_tool_message_stop(c, &mut session)?;
    if consumed {
        gate.release();
        c.some(
            session.until(Duration::from_secs(60), |frame| {
                frame.kind() == "user" && frame.raw.to_string().contains(marker)
            }),
            "CLI tool-result emission proving the MCP response was consumed",
        )?;
    }
    c.ok(
        session.control.interrupt(if durable {
            cairn_models::interface::session::InterruptCause::DurablePark
        } else {
            cairn_models::interface::session::InterruptCause::OperatorStop
        }),
        "interrupting the real CLI",
    )?;
    acknowledgement(c, &mut session, "interrupt")?;
    let terminal = session.result(c)?;
    gate.release();
    eprintln!(
        "interrupt-context consumed={consumed} cold={cold} durable={durable} marker={marker:?} terminal={}",
        terminal.raw["terminal_reason"]
    );
    if cold {
        let id = session.session_id.clone();
        session.close();
        session = launch(c, env, Launch::new().resume(&id))?;
    }
    env.fake.replace_queue([Mode::Text]);
    session.ok_turn(c, "Continue after the host interruption.")?;
    let requests = env.fake.inference();
    let next = c.some(requests.last(), "the subsequent Messages request")?;
    let blocks: Vec<Value> = next
        .tool_results()
        .into_iter()
        .filter(|block| block["tool_use_id"] == TOOL_USE_ID)
        .collect();
    eprintln!(
        "interrupt-context consumed={consumed} cold={cold} tool_results={}",
        json!(blocks)
    );
    c.that(blocks.len() == 1, || {
        format!("expected exactly one result: {blocks:?}")
    })?;
    let expected = if consumed {
        json!({"type":"tool_result", "tool_use_id":TOOL_USE_ID,
            "content":[{"type":"text", "text":marker}]})
    } else {
        json!({"type":"tool_result", "tool_use_id":TOOL_USE_ID,
            "content":CLI_INTERRUPTED_TOOL_CONTEXT, "is_error":true})
    };
    c.that(blocks[0] == expected, || {
        format!(
            "unexpected exact model context: {} (expected {expected})",
            blocks[0]
        )
    })?;
    c.that(
        terminal.raw["subtype"] == "error_during_execution" && terminal.raw["is_error"] == true,
        || {
            format!(
                "the interrupted turn did not end as an interruption: {}",
                terminal.raw
            )
        },
    )?;
    // WHY: CLI 2.1.336 labels an interrupted held tool call aborted_tools or aborted_streaming; both occur.
    let reason = &terminal.raw["terminal_reason"];
    c.that(
        if consumed {
            reason == "aborted_streaming"
        } else {
            reason == "aborted_tools" || reason == "aborted_streaming"
        },
        || format!("unexpected terminal: {}", terminal.raw),
    )?;
    c.that(env.fake.egress().is_empty(), || {
        format!("unexpected egress: {:?}", env.fake.egress())
    })
}

fn wait_for_tool_message_stop(c: Check, session: &mut Session) -> CaseResult {
    let stopped = |frame: &crate::env::Frame| {
        frame.kind() == "stream_event" && frame.raw["event"]["type"] == "message_stop"
    };
    if !session.frames.iter().any(stopped) {
        c.some(
            session.until(Duration::from_secs(60), stopped),
            "CLI message-stop emission before interrupting held tools",
        )?;
    }
    Ok(())
}

pub fn interrupt_context_mixed_siblings() -> CaseResult {
    let c = Check("interrupt_context_mixed_siblings");
    for cold in [false, true] {
        let env = c.setup(ContractEnv::new(), "creating sibling case")?;
        let gate = env.mcp.hold_next_response(WAIT_MARKER);
        env.fake.queue([Mode::SiblingTools]);
        let mut session = launch(c, &env, Launch::new())?;
        c.ok(
            session.turn("Read and wait concurrently."),
            "starting siblings",
        )?;
        c.ok(gate.wait(), "pending run sibling reaching barrier")?;
        c.some(
            session.until(Duration::from_secs(60), |frame| {
                frame.kind() == "user" && frame.raw.to_string().contains(MCP_TOOL_TEXT)
            }),
            "read sibling consumed before interruption",
        )?;
        wait_for_tool_message_stop(c, &mut session)?;
        c.ok(
            session
                .control
                .interrupt(cairn_models::interface::session::InterruptCause::DurablePark),
            "parking with a pending sibling",
        )?;
        acknowledgement(c, &mut session, "interrupt")?;
        session.result(c)?;
        gate.release();
        if cold {
            let id = session.session_id.clone();
            session.close();
            session = launch(c, &env, Launch::new().resume(&id))?;
        }
        session.ok_turn(c, "Continue after parking.")?;
        let requests = env.fake.inference();
        let next = c.some(requests.last(), "subsequent sibling context")?;
        let blocks = next.tool_results();
        eprintln!(
            "interrupt-context mixed-siblings cold={cold} tool_results={}",
            json!(blocks)
        );
        let read = blocks
            .iter()
            .find(|block| block["tool_use_id"] == "toolu_sibling_read");
        let run = blocks
            .iter()
            .find(|block| block["tool_use_id"] == TOOL_USE_ID);
        c.that(
            read == Some(
                &json!({"type":"tool_result", "tool_use_id":"toolu_sibling_read",
            "content":[{"type":"text", "text":MCP_TOOL_TEXT}]}),
            ),
            || format!("read context: {read:?}"),
        )?;
        c.that(
            run == Some(&json!({"type":"tool_result", "tool_use_id":TOOL_USE_ID,
            "content":CLI_INTERRUPTED_TOOL_CONTEXT, "is_error":true})),
            || format!("run context: {run:?}"),
        )?;
        c.that(blocks.len() == 2 && env.fake.egress().is_empty(), || {
            format!("blocks={blocks:?}, egress={:?}", env.fake.egress())
        })?;
    }
    Ok(())
}

const SYNTHETIC_MODEL: &str = "claude-opus-5-5";
pub const NON_USER_PREFIX: &str = "[MESSAGE FROM NON-USER SOURCE - NOT USER INPUT]\n";
const FOLDED_USER_LEAD: &str = "The user sent a new message while you were working:\n";
const SYNTHETIC_CANARY: &str = "SYNTHETIC-canary-7e21";
// WHY: the CLI reports nothing when it reads a stdin line, so this settle alone decides whether
// the line folds into the held turn, the path a real tool call meets.
const MID_TURN_SETTLE: Duration = Duration::from_secs(1);
const RUN_WAIT: &str = r#"{"commands":[{"waitFor":{"duration":"3m"}}]}"#;

fn synthetic_session(
    c: Check,
    env: &ContractEnv,
    mid_turn: bool,
) -> Result<(Session, Option<crate::fake_messages::McpResponseGate>), CaseFailure> {
    let mut session = launch(c, env, Launch::new().model(SYNTHETIC_MODEL))?;
    if !mid_turn {
        session.ok_turn(c, "Say hello.")?;
        return Ok((session, None));
    }
    let gate = env.mcp.hold_next_response(MCP_TOOL_TEXT);
    env.fake.queue([Mode::Tool {
        name: "mcp__cairn__run",
        args: RUN_WAIT,
    }]);
    c.ok(session.turn("Run the host wait."), "starting the turn")?;
    c.ok(gate.wait(), "holding the tool call open")?;
    Ok((session, Some(gate)))
}

fn results_until(
    c: Check,
    env: &ContractEnv,
    session: &mut Session,
    count: usize,
    lines: &[&str],
) -> CaseResult {
    loop {
        let seen = session
            .frames
            .iter()
            .filter(|frame| frame.kind() == "result")
            .count();
        if seen >= count {
            return Ok(());
        }
        if session
            .until(crate::env::TURN, |frame| frame.kind() == "result")
            .is_none()
        {
            return Err(c.fail(format!(
                "waited {:?} for result {} of {count} (turn index {seen}); none came\n{}\n{}",
                crate::env::TURN,
                seen + 1,
                served_lines(env, lines),
                session.report()
            )));
        }
    }
}

fn served_lines(env: &ContractEnv, lines: &[&str]) -> String {
    let mut out = String::from("Messages requests served:");
    for (index, served) in env.fake.inference().iter().enumerate() {
        let (history, added) = request_split(&served.body);
        let turn = if continues_tool_call(added) {
            "continues the tool-call turn"
        } else {
            "opens a new turn"
        };
        let added = Value::Array(added.to_vec()).to_string();
        let history = Value::Array(history.to_vec()).to_string();
        let carried = |text: &str| -> Vec<&str> {
            lines
                .iter()
                .copied()
                .filter(|line| text.contains(line))
                .collect()
        };
        out.push_str(&format!(
            "\n[{index}] {turn}; adds {:?}; history holds {:?}\n    added: {added}",
            carried(&added),
            carried(&history),
        ));
    }
    out
}

fn request_split(body: &Value) -> (&[Value], &[Value]) {
    let messages = body["messages"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let split = messages
        .iter()
        .rposition(|message| message["role"] == "assistant")
        .map_or(0, |at| at + 1);
    messages.split_at(split)
}

fn continues_tool_call(added: &[Value]) -> bool {
    added
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .any(|block| block["type"] == "tool_result")
}

fn texts(messages: &[Value]) -> Vec<(&str, &str)> {
    let mut out = Vec::new();
    for message in messages {
        let role = message["role"].as_str().unwrap_or_default();
        match &message["content"] {
            Value::String(text) => out.push((role, text.as_str())),
            Value::Array(blocks) => out.extend(
                blocks
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .filter_map(|block| block["text"].as_str())
                    .map(|text| (role, text)),
            ),
            _ => {}
        }
    }
    out
}

fn last_user_text(body: &Value) -> Option<String> {
    let last = body["messages"].as_array()?.last()?;
    if last["role"] != "user" {
        return None;
    }
    match &last["content"] {
        Value::String(text) => Some(text.clone()),
        Value::Array(blocks) => match blocks.as_slice() {
            [block] if block["type"] == "text" => block["text"].as_str().map(str::to_string),
            _ => None,
        },
        _ => None,
    }
}

#[derive(Clone, Copy, Debug)]
enum Delivery {
    BetweenTurns,
    MidTurn,
    ColdOpening,
}

#[derive(Debug)]
enum Delivered {
    Turn(Value),
    Folded(Vec<Value>),
}

fn synthetic_delivery(
    c: Check,
    delivery: Delivery,
    author: cairn_models::interface::session::InputAuthor,
) -> Result<Delivered, CaseFailure> {
    let env = c.setup(ContractEnv::new(), "creating an isolated case")?;
    if let Delivery::ColdOpening = delivery {
        let (first, _) = synthetic_session(c, &env, false)?;
        let id = first.session_id.clone();
        first.close();
        let mut resumed = launch(c, &env, Launch::new().model(SYNTHETIC_MODEL).resume(&id))?;
        c.ok(
            resumed.open_as(SYNTHETIC_CANARY, author),
            "opening the resumed session with the canary",
        )?;
        resumed.result(c)?;
    } else {
        let mid_turn = matches!(delivery, Delivery::MidTurn);
        let (mut session, gate) = synthetic_session(c, &env, mid_turn)?;
        c.ok(
            session.send_as(SYNTHETIC_CANARY, author),
            "sending the canary through ClaudeControl",
        )?;
        if mid_turn {
            std::thread::sleep(MID_TURN_SETTLE);
            drop(gate);
            // WHY: the CLI serves the continuation request before the turn's result, so a folded canary is already in it.
            results_until(c, &env, &mut session, 1, &[SYNTHETIC_CANARY])?;
            let folded = env.fake.inference().into_iter().find_map(|served| {
                let (_, added) = request_split(&served.body);
                (continues_tool_call(added)
                    && Value::Array(added.to_vec())
                        .to_string()
                        .contains(SYNTHETIC_CANARY))
                .then(|| added.to_vec())
            });
            if let Some(added) = folded {
                return Ok(Delivered::Folded(added));
            }
        }
        results_until(c, &env, &mut session, 2, &[SYNTHETIC_CANARY])?;
    }
    let request = env
        .fake
        .inference()
        .into_iter()
        .find(|served| served.body.to_string().contains(SYNTHETIC_CANARY));
    let mut body = c
        .some(request, "a Messages request carrying the canary")?
        .body;
    body["metadata"] = Value::Null;
    for message in body["messages"].as_array_mut().into_iter().flatten() {
        if message["role"] == "system" {
            message["content"] = Value::Null;
        }
    }
    Ok(Delivered::Turn(body))
}

fn json_diff(path: &str, a: &Value, b: &Value, out: &mut Vec<String>) {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            for key in x.keys().chain(y.keys().filter(|key| !x.contains_key(*key))) {
                json_diff(
                    &format!("{path}.{key}"),
                    x.get(key).unwrap_or(&Value::Null),
                    y.get(key).unwrap_or(&Value::Null),
                    out,
                );
            }
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            for (index, (p, q)) in x.iter().zip(y).enumerate() {
                json_diff(&format!("{path}[{index}]"), p, q, out);
            }
        }
        _ if a != b => out.push(path.to_string()),
        _ => {}
    }
}

pub fn synthetic_input_attribution() -> CaseResult {
    use cairn_models::interface::session::InputAuthor;
    let c = Check("synthetic_input_attribution");
    let canary = |prefix: &str| format!("{prefix}{SYNTHETIC_CANARY}");
    for delivery in [
        Delivery::BetweenTurns,
        Delivery::MidTurn,
        Delivery::ColdOpening,
    ] {
        let plain = synthetic_delivery(c, delivery, InputAuthor::Operator)?;
        let marked = synthetic_delivery(c, delivery, InputAuthor::Cairn)?;
        match &plain {
            Delivered::Turn(body) => c.that(
                last_user_text(body).as_deref() == Some(SYNTHETIC_CANARY),
                || format!("{delivery:?}: the operator's message reached the model as {body}"),
            )?,
            Delivered::Folded(added) => {
                let texts = texts(added);
                c.that(
                    texts.iter().any(|(role, text)| {
                        *role == "user" && text.starts_with(&canary(FOLDED_USER_LEAD))
                    }) && !texts.iter().any(|(_, text)| text.contains(NON_USER_PREFIX)),
                    || format!("{delivery:?}: the operator's folded message reached the model as {added:?}"),
                )?
            }
        }
        match &marked {
            Delivered::Turn(body) => c.that(
                last_user_text(body) == Some(canary(NON_USER_PREFIX)),
                || format!("{delivery:?}: the synthetic message reached the model as {body}"),
            )?,
            Delivered::Folded(added) => {
                let texts = texts(added);
                c.that(
                    texts.iter().any(|(_, text)| *text == canary(NON_USER_PREFIX))
                        && !texts.iter().any(|(_, text)| text.contains(FOLDED_USER_LEAD)),
                    || format!("{delivery:?}: the synthetic folded message reached the model as {added:?}"),
                )?
            }
        }
        if let (Delivered::Turn(plain), Delivered::Turn(marked)) = (&plain, &marked) {
            let mut diff = Vec::new();
            json_diff("", plain, marked, &mut diff);
            c.that(diff.len() == 1, || {
                format!("{delivery:?}: marking changed more than the text: {diff:?}")
            })?;
        }
    }
    Ok(())
}

pub fn mixed_author_lines_run_as_separate_turns() -> CaseResult {
    use cairn_models::interface::session::InputAuthor;
    let c = Check("mixed_author_lines_run_as_separate_turns");
    let parts = [
        ("SPLIT-first-4a", InputAuthor::Cairn),
        ("SPLIT-second-4b", InputAuthor::Operator),
        ("SPLIT-third-4c", InputAuthor::Cairn),
    ];
    let env = c.setup(ContractEnv::new(), "creating an isolated case")?;
    let (mut session, gate) = synthetic_session(c, &env, false)?;
    for (text, author) in parts {
        c.ok(session.send_as(text, author), "sending one line")?;
    }
    drop(gate);
    let lines: Vec<&str> = parts.iter().map(|(text, _)| *text).collect();
    results_until(c, &env, &mut session, 1 + parts.len(), &lines)?;
    let delivered: Vec<Option<String>> = env
        .fake
        .inference()
        .iter()
        .map(|served| last_user_text(&served.body))
        .filter(|text| {
            text.as_deref()
                .is_some_and(|text| parts.iter().any(|(part, _)| text.ends_with(part)))
        })
        .collect();
    let expected: Vec<Option<String>> = parts
        .iter()
        .map(|(text, author)| {
            Some(match author {
                InputAuthor::Operator => text.to_string(),
                InputAuthor::Cairn => format!("{NON_USER_PREFIX}{text}"),
            })
        })
        .collect();
    c.that(delivered == expected, || {
        format!(
            "each line in its own request, in order, expected {expected:?}, got {delivered:?}\n{}",
            session.report()
        )
    })?;
    Ok(())
}

pub fn replacement_exclusion(env: &ContractEnv, omit_checkpoint: bool) -> CaseResult {
    let c = Check("replacement_exclusion");
    env.fake.queue([
        Mode::Reply("ANSWER_KEEP_A"),
        Mode::Reply("ANSWER_DROP_B"),
        Mode::Reply("ANSWER_CORRECTED_C"),
        Mode::Reply("ANSWER_D"),
    ]);
    let mut first = launch(c, env, Launch::new())?;
    let id = first.session_id.clone();
    first.ok_turn(c, "KEEP_CANARY_A")?;
    let checkpoint = c.some(
        first
            .frames
            .iter()
            .rev()
            .find(|f| f.raw["type"] == "assistant")
            .and_then(|f| f.raw["uuid"].as_str())
            .map(str::to_owned),
        "retained assistant top-level UUID",
    )?;
    first.ok_turn(c, "DROP_CANARY_B")?;
    first.close();
    c.that(
        last_request_holds(env, "DROP_CANARY_B") && last_request_holds(env, "ANSWER_KEEP_A"),
        || "B was never delivered with retained history".to_string(),
    )?;
    let mut spec = Launch::new().resume(&id);
    spec.hook_settings = Some("{}".to_string());
    if !omit_checkpoint {
        let rewind = c.ok(
            serde_json::from_value(json!({
                "provider": "claude", "conversationId": id, "resumeAt": checkpoint
            })),
            "decoding recorded native rewind",
        )?;
        spec.start = cairn_models::interface::session::SessionStart::Rewind {
            session_id: id.clone(),
            rewind,
        };
    }
    let calls_before = env.mcp.calls().len();
    let mut corrected = launch(c, env, spec)?;
    {
        corrected.drain(Duration::from_secs(10));
        c.that(corrected.alive(), || {
            format!("held process exited: {}", corrected.report())
        })?;
        c.that(env.fake.inference().len() == 2, || {
            "held process dispatched inference before corrected input".to_string()
        })?;
        c.that(
            !corrected.frames.iter().any(|frame| frame.init().is_some()),
            || "held process emitted system/init before first input".to_string(),
        )?;
        let calls = env.mcp.calls();
        c.that(
            calls[calls_before..]
                .iter()
                .any(|(method, bearer)| method == "tools/list" && bearer == MCP_BEARER),
            || format!("held process did not list tools before first input: {calls:?}"),
        )?;
    }
    corrected.ok_turn(c, "CORRECTED_CANARY_C")?;
    c.that(
        init_of(c, &corrected)?.1.session_id.as_deref() == Some(&id),
        || "rewind changed native identity".to_string(),
    )?;
    corrected.close();
    let mut restarted = launch(c, env, Launch::new().resume(&id))?;
    restarted.ok_turn(c, "RESTART_CANARY_D")?;
    c.that(
        init_of(c, &restarted)?.1.session_id.as_deref() == Some(&id),
        || "ordinary resume changed native identity".to_string(),
    )?;
    restarted.close();
    let requests = env.fake.inference();
    c.that(requests.len() == 4, || {
        format!("expected four inference requests, got {}", requests.len())
    })?;
    for request in &requests[2..] {
        let body = request.body.to_string();
        c.that(
            ["KEEP_CANARY_A", "ANSWER_KEEP_A", "CORRECTED_CANARY_C"]
                .iter()
                .all(|v| body.contains(v))
                && !body.contains("DROP_CANARY_B")
                && !body.contains("ANSWER_DROP_B")
                && body.matches("CORRECTED_CANARY_C").count() == 1,
            || format!("replacement input exclusion failed: {body}"),
        )?;
    }
    c.that(
        requests[3].body.to_string().contains("RESTART_CANARY_D")
            && requests[3].body.to_string().contains("ANSWER_CORRECTED_C"),
        || "ordinary resume lost corrected exchange".to_string(),
    )?;
    c.that(env.fake.egress().is_empty(), || {
        format!("unexpected egress: {:?}", env.fake.egress())
    })
}
