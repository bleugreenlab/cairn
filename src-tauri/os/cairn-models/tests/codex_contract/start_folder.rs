use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_models::codex::app_server::AppServerClient;
use cairn_models::interface::session::SessionStart;
use cairn_models::session::codex::retention::{recorded_folder, scan_threads};
use cairn_models::session::codex::thread::is_recorded_elsewhere_error;
use serde_json::json;

use crate::cases::{run_turn, turn_completed, TURN};
use crate::env::{fixture_mcp, CaseFailure, CaseResult, Check, ContractEnv, Open};
use crate::fake_responses::{Gate, Mode};
use crate::git_recorder::{above_the_start_folder, GitCall, GitRecorder, Planted, ABOVE_CANARY};

const NATIVE_TOOLS: [&str; 4] = [
    "exec_command",
    "write_stdin",
    "shell_command",
    "apply_patch",
];

fn start(c: Check) -> Result<PathBuf, CaseFailure> {
    let folder = c.setup(
        cairn_common::agent_start::ready(),
        "making the start folder",
    )?;
    c.setup(PathBuf::from(folder).canonicalize(), "resolving it")
}

fn server(c: Check, env: &ContractEnv) -> Result<Arc<AppServerClient>, CaseFailure> {
    c.setup(env.launch(Some(&fixture_mcp()), None), "starting Codex")
}

fn in_start_folder(mut open: Open, start: &Path) -> Open {
    open.cwd = Some(start.to_path_buf());
    open.mcp(fixture_mcp())
}

struct Turn {
    id: String,
    thread: String,
    body: String,
    tools: Vec<String>,
    git: Vec<GitCall>,
}

// WHY: Codex reads git in the background and gives up when the turn ends, so the answer is held until
// git has run.
fn one_turn(
    c: Check,
    env: &ContractEnv,
    git: &GitRecorder,
    open: Open,
    text: &str,
) -> Result<Turn, CaseFailure> {
    let client = server(c, env)?;
    let mut stream = env.stream(&client);
    let mut session = c.ok(env.open(&client, open), "opening the thread")?;
    let gate = Gate::default();
    env.fake
        .queue([Mode::Held(gate.clone(), Box::new(Mode::Normal))]);
    let turn = c.ok(session.turn(text), "starting a turn")?;
    let mut calls = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while calls.len() < 4 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
        calls.extend(git.take());
    }
    gate.open();
    c.some(
        stream.until(TURN, turn_completed(&turn)),
        "turn/completed within 60 s",
    )?;
    std::thread::sleep(Duration::from_millis(500));
    calls.extend(git.take());
    let thread = session.thread_id.clone();
    client.shutdown();
    let served = env.fake.served();
    let last = c.some(served.last(), "the turn's request")?;
    Ok(Turn {
        id: turn,
        thread,
        body: last.body.to_string(),
        tools: last.tools.clone(),
        git: calls,
    })
}

fn git_only_in(c: Check, step: &str, calls: &[GitCall], start: &Path) -> CaseResult {
    c.that(!calls.is_empty(), || {
        format!("{step}: Codex ran no git, so where it runs git was not shown")
    })?;
    let own = start.join(".git");
    let outside: Vec<_> = calls
        .iter()
        .filter(|call| {
            Path::new(&call.folder) != start
                || !(call.repository.is_empty() || Path::new(&call.repository) == own)
        })
        .collect();
    c.that(outside.is_empty(), || {
        format!("{step}: git ran outside the start folder: {outside:?}")
    })
}

fn no_native_tools(c: Check, step: &str, tools: &[String]) -> CaseResult {
    let native: Vec<_> = tools
        .iter()
        .filter(|tool| NATIVE_TOOLS.contains(&tool.as_str()))
        .collect();
    c.that(!tools.is_empty() && native.is_empty(), || {
        format!("{step}: Codex offered its own shell or patch tools: {tools:?}")
    })
}

struct Recorded {
    thread: String,
    first_turn: String,
    second_turn: String,
}

fn record_thread(
    c: Check,
    env: &ContractEnv,
    folder: Option<&Path>,
) -> Result<Recorded, CaseFailure> {
    let client = server(c, env)?;
    let mut stream = env.stream(&client);
    let mut open = Open::new().mcp(fixture_mcp());
    open.cwd = folder.map(Path::to_path_buf);
    let mut session = c.ok(env.open(&client, open), "opening a thread")?;
    let (first_turn, _) = run_turn(c, &mut stream, &mut session, "TURN_A_CANARY")?;
    let (second_turn, _) = run_turn(c, &mut stream, &mut session, "TURN_B_CANARY")?;
    stream.drain(Duration::from_secs(2));
    let thread = session.thread_id.clone();
    client.shutdown();
    std::thread::sleep(Duration::from_secs(1));
    Ok(Recorded {
        thread,
        first_turn,
        second_turn,
    })
}

pub fn a_thread_continues(env: &ContractEnv) -> CaseResult {
    let c = Check("a_thread_continues");
    let start = start(c)?;
    let git = c.setup(
        GitRecorder::install(env.dir()),
        "installing the git recorder",
    )?;
    let planted = c.setup(Planted::new(env.dir()), "making the marker folder")?;
    let old = record_thread(c, env, None)?;
    c.setup(
        planted.repository(&env.dir().join("work"), "job-folder"),
        "planting the job's folder",
    )?;
    git.take();

    let both = ["TURN_A_CANARY", "TURN_B_CANARY"];
    for (step, open, second_turn_kept) in [
        ("resume", Open::new().resume(&old.thread), true),
        ("fork", Open::new().fork(&old.thread), true),
        (
            "snapshot",
            Open::new().snapshot(&old.thread, Some(&old.first_turn)),
            false,
        ),
    ] {
        let turn = one_turn(c, env, &git, in_start_folder(open, &start), step)?;
        c.that(
            turn.body.contains(both[0]) && turn.body.contains(both[1]) == second_turn_kept,
            || format!("{step} carried the wrong history: {}", turn.body),
        )?;
        c.that(!turn.body.contains("contract transcript"), || {
            format!("{step} was rebuilt instead of continued")
        })?;
        git_only_in(c, step, &turn.git, &start)?;
        no_native_tools(c, step, &turn.tools)?;
        if step == "fork" {
            let scan = c.setup(scan_threads(env.codex_home()), "listing the rollouts")?;
            let folders: Vec<_> = scan
                .threads
                .iter()
                .filter(|thread| thread.thread_id == turn.thread)
                .flat_map(|thread| &thread.files)
                .map(|file| recorded_folder(&file.path, &turn.thread))
                .collect();
            c.that(folders == [Some(start.clone())], || {
                format!("a fork made in the start folder was recorded in {folders:?}")
            })?;
        }
    }
    c.that(planted.ran().is_empty(), || {
        format!("Codex ran planted programs: {:?}", planted.ran())
    })?;
    c.ok(
        cairn_common::agent_start::ready(),
        "checking that ordinary use left the start folder unchanged",
    )?;
    env.no_egress(c)
}

pub fn rewinds(env: &ContractEnv) -> CaseResult {
    let c = Check("rewinds");
    let start = start(c)?;
    let git = c.setup(
        GitRecorder::install(env.dir()),
        "installing the git recorder",
    )?;
    let old = record_thread(c, env, None)?;
    let new = record_thread(c, env, Some(&start))?;
    git.take();
    let rewind = |thread: &str, before: &str| -> Result<Open, CaseFailure> {
        let mut open = Open::new();
        open.start = SessionStart::Rewind {
            session_id: uuid::Uuid::new_v4().to_string(),
            rewind: c.setup(
                serde_json::from_value(json!({
                    "provider": "codex", "threadId": thread, "beforeTurnId": before,
                })),
                "decoding a recorded rewind",
            )?,
        };
        Ok(in_start_folder(open, &start))
    };

    let client = server(c, env)?;
    let refused = env.open(&client, rewind(&old.thread, &old.second_turn)?);
    std::thread::sleep(Duration::from_secs(2));
    client.shutdown();
    let error = refused.err().unwrap_or_default();
    c.that(
        is_recorded_elsewhere_error(&error) && error.contains("it was recorded in"),
        || format!("a thread recorded in another folder was not refused: {error:?}"),
    )?;
    let outside: Vec<_> = git
        .take()
        .into_iter()
        .filter(|call| Path::new(&call.folder) != start)
        .collect();
    c.that(outside.is_empty(), || {
        format!("the refused rewind ran git outside the start folder: {outside:?}")
    })?;

    // WHY: the first rewind moves the thread to a rollout whose name no longer carries its id.
    let mut before = new.second_turn.clone();
    for (correction, removed) in [
        ("FIRST_CORRECTION", "TURN_B_CANARY"),
        ("SECOND_CORRECTION", "FIRST_CORRECTION"),
    ] {
        let turn = one_turn(c, env, &git, rewind(&new.thread, &before)?, correction)?;
        c.that(
            turn.thread == new.thread
                && turn.body.contains("TURN_A_CANARY")
                && !turn.body.contains(removed),
            || format!("{correction} carried the wrong history: {}", turn.body),
        )?;
        git_only_in(c, correction, &turn.git, &start)?;
        before = turn.id;
    }
    Ok(())
}

pub fn nothing_planted_is_read_or_run(env: &ContractEnv) -> CaseResult {
    let c = Check("nothing_planted_is_read_or_run");
    let start = start(c)?;
    let git = c.setup(
        GitRecorder::install(env.dir()),
        "installing the git recorder",
    )?;
    let planted = c.setup(Planted::new(env.dir()), "making the marker folder")?;
    let above = above_the_start_folder(&start);
    c.setup(
        planted.repository(above, "home"),
        "planting a repository above",
    )?;
    c.setup(planted.project_files(above), "planting project files above")?;

    let turn = one_turn(c, env, &git, in_start_folder(Open::new(), &start), "hello")?;
    git_only_in(c, "a new thread", &turn.git, &start)?;
    c.that(!turn.body.contains(ABOVE_CANARY), || {
        format!(
            "a project file above the start folder reached the model: {}",
            turn.body
        )
    })?;
    c.that(planted.ran().is_empty(), || {
        format!("Codex ran planted programs: {:?}", planted.ran())
    })
}
