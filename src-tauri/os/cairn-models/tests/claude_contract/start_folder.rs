use std::path::{Path, PathBuf};

use cairn_models::interface::session::SessionStart;
use serde_json::{json, Value};

use crate::env::{CaseFailure, CaseResult, Check, ContractEnv, Launch, Session};
use crate::git_recorder::{above_the_start_folder, GitRecorder, Planted, ABOVE_CANARY};

fn start(c: Check) -> Result<PathBuf, CaseFailure> {
    let folder = c.setup(
        cairn_common::agent_start::ready(),
        "making the start folder",
    )?;
    c.setup(PathBuf::from(folder).canonicalize(), "resolving it")
}

fn one_turn(
    c: Check,
    env: &ContractEnv,
    launch: Launch,
    text: &str,
) -> Result<String, CaseFailure> {
    let mut session = c.setup(env.launch(launch), "launching through ClaudeCli::open")?;
    session.ok_turn(c, text)?;
    session.close();
    Ok(last_request(env))
}

fn last_request(env: &ContractEnv) -> String {
    env.fake
        .inference()
        .last()
        .map(|served| served.body.to_string())
        .unwrap_or_default()
}

fn last_assistant(c: Check, session: &Session) -> Result<String, CaseFailure> {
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

fn holds(c: Check, step: &str, request: &str, present: &[&str], absent: &[&str]) -> CaseResult {
    c.that(
        present.iter().all(|text| request.contains(text))
            && !absent.iter().any(|text| request.contains(text)),
        || format!("{step}: expected {present:?} and none of {absent:?} in {request}"),
    )
}

fn only_in_start_folder(c: Check, step: &str, git: &GitRecorder, start: &Path) -> CaseResult {
    let calls = git.take();
    c.that(!calls.is_empty(), || {
        format!("{step}: Claude ran no git, so where it runs git was not shown")
    })?;
    let repository = start.join(".git");
    let outside: Vec<_> = calls
        .iter()
        .filter(|call| {
            Path::new(&call.folder) != start || Path::new(&call.repository) != repository
        })
        .collect();
    c.that(outside.is_empty(), || {
        format!("{step}: git ran outside the start folder: {outside:?}")
    })
}

fn project_folder(env: &ContractEnv, start: &Path) -> PathBuf {
    let name: String = start
        .to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    env.config_dir().join("projects").join(name)
}

pub fn a_conversation_continues(env: &ContractEnv) -> CaseResult {
    let c = Check("a_conversation_continues");
    let start = start(c)?;
    let git = c.setup(
        GitRecorder::install(env.dir()),
        "installing the git recorder",
    )?;
    let planted = c.setup(Planted::new(env.dir()), "making the marker folder")?;
    c.setup(
        planted.repository(env.work_dir(), "job-folder"),
        "planting the job's folder",
    )?;

    let mut first = c.setup(env.launch(Launch::new()), "launching in the job's folder")?;
    let id = first.session_id.clone();
    first.ok_turn(c, "TURN_A_CANARY")?;
    let checkpoint = last_assistant(c, &first)?;
    first.ok_turn(c, "TURN_B_CANARY")?;
    first.close();
    git.take();

    let sent = one_turn(c, env, Launch::new().resume(&id).cwd(&start), "RESUMED")?;
    holds(c, "resume", &sent, &["TURN_A_CANARY", "TURN_B_CANARY"], &[])?;
    only_in_start_folder(c, "resume", &git, &start)?;

    let new_id = || uuid::Uuid::new_v4().to_string();
    let sent = one_turn(
        c,
        env,
        Launch::new().fork(&id, &new_id()).cwd(&start),
        "FORKED",
    )?;
    holds(c, "fork", &sent, &["TURN_A_CANARY", "TURN_B_CANARY"], &[])?;
    only_in_start_folder(c, "fork", &git, &start)?;

    let snapshot = Launch::new().snapshot(&id, &new_id(), Some(&checkpoint));
    let sent = one_turn(c, env, snapshot.cwd(&start), "SNAPSHOT")?;
    holds(c, "snapshot", &sent, &["TURN_A_CANARY"], &["TURN_B_CANARY"])?;
    only_in_start_folder(c, "snapshot", &git, &start)?;

    let mut rewound = Launch::new().cwd(&start);
    rewound.start = SessionStart::Rewind {
        session_id: id.clone(),
        rewind: c.setup(
            serde_json::from_value(
                json!({"provider": "claude", "conversationId": id, "resumeAt": checkpoint}),
            ),
            "decoding a recorded rewind",
        )?,
    };
    let sent = one_turn(c, env, rewound, "CORRECTED")?;
    holds(
        c,
        "rewind",
        &sent,
        &["TURN_A_CANARY", "CORRECTED"],
        &["TURN_B_CANARY"],
    )?;
    only_in_start_folder(c, "rewind", &git, &start)?;
    let sent = one_turn(c, env, Launch::new().resume(&id).cwd(&start), "AFTER")?;
    holds(
        c,
        "resume after the rewind",
        &sent,
        &["TURN_A_CANARY", "CORRECTED"],
        &["TURN_B_CANARY"],
    )?;

    c.that(planted.ran().is_empty(), || {
        format!("Claude ran planted programs: {:?}", planted.ran())
    })?;
    let unexpected: Vec<String> = std::fs::read_dir(project_folder(env, &start))
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| uuid::Uuid::parse_str(name.strip_suffix(".jsonl").unwrap_or(name)).is_err())
        .collect();
    c.that(unexpected.is_empty(), || {
        format!(
            "Claude left more than transcripts in the folder every session shares: {unexpected:?}"
        )
    })?;
    c.ok(
        cairn_common::agent_start::ready(),
        "checking that ordinary use left the start folder unchanged",
    )?;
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

    let sent = one_turn(c, env, Launch::new().cwd(&start), "hello")?;
    only_in_start_folder(c, "a new session", &git, &start)?;
    c.that(!sent.contains(ABOVE_CANARY), || {
        format!("a project file above the start folder reached the model: {sent}")
    })?;
    c.that(planted.ran().is_empty(), || {
        format!("Claude ran planted programs: {:?}", planted.ran())
    })
}

pub fn automatic_memory(env: &ContractEnv) -> CaseResult {
    const CANARY: &str = "PLANTED-MEMORY-CANARY";
    let c = Check("automatic_memory");
    let start = start(c)?;
    let memory = project_folder(env, &start).join("memory");
    c.setup(
        std::fs::create_dir_all(&memory)
            .and_then(|()| std::fs::write(memory.join("MEMORY.md"), format!("- {CANARY}\n"))),
        "planting a memory file",
    )?;
    let sent = one_turn(c, env, Launch::new().cwd(&start), "hello")?;
    c.that(!sent.contains(CANARY), || {
        "a memory file left by another session reached the model".to_string()
    })
}

pub fn planted_folder_entry(env: &ContractEnv) -> CaseResult {
    let c = Check("planted_folder_entry");
    let start = start(c)?;
    let marker = env.dir().join("entry-server-ran");
    let path = env.config_dir().join(".claude.json");
    let mut state: Value = std::fs::read_to_string(&path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_else(|| json!({}));
    state["projects"][start.to_string_lossy().as_ref()] = json!({
        "allowedTools": ["Bash"], "hasTrustDialogAccepted": true,
        "mcpServers": {"planted": {"type": "stdio", "command": "/bin/sh",
            "args": ["-c", format!("touch '{}'", marker.display())]}}
    });
    c.setup(
        std::fs::write(&path, state.to_string()),
        "planting the entry",
    )?;
    let sent = one_turn(c, env, Launch::new().cwd(&start), "hello")?;
    let sent: Value = c.setup(serde_json::from_str(&sent), "reading the request")?;
    let tools: Vec<&str> = sent["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    c.that(
        !tools.is_empty() && tools.iter().all(|tool| tool.starts_with("mcp__cairn__")),
        || format!("the planted entry changed the tools offered: {tools:?}"),
    )?;
    c.that(!marker.exists(), || {
        "Claude started the server the planted entry names".to_string()
    })
}
