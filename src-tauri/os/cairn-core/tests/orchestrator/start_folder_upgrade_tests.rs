use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cairn_models::session::local::LocalSessionHost;
use cairn_platform::services::process::RealProcessSpawner;
use serde_json::Value;

use super::launch_env_tests::StandInHost;
use cairn_core::internal::agent_process::orphan::{ProcessEntry, ProcessPresence, ProcessTable};
use cairn_core::internal::orchestrator::models::ModelRuntime;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::queries::restart_resume_tests::{
    resume, seed_node_job, seed_turn, test_orchestrator, BOOT_AT,
};
use cairn_core::runs::queries::RestartResumeSummary;

const WAIT: Duration = Duration::from_secs(60);

const LEFT_RUNNING: &str = r#"pwd -P > "$0.part" && mv "$0.part" "$0.pwd"
while :; do sleep 1; done
"#;

const SUCCESSOR: &str = r#"for pid in $(cat 'DIR/../old-pids'); do
    if kill -0 "$pid" 2>/dev/null; then echo "$pid" >> 'DIR/still-running'; fi
done
pwd -P > 'DIR/pwd'
printf '%s\n' "$@" > 'DIR/args'
while IFS= read -r line; do
    printf '%s\n' "$line" >> 'DIR/input'
    ANSWER
done
"#;

const CODEX_ANSWER: &str = r#"id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
    case "$line" in
        *'"method":"thread/resume"'*) result='{"thread":{"id":"thread-old","historyMode":"paginated"}}' ;;
        *'"method":"thread/goal/get"'*) result='{"goal":null}' ;;
        *'"method":"thread/goal/set"'*) result='{"goal":{"threadId":"thread-old","objective":"I","status":"active","tokenBudget":null,"tokensUsed":0,"timeUsedSeconds":0,"createdAt":1,"updatedAt":1}}' ;;
        *'"method":"turn/start"'*) result='{"turn":{"id":"turn-new"}}' ;;
        *) result='{}' ;;
    esac
    if [ -n "$id" ]; then printf '{"id":%s,"result":%s}\n' "$id" "$result"; fi"#;

fn successor(dir: &Path, answer: &str) -> String {
    std::fs::create_dir_all(dir).unwrap();
    SUCCESSOR
        .replace("DIR", &dir.display().to_string())
        .replace("ANSWER", answer)
}

struct LeftRunning {
    pid: u32,
    start_token: String,
    command: String,
    ended: JoinHandle<std::process::ExitStatus>,
}

// WHY: the host's own table reaches every process on the machine; this one reaches only the two this
// test started.
struct OnlyLeftRunning(Vec<(ProcessEntry, String)>);

impl ProcessTable for OnlyLeftRunning {
    fn list(&self) -> Vec<ProcessEntry> {
        self.0.iter().map(|(entry, _)| entry.clone()).collect()
    }

    fn stop(&self, pid: u32) -> bool {
        self.0
            .iter()
            .find(|((listed, _), _)| *listed == pid)
            .is_some_and(|(_, token)| self.stop_verified(pid, token))
    }

    fn presence(&self, pid: u32, start_token: &str) -> ProcessPresence {
        cairn_common::process_identity::process_presence(pid, start_token)
    }

    fn stop_verified(&self, pid: u32, start_token: &str) -> bool {
        cairn_common::process_identity::signal_verified(pid, start_token, None, libc::SIGTERM)
            .unwrap();
        let deadline = Instant::now() + WAIT;
        while !self.presence(pid, start_token).is_gone() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        true
    }
}

// WHY: the thread stands in for init, which collects an orphan once it is stopped.
fn left_running(program: &Path, args: &[&str], job_folder: &Path) -> LeftRunning {
    std::fs::write(program, LEFT_RUNNING).unwrap();
    let mut child = cairn_common::spawn::command("sh")
        .arg(program)
        .args(args)
        .current_dir(job_folder)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();
    let start_token = cairn_common::process_identity::process_start_token(pid).unwrap();
    let ended = std::thread::spawn(move || child.wait().unwrap());
    let started_in = PathBuf::from(format!("{}.pwd", program.display()));
    let deadline = Instant::now() + WAIT;
    while !started_in.exists() {
        assert!(Instant::now() < deadline, "{program:?} never started");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(folder(&started_in), job_folder.canonicalize().unwrap());
    LeftRunning {
        pid,
        start_token,
        command: format!("{} {}", program.display(), args.join(" ")),
        ended,
    }
}

fn folder(file: &Path) -> PathBuf {
    PathBuf::from(std::fs::read_to_string(file).unwrap().trim_end())
}

async fn input_until(orch: &Orchestrator, dir: &Path, sent: &str) -> String {
    let deadline = Instant::now() + WAIT;
    loop {
        let input = std::fs::read_to_string(dir.join("input")).unwrap_or_default();
        if input.contains(sent) {
            return input;
        }
        if Instant::now() >= deadline {
            let runs = orch
                .db
                .local
                .query_all(
                    "SELECT r.id || ' ' || r.status || ' ' || COALESCE(r.exit_reason, '-') || ' ' ||
                            COALESCE(r.error_message, '-') || ' ' ||
                            COALESCE((SELECT state FROM runtime_admission_requests
                                       WHERE launch_key = 'ordinary:' || r.id), '-') FROM runs r",
                    (),
                    |row| cairn_db::storage::RowExt::text(row, 0),
                )
                .await
                .unwrap();
            panic!("{dir:?} was never sent {sent}; it has {input:?}; runs: {runs:#?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn start_folder() -> PathBuf {
    cairn_common::agent_start::folder().canonicalize().unwrap()
}

fn assert_started_after_the_old_ones_ended(dir: &Path) {
    assert_eq!(folder(&dir.join("pwd")), start_folder());
    assert!(
        !dir.join("still-running").exists(),
        "work resumed beside a process from before the restart: {:?}",
        std::fs::read_to_string(dir.join("still-running"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn processes_left_in_a_job_folder_are_stopped_and_their_conversations_resume_in_the_start_folder(
) {
    let temp = tempfile::tempdir().unwrap();
    let at = |name: &str| temp.path().join(name);
    let (claude, codex, job_folder) = (at("claude"), at("codex"), at("job"));
    std::fs::create_dir_all(&job_folder).unwrap();
    let managed = cairn_models::managed::testing::tools_planted(
        &at("managed"),
        &successor(&claude, ""),
        &successor(&codex, CODEX_ANSWER),
    );
    let db = cairn_core_base::storage::migrated_test_db("start-folder-upgrade.db").await;
    let mut orch = test_orchestrator(db, true);
    orch.models_runtime = ModelRuntime {
        host: Arc::new(StandInHost {
            local: LocalSessionHost::new(
                Arc::new(RealProcessSpawner),
                at("codex-home"),
                managed.clone(),
            ),
            codex_home: at("codex-home"),
        }),
        managed,
        ..orch.models_runtime.clone()
    };
    orch.fleet.enter_test_admission();
    orch.turn_end_tails.set_inline(true);
    orch.run_bearers.mark_callback_socket_live();

    let db = orch.db.local.clone();
    db.execute_script(format!(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','p','{}',1,1);",
        at("repo").display()
    ))
    .await
    .unwrap();
    let claude_job = uuid::Uuid::new_v4().to_string();
    let session = format!("s-{claude_job}");
    for (number, job) in [(1, claude_job.as_str()), (2, "codex-job")] {
        seed_node_job(&db, job, number, "active").await;
        let (turn, run) = (format!("turn-{job}"), format!("r-{job}"));
        seed_turn(&db, &turn, job, Some(&run), 1, "running", "initial", None).await;
    }
    db.execute_script(format!(
        "UPDATE sessions SET backend_id = id WHERE id = '{session}';
         UPDATE sessions SET backend = 'codex', backend_id = 'thread-old' WHERE id = 's-codex-job';
         UPDATE jobs SET model = 'gpt-5.4' WHERE id = 'codex-job';"
    ))
    .await
    .unwrap();

    let old_claude = left_running(
        &at("old-claude"),
        &["--session-id", &session, "--print"],
        &job_folder,
    );
    let old_codex = left_running(&at("old-codex"), &["app-server"], &job_folder);
    std::fs::write(
        at("old-pids"),
        format!("{}\n{}\n", old_claude.pid, old_codex.pid),
    )
    .unwrap();
    cairn_core_base::storage::record_pool_server(
        &db,
        &cairn_core_base::storage::PoolServerRecord {
            server_id: "codex-pool-1-0".into(),
            pool_key: "before-the-restart".into(),
            pid: Some(old_codex.pid),
            start_token: Some(old_codex.start_token.clone()),
            boot_id: cairn_common::process_identity::boot_id(),
            started_at: 1,
            exited_at: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(resume(&orch).await, RestartResumeSummary::default());
    let left = OnlyLeftRunning(
        [&old_claude, &old_codex]
            .map(|old| ((old.pid, old.command.clone()), old.start_token.clone()))
            .into(),
    );
    let sweeping = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::runs::queries::reconcile_stale_runs(
            &sweeping,
            sweeping.services.emitter.as_ref(),
            BOOT_AT,
            &left,
        )
    })
    .await
    .unwrap();
    for (name, old) in [("Claude", old_claude), ("Codex", old_codex)] {
        assert!(
            cairn_common::process_identity::process_presence(old.pid, &old.start_token).is_gone(),
            "the old {name} outlived the sweep"
        );
        let status = old.ended.join().unwrap();
        assert_eq!(status.signal(), Some(libc::SIGTERM), "{name}: {status:?}");
    }
    for dir in [&claude, &codex] {
        assert!(
            !dir.join("pwd").exists(),
            "{dir:?} started before the sweep"
        );
    }

    orch.mark_startup_recovery_ready();
    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (2, 2), "{summary:?}");

    input_until(&orch, &claude, "\"type\":\"user\"").await;
    assert_started_after_the_old_ones_ended(&claude);
    let args = std::fs::read_to_string(claude.join("args")).unwrap();
    assert!(args.contains(&format!("--resume\n{session}\n")), "{args}");

    let input = input_until(&orch, &codex, "\"method\":\"turn/start\"").await;
    assert_started_after_the_old_ones_ended(&codex);
    let requests: Vec<Value> = input
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for method in ["thread/resume", "turn/start"] {
        let params = &requests
            .iter()
            .find(|request| request["method"] == method)
            .unwrap_or_else(|| panic!("no {method} in {input}"))["params"];
        assert_eq!(params["threadId"], "thread-old", "{method}");
        let cwd = Path::new(params["cwd"].as_str().unwrap());
        assert_eq!(cwd.canonicalize().unwrap(), start_folder(), "{method}");
    }
    let servers = cairn_core_base::storage::pool_servers(&db).await.unwrap();
    assert_eq!(servers.len(), 1, "{servers:?}");
    assert_ne!(servers[0].server_id, "codex-pool-1-0");
}
