use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use cairn_codec::objects::{ObjectReadLimits, ObjectStore, TreeEntryKind};
use cairn_common::executor_protocol::{CellExecutionMeta, ExecutorSelector};
use tokio::sync::Semaphore;

use super::batch::{PlannedCheckBatchItem, PlannedCheckBatchRequest};
use super::wire::CheckResourceIdentityInput;
use crate::failure::CheckExecResult;
use crate::failure::{CheckExecutionFailure, SubstrateFailureShape};
use crate::inputs::{impact_tree_config_error, tree_in_force, InputSelector};
use crate::selection::selected_entries;
use cairn_config::project_settings::CheckTree;

#[doc(hidden)]
pub const MAX_SLICE_FILES: usize = 5_000;
pub const MAX_SLICE_BYTES: u64 = 64 * 1024 * 1024;
const RUNNER_LANES: usize = 4;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const OUTPUT_TAIL_BYTES: usize = 256 * 1024;
const RUNNER_CELL_ID: &str = "impact-slice";

fn lanes() -> &'static Semaphore {
    static LANES: OnceLock<Semaphore> = OnceLock::new();
    LANES.get_or_init(|| Semaphore::new(RUNNER_LANES))
}

pub fn runner_globs(item: &PlannedCheckBatchItem) -> Option<Vec<String>> {
    let CheckResourceIdentityInput::Configured { check, .. } = &item.resource_identity else {
        return None;
    };
    if tree_in_force(check) != CheckTree::Impact || impact_tree_config_error(check).is_some() {
        return None;
    }
    if !cairn_common::wire_vocabulary::platforms_admit(
        &item.verdict_platforms,
        std::env::consts::OS,
        Some(std::env::consts::ARCH),
    ) {
        return None;
    }
    if !selector_admits_runner(item.executor.as_ref()) {
        return None;
    }
    check.impact.clone()
}

#[doc(hidden)]
pub fn selector_admits_runner(selector: Option<&ExecutorSelector>) -> bool {
    let Some(selector) = selector else {
        return true;
    };
    selector.name.as_deref().is_none_or(str::is_empty)
        && selector.admits_platform(std::env::consts::OS, std::env::consts::ARCH)
}

#[doc(hidden)]
pub async fn run_lanes(
    batch: &PlannedCheckBatchRequest,
    lanes: Vec<(PlannedCheckBatchItem, Vec<String>)>,
) -> HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>> {
    let runs = lanes.into_iter().map(|(item, globs)| async move {
        let index = item.index;
        let _permit = self::lanes().acquire().await;
        if let Some(board) = &batch.status_board {
            board.transition(index, "running", None);
        }
        (index, run_lane(batch, &item, &globs).await)
    });
    futures_util::future::join_all(runs)
        .await
        .into_iter()
        .collect()
}

async fn run_lane(
    batch: &PlannedCheckBatchRequest,
    item: &PlannedCheckBatchItem,
    globs: &[String],
) -> Result<CheckExecResult, CheckExecutionFailure> {
    if cairn_common::git_command::is_dedicated_host() {
        return Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::Preparation,
            "cairn-orch has no executor of its own on this host, so it runs no check in its own \
             account"
                .to_string(),
        ));
    }
    let scratch = slices_root().join(format!(
        "{}-{}",
        item.input_hash.get(..16).unwrap_or(&item.input_hash),
        uuid::Uuid::new_v4().simple()
    ));
    let cleanup = LaneCleanup {
        scratch: scratch.clone(),
        group: std::sync::Mutex::new(None),
    };
    let root = scratch.join("tree");
    let repository = PathBuf::from(&batch.repository);
    let commit = batch.sealed_commit.clone();
    let globs = globs.to_vec();
    let slice_root = root.clone();
    let materialized = tokio::task::spawn_blocking(move || {
        materialize(
            &repository,
            &commit,
            &InputSelector::from_globs(&globs),
            &slice_root,
        )
    })
    .await
    .map_err(|error| SliceError::Read(format!("slice task failed: {error}")))
    .and_then(|result| result);
    let result = match materialized {
        Ok(files) => {
            let env = lane_env(batch, item, &scratch);
            match env {
                Ok(env) => spawn(&root, &scratch, item, env, files, &cleanup).await,
                Err(error) => Err(CheckExecutionFailure::substrate(
                    SubstrateFailureShape::Preparation,
                    error,
                )),
            }
        }
        Err(SliceError::TooLarge(reason)) => Err(CheckExecutionFailure::Process(format!(
            "`{}` declares `tree: impact`, but {reason}. An impact slice holds at most {} files \
             and {} MB; narrow the check's `impact` globs, or declare `tree: full` so it runs \
             in a cell.",
            item.name,
            MAX_SLICE_FILES,
            MAX_SLICE_BYTES / (1024 * 1024)
        ))),
        Err(SliceError::Read(reason)) => Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::Preparation,
            format!(
                "the impact slice for `{}` could not be built: {reason}",
                item.name
            ),
        )),
    };
    drop(cleanup);
    result
}

struct LaneCleanup {
    scratch: PathBuf,
    group: std::sync::Mutex<Option<u32>>,
}

impl Drop for LaneCleanup {
    fn drop(&mut self) {
        // WHY: `kill_on_drop` reaches only the shell leading the process group;
        // the tools it started are the group's other members.
        #[cfg(unix)]
        if let Some(group) = self
            .group
            .lock()
            .ok()
            .and_then(|group| *group)
            .and_then(cairn_common::process_identity::signalable_pid)
        {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(group),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        let _ = std::fs::remove_dir_all(&self.scratch);
    }
}

fn slices_root() -> PathBuf {
    cairn_common::paths::cairn_home().join("check-slices")
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum SliceError {
    TooLarge(String),
    Read(String),
}

pub fn materialize(
    repository: &Path,
    commit: &str,
    selector: &InputSelector,
    root: &Path,
) -> Result<usize, SliceError> {
    let store = ObjectStore::new(repository, None).map_err(SliceError::Read)?;
    let limits = ObjectReadLimits::new(
        Some(256),
        Some(2_000_000),
        Some(MAX_SLICE_BYTES as usize),
        Duration::from_secs(60),
    );
    let items = store
        .walk_commit(commit, "", &limits)
        .map_err(|error| SliceError::Read(error.to_string()))?;
    let modes: HashMap<&str, u16> = items
        .iter()
        .filter(|item| item.kind == TreeEntryKind::Blob)
        .map(|item| (item.path.as_str(), item.mode))
        .collect();
    let entries: Vec<(String, String)> = items
        .iter()
        .filter(|item| item.kind == TreeEntryKind::Blob)
        .map(|item| (item.path.clone(), item.oid.clone()))
        .collect();
    let selected = selected_entries(&entries, selector);
    if selected.len() > MAX_SLICE_FILES {
        return Err(SliceError::TooLarge(format!(
            "its globs select {} files at this commit",
            selected.len()
        )));
    }
    std::fs::create_dir_all(root).map_err(|error| SliceError::Read(error.to_string()))?;
    let mut total: u64 = 0;
    let toolchain_pins = entries.iter().filter(|(path, _)| {
        matches!(path.as_str(), "rust-toolchain" | "rust-toolchain.toml")
            && !selected.iter().any(|entry| entry.0 == *path)
    });
    for (path, oid) in selected.iter().copied().chain(toolchain_pins) {
        let bytes = store
            .blob(oid, &limits)
            .map_err(|error| SliceError::Read(format!("{path}: {error}")))?;
        total += bytes.len() as u64;
        if total > MAX_SLICE_BYTES {
            return Err(SliceError::TooLarge(format!(
                "its globs select more than {} MB at this commit",
                MAX_SLICE_BYTES / (1024 * 1024)
            )));
        }
        let target = root.join(path);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|error| SliceError::Read(error.to_string()))?;
        }
        write_entry(
            &target,
            &bytes,
            modes.get(path.as_str()).copied().unwrap_or(0o100644),
        )
        .map_err(|error| SliceError::Read(format!("{path}: {error}")))?;
    }
    Ok(selected.len())
}

fn write_entry(target: &Path, bytes: &[u8], mode: u16) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if mode == 0o120000 {
            use std::os::unix::ffi::OsStrExt as _;
            return std::os::unix::fs::symlink(std::ffi::OsStr::from_bytes(bytes), target);
        }
        std::fs::write(target, bytes)?;
        if mode == 0o100755 {
            std::fs::set_permissions(target, std::fs::Permissions::from_mode(0o755))?;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = mode;
        std::fs::write(target, bytes)
    }
}

fn lane_env(
    batch: &PlannedCheckBatchRequest,
    item: &PlannedCheckBatchItem,
    scratch: &Path,
) -> Result<Vec<(String, String)>, String> {
    let mut env: Vec<(String, String)> = Vec::new();
    for (key, value) in batch.env.iter().chain(&item.env) {
        overlay(&mut env, key, value.clone());
    }
    cairn_fleet::check_declaration::default_check_compile_env(&mut env);
    for (content_env, file_env) in cairn_fleet::check_declaration::CHECK_CONTENT_TRANSPORTS {
        if let Some(contents) = item.transport.get(content_env) {
            let path = scratch.join(file_env.to_ascii_lowercase());
            std::fs::write(&path, contents.as_bytes())
                .map_err(|error| format!("write {file_env} for the slice: {error}"))?;
            overlay(&mut env, file_env, path.to_string_lossy().into_owned());
        }
    }
    overlay(&mut env, "PATH", cairn_platform::env::agent_shell_path());
    overlay(
        &mut env,
        "CAIRN_HOME",
        cairn_common::paths::cairn_home()
            .to_string_lossy()
            .into_owned(),
    );
    overlay(&mut env, "TMPDIR", scratch.to_string_lossy().into_owned());
    // WHY: the slice lives under the Cairn home, which may itself be a
    // repository; a bare `git` in the command must find none.
    overlay(
        &mut env,
        "GIT_CEILING_DIRECTORIES",
        scratch.to_string_lossy().into_owned(),
    );
    Ok(env)
}

fn overlay(env: &mut Vec<(String, String)>, key: &str, value: String) {
    env.retain(|(existing, _)| existing != key);
    env.push((key.to_string(), value));
}

#[derive(Debug, PartialEq, Eq)]
struct EnvFootprint {
    bytes: usize,
    variables: usize,
    largest: Option<(String, usize)>,
}

impl EnvFootprint {
    fn of(env: &[(String, String)]) -> Self {
        let size = |(key, value): &(String, String)| key.len() + value.len() + 2;
        Self {
            bytes: env.iter().map(size).sum(),
            variables: env.len(),
            largest: env
                .iter()
                .max_by_key(|variable| size(variable))
                .map(|variable| (variable.0.clone(), size(variable))),
        }
    }
}

fn spawn_failure(error: &std::io::Error, command: &str, footprint: &EnvFootprint) -> String {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut message = format!("spawn the slice lane: {error}");
    #[cfg(unix)]
    if error.raw_os_error() == Some(nix::errno::Errno::E2BIG as i32) {
        message.push_str(&format!(
            ". The lane sets {} environment variables totalling {} bytes",
            footprint.variables, footprint.bytes
        ));
        if let Some((key, bytes)) = &footprint.largest {
            message.push_str(&format!(" (the largest is `{key}`, {bytes} bytes)"));
        }
        message.push_str(&format!(
            " and runs a {}-byte command; with the environment it inherits from the \
             runner, that exceeds the system's argument limit (ARG_MAX)",
            command.len()
        ));
    }
    #[cfg(not(unix))]
    let _ = (command, footprint);
    message
}

async fn spawn(
    root: &Path,
    scratch: &Path,
    item: &PlannedCheckBatchItem,
    env: Vec<(String, String)>,
    files: usize,
    cleanup: &LaneCleanup,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    let output_path = scratch.join("output.log");
    let output = std::fs::File::create(&output_path).map_err(|error| {
        CheckExecutionFailure::substrate(
            SubstrateFailureShape::Preparation,
            format!("create the slice lane's output file: {error}"),
        )
    })?;
    let stderr = output.try_clone().map_err(|error| {
        CheckExecutionFailure::substrate(SubstrateFailureShape::Preparation, error.to_string())
    })?;
    let mut command = cairn_common::spawn::tokio_command("bash");
    command
        .arg("-c")
        .arg(&item.command)
        .current_dir(root)
        .stdin(std::process::Stdio::null())
        .stdout(output)
        .stderr(stderr)
        .kill_on_drop(true);
    let footprint = EnvFootprint::of(&env);
    command.envs(env.iter().map(|(key, value)| (key, value)));
    let declared_environment =
        cairn_checkenv::verdict_environment_hash(item.verdict_environment_names.clone(), |name| {
            env.iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
                .or_else(|| std::env::var(name).ok())
        });
    let probe_root = root.to_path_buf();
    let toolchain = tokio::task::spawn_blocking(move || {
        cairn_checkenv::toolchain_identity_in(&probe_root, env)
    })
    .await
    .map_err(|error| {
        CheckExecutionFailure::substrate(
            SubstrateFailureShape::Preparation,
            format!("measure the slice toolchain: {error}"),
        )
    })?;
    #[cfg(unix)]
    command.process_group(0);
    let timeout = if item.timeout_ms == 0 {
        DEFAULT_TIMEOUT
    } else {
        Duration::from_millis(item.timeout_ms)
    };
    let started_at = unix_ms();
    let started = Instant::now();
    let mut child = command.spawn().map_err(|error| {
        CheckExecutionFailure::substrate(
            SubstrateFailureShape::Preparation,
            spawn_failure(&error, &item.command, &footprint),
        )
    })?;
    if let Ok(mut group) = cleanup.group.lock() {
        *group = child.id();
    }
    let (exit_code, timed_out) = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => (status.code(), false),
        Ok(Err(error)) => {
            return Err(CheckExecutionFailure::substrate(
                SubstrateFailureShape::Result,
                format!("wait for the slice lane: {error}"),
            ))
        }
        Err(_) => {
            kill_group(&mut child).await;
            (None, true)
        }
    };
    let duration_ms = started.elapsed().as_millis() as u64;
    let body = read_tail(&output_path);
    let header = format!("ran on runner: impact slice, {files} files\n");
    Ok(CheckExecResult {
        exit_code,
        output: header + &body,
        timed_out,
        duration_ms: Some(duration_ms as i64),
        provenance: Some(runner_account(
            started_at,
            duration_ms,
            toolchain,
            declared_environment,
        )),
        publication: None,
        unapplied_changes: Vec::new(),
    })
}

async fn kill_group(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child
        .id()
        .and_then(cairn_common::process_identity::signalable_pid)
    {
        let _ = nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
    let _ = child.kill().await;
}

fn read_tail(path: &Path) -> String {
    let bytes = std::fs::read(path).unwrap_or_default();
    let start = bytes.len().saturating_sub(OUTPUT_TAIL_BYTES);
    String::from_utf8_lossy(&bytes[start..]).into_owned()
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

fn runner_account(
    started_at: u64,
    duration_ms: u64,
    toolchain: String,
    declared_environment: String,
) -> CellExecutionMeta {
    CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        warmth: None,
        load_context: None,
        cell_origin: None,
        checkout_commit: None,
        executor_id: cairn_config::fleet::COLOCATED_EXECUTOR_ID.to_string(),
        executor_device_id: String::new(),
        executor_connection_generation: 0,
        cell_id: RUNNER_CELL_ID.to_string(),
        cell_epoch: 0,
        started_at_unix_ms: started_at,
        finished_at_unix_ms: started_at + duration_ms,
        duration_ms: Some(duration_ms),
        peak_rss_bytes: None,
        cgroup_memory_peak_bytes: None,
        peak_physical_footprint_bytes: None,
        peak_process: None,
        cpu: None,
        allocation: None,
        disk_delta_bytes: None,
        measurement_quality: None,
        environment_fingerprint: String::new(),
        verdict_platform: Some(std::env::consts::OS.to_string()),
        verdict_arch: Some(std::env::consts::ARCH.to_string()),
        verdict_environment_hash: Some(declared_environment),
        sandbox: None,
        toolchain_fingerprint: Some(toolchain),
        containment: None,
        stop: None,
        test_phase: None,
        build_job_processes: None,
        checkout_settlement: None,
    }
}

#[cfg(feature = "test-utils")]
pub fn materialize_for_test(
    repository: &Path,
    commit: &str,
    selector: &InputSelector,
    root: &Path,
) -> Result<usize, SliceError> {
    materialize(repository, commit, selector, root)
}

#[cfg(feature = "test-utils")]
pub fn lane_env_for_test(
    batch: &PlannedCheckBatchRequest,
    item: &PlannedCheckBatchItem,
    scratch: &Path,
) -> Result<Vec<(String, String)>, String> {
    lane_env(batch, item, scratch)
}

#[cfg(feature = "test-utils")]
pub async fn spawn_for_test(
    root: &Path,
    scratch: &Path,
    item: &PlannedCheckBatchItem,
    env: Vec<(String, String)>,
    files: usize,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    let cleanup = LaneCleanup {
        scratch: root.to_path_buf(),
        group: Default::default(),
    };
    spawn(root, scratch, item, env, files, &cleanup).await
}
