use crate::authorization::fence::descriptor_grant;
use crate::models::Fence;
use crate::orchestrator::Orchestrator;
use cairn_common::shell_words::command_for_classification;
use cairn_core_base::services::sandbox;

fn is_safe_jj_workspace_refresh_status_command(command: &str) -> bool {
    let segments: Vec<&str> = command.split("&&").map(str::trim).collect();
    if segments.len() != 2 {
        return false;
    }

    let refresh: Vec<&str> = segments[0].split_whitespace().collect();
    let status: Vec<&str> = segments[1].split_whitespace().collect();

    matches!(refresh.as_slice(), ["jj", "workspace", "update-stale"])
        && matches!(status.as_slice(), ["jj", "st" | "status"])
}

fn jj_workspace_repo_dir(worktree: &std::path::Path) -> Option<std::path::PathBuf> {
    let pointer_path = worktree.join(".jj").join("repo");
    let pointer = std::fs::read_to_string(&pointer_path).ok()?;
    let pointer = pointer.trim();
    if pointer.is_empty() {
        return None;
    }

    let raw_repo_dir = std::path::Path::new(pointer);
    let repo_dir = if raw_repo_dir.is_absolute() {
        raw_repo_dir.to_path_buf()
    } else {
        pointer_path.parent()?.join(raw_repo_dir)
    };

    Some(repo_dir.canonicalize().unwrap_or(repo_dir))
}

fn apply_safe_jj_workspace_refresh_status_carveout(
    policy: &mut sandbox::SandboxPolicy,
    checkout: &std::path::Path,
    command_for_grant: Option<&str>,
) {
    let Some(command) = command_for_grant else {
        return;
    };
    if !is_safe_jj_workspace_refresh_status_command(command) {
        return;
    }
    let Some(repo_dir) = jj_workspace_repo_dir(checkout) else {
        return;
    };

    // WHY: non-colocated jj workspaces keep the repo metadata behind a `.jj/repo` pointer outside
    // the worktree, so Cairn's own `jj workspace update-stale && jj st` refresh probe is allowed
    // that exact path without becoming an unconfined run.
    policy.writable_extra.push(repo_dir);
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RunCheckout {
    AgentOwned,
    ProjectLive,
}

impl RunCheckout {
    pub fn is_project_live(self) -> bool {
        matches!(self, Self::ProjectLive)
    }
}

#[derive(Debug, Clone)]
pub enum RunConfinement {
    Fenced {
        policy: Box<sandbox::SandboxPolicy>,
        fence: Fence,
    },
    CredentialFloor,
    // WHY: macOS sandboxes do not nest, and a suite that starts its own `sandbox-exec` exits 71
    // inside any profile, so a declared check carries only the credential floor.
    DeclaredCheck,
}

impl RunConfinement {
    pub fn fenced(&self) -> Option<(&sandbox::SandboxPolicy, Fence)> {
        match self {
            Self::Fenced { policy, fence } => Some((policy.as_ref(), *fence)),
            Self::CredentialFloor | Self::DeclaredCheck => None,
        }
    }

    pub fn sandbox_mode(
        &self,
        checkout_kind: RunCheckout,
    ) -> cairn_common::executor_protocol::ProcessSandboxMode {
        use cairn_common::executor_protocol::ProcessSandboxMode;
        match (self, checkout_kind) {
            (Self::Fenced { .. }, RunCheckout::AgentOwned) => ProcessSandboxMode::Confined,
            (Self::Fenced { .. }, RunCheckout::ProjectLive) => ProcessSandboxMode::ReadOnlyCheckout,
            (Self::CredentialFloor, _) => ProcessSandboxMode::CredentialFloor,
            (Self::DeclaredCheck, _) => ProcessSandboxMode::BranchCode,
        }
    }
}

pub struct DeclaredChecks {
    checks: std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    scripts: std::collections::BTreeSet<String>,
}

impl DeclaredChecks {
    pub(crate) async fn load(orch: &Orchestrator, project_id: &str, cwd: &str) -> Self {
        let main_repo =
            cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&orch.db, project_id)
                .await
                .ok()
                .and_then(|(path, _key)| path);
        let checkout = main_repo
            .as_deref()
            .map(std::path::Path::new)
            .unwrap_or_else(|| std::path::Path::new(cwd));
        let (checks, scripts) =
            match cairn_core_base::project_source_context::ProjectSourceContext::load_in(
                &orch.db.local,
                &orch.config_dir,
                project_id,
            )
            .await
            {
                // WHY: checks held in the workspace store do not run in this version, so they
                // sanction no unconfined command, and a Workspace project's package.json scripts
                // are not read.
                Ok(context) if context.is_workspace() => Default::default(),
                Ok(context) => (
                    crate::config::project_settings::load_checks(
                        &context.source_for_checkout(checkout),
                    )
                    .unwrap_or_default(),
                    crate::config::check_exemption::load_project_scripts(checkout),
                ),
                Err(error) => {
                    log::warn!("project {project_id}'s declared checks are unavailable: {error}");
                    Default::default()
                }
            };
        Self { checks, scripts }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn read(source: &std::path::Path) -> Self {
        Self {
            checks: crate::config::project_settings::load_checks(
                &crate::config::project_source::ProjectConfigSource::InTree { checkout: source },
            )
            .unwrap_or_default(),
            scripts: crate::config::check_exemption::load_project_scripts(source),
        }
    }

    pub(crate) fn narrow_memory_class(
        &self,
    ) -> Option<crate::config::project_settings::NarrowMemoryClass> {
        let mut declarations = self
            .checks
            .values()
            .filter_map(|check| check.narrow_memory_class.as_ref());
        let mut merged = declarations.next()?.clone();
        for declaration in declarations {
            merged
                .excludes_crates
                .extend(declaration.excludes_crates.iter().cloned());
            merged
                .excludes_selected
                .extend(declaration.excludes_selected.iter().cloned());
        }
        for list in [&mut merged.excludes_crates, &mut merged.excludes_selected] {
            list.sort();
            list.dedup();
        }
        Some(merged)
    }

    pub(crate) fn declares(&self, command: &str) -> bool {
        crate::config::check_exemption::is_exempt_check_command(
            &command_for_classification(command),
            &self.checks,
            &self.scripts,
        )
    }
}

pub async fn is_declared_check(
    orch: &Orchestrator,
    project_id: &str,
    cwd: &str,
    command: &str,
) -> bool {
    DeclaredChecks::load(orch, project_id, cwd)
        .await
        .declares(command)
}

fn run_fence_policy(
    checkout: &std::path::Path,
    readonly: bool,
    deny_read: Vec<std::path::PathBuf>,
) -> sandbox::SandboxPolicy {
    let mut policy = if readonly {
        sandbox::SandboxPolicy::for_readonly_checkout(checkout, &[], deny_read)
    } else {
        sandbox::SandboxPolicy::for_run(checkout, &[], deny_read)
    };
    // WHY: clear defaults before applying grants: an explicit grant can name a
    // runner-default path and must not be lost by subtracting paths later.
    policy.writable_extra.clear();
    policy
}

pub fn resident_sandbox_policy(
    policy: &sandbox::SandboxPolicy,
) -> cairn_common::executor_protocol::ResidentSandboxPolicy {
    cairn_common::executor_protocol::ResidentSandboxPolicy {
        relay_only: false,
        grant_widening: None,
        worktree: policy.worktree.to_string_lossy().into_owned(),
        writable_extra: policy
            .writable_extra
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect(),
        deny_read: policy
            .deny_read
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect(),
        writable_regex: policy.writable_regex.clone(),
        worktree_writable: policy.worktree_writable,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfinementDecision {
    DeclaredCheck,
    CredentialFloor,
    Fenced(Fence),
}

impl ConfinementDecision {
    pub fn spawns_fenced(self) -> bool {
        matches!(self, Self::Fenced(_))
    }
}

pub async fn decide_resident_confinement(
    orch: &Orchestrator,
    cwd: &str,
    checkout_kind: RunCheckout,
    run_id: Option<&str>,
    project_id: Option<&str>,
    command: Option<&str>,
) -> Result<ConfinementDecision, String> {
    let readonly_non_worktree = checkout_kind.is_project_live();

    // WHY: the canonical main checkout, not the agent-mutable worktree, decides which commands are
    // sanctioned to run unconfined, so a branch cannot self-grant an unconfined run by committing
    // its own check or package script (docs/worktree-fence.md).
    if !readonly_non_worktree {
        if let (Some(cmd), Some(pid)) = (command, project_id) {
            if is_declared_check(orch, pid, cwd, cmd).await {
                log::info!(
                    "check-command exemption: running declared check/test unconfined (cwd={cwd})"
                );
                return Ok(ConfinementDecision::DeclaredCheck);
            }
        }
    }

    let Some(run_id) = run_id else {
        return Ok(ConfinementDecision::CredentialFloor);
    };
    let fence = crate::authorization::fence::fence_policy_for_run(orch, run_id)
        .await
        .map_err(|reason| format!("the fence of run {run_id} could not be read: {reason}"))?;
    if !sandbox::sandbox_applies(fence) {
        return Ok(ConfinementDecision::CredentialFloor);
    }

    let classified = command.map(command_for_classification);
    let accepted_command = match (classified.as_deref(), project_id) {
        (Some(command), Some(project_id)) => {
            let accepted = crate::config::settings::load_accepted_fence_commands(&orch.config_dir)
                .remove(project_id)
                .unwrap_or_default();
            match crate::config::dev_commands::live_terminal_commands(orch, project_id).await {
                Ok(terminals) => {
                    crate::config::dev_commands::resolve_carveouts(command, &terminals, &accepted)
                        .unconfined
                }
                Err(error) => {
                    log::warn!("{error}");
                    false
                }
            }
        }
        _ => false,
    };
    if accepted_command && !readonly_non_worktree {
        log::info!(
            "accepted dev command matched project shortcut; launching unfenced (command={:?}, cwd={cwd})",
            command.unwrap_or_default()
        );
        return Ok(ConfinementDecision::CredentialFloor);
    }

    Ok(ConfinementDecision::Fenced(fence))
}

pub async fn confine_resident(
    orch: &Orchestrator,
    decision: ConfinementDecision,
    cwd: &str,
    checkout_kind: RunCheckout,
    run_id: Option<&str>,
    command: Option<&str>,
) -> RunConfinement {
    let fence = match decision {
        ConfinementDecision::DeclaredCheck => return RunConfinement::DeclaredCheck,
        ConfinementDecision::CredentialFloor => return RunConfinement::CredentialFloor,
        ConfinementDecision::Fenced(fence) => fence,
    };
    let readonly_non_worktree = checkout_kind.is_project_live();
    let granted: Vec<String> = match run_id {
        Some(run_id) => crate::authorization::containment_grants::session_for_run(orch, run_id)
            .await
            .map(|session_id| orch.containment_grants.session_crossings(&session_id))
            .unwrap_or_default(),
        None => Vec::new(),
    };

    let checkout = std::path::Path::new(cwd);
    let mut policy = run_fence_policy(checkout, readonly_non_worktree, orch.sandbox_deny_read());
    apply_session_grants(&mut policy, &granted);
    if !readonly_non_worktree {
        let classified = command.map(command_for_classification);
        apply_safe_jj_workspace_refresh_status_carveout(
            &mut policy,
            checkout,
            classified.as_deref(),
        );
    }

    RunConfinement::Fenced {
        policy: Box::new(policy),
        fence,
    }
}

fn apply_session_grants(policy: &mut sandbox::SandboxPolicy, granted: &[String]) {
    for (path, access) in granted.iter().filter_map(|grant| descriptor_grant(grant)) {
        if let Err(reason) = policy.grant_crossing(&path, access) {
            log::warn!("session grant left out of a fence policy: {reason}");
        }
    }
}

pub const READ_ONLY_CHECKOUT_DENIAL: &str = "This command tried to write the project's own checkout on this machine, which is read-only for agents — the write was blocked by the kernel sandbox, and nothing was left behind. Make the change in your own working directory instead: `write` for file edits, or a `run` batch carrying a `commit_msg`.";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resident_policy_serialization_carries_only_explicit_grants() {
        use crate::authorization::fence::Crossing;
        let checkout = std::path::Path::new("/work/wt");
        let explicit = std::path::Path::new("/etc/hosts");
        let defaults = sandbox::default_writable_extra();
        for readonly in [false, true] {
            let mut policy = run_fence_policy(checkout, readonly, vec![]);
            let serialized = serde_json::to_value(resident_sandbox_policy(&policy)).unwrap();
            assert_eq!(serialized["writableExtra"], serde_json::json!([]));
            let wire: cairn_common::executor_protocol::ResidentSandboxPolicy =
                serde_json::from_value(serialized).unwrap();
            for default in &defaults {
                assert!(!wire
                    .writable_extra
                    .contains(&default.to_string_lossy().into_owned()));
            }
            apply_session_grants(&mut policy, &[Crossing::write_outside(explicit).descriptor]);
            let serialized = serde_json::to_value(resident_sandbox_policy(&policy)).unwrap();
            assert_eq!(
                serialized["writableExtra"],
                serde_json::json!([explicit.to_string_lossy()])
            );
            assert_eq!(serialized["worktreeWritable"], !readonly);
        }
    }

    #[test]
    fn safe_jj_workspace_refresh_status_command_rejects_extra_shell_work() {
        assert!(!is_safe_jj_workspace_refresh_status_command(
            "jj workspace update-stale; touch outside && jj st"
        ));
        assert!(!is_safe_jj_workspace_refresh_status_command(
            "jj workspace update-stale && jj log"
        ));
    }

    #[test]
    fn session_grants_reach_a_policy_only_as_a_bounded_grant() {
        use crate::authorization::fence::Crossing;
        let read = std::path::Path::new("/outside/known_hosts");
        // WHY: Landlock grants only a path that exists.
        let write = std::path::Path::new("/etc/hosts");
        let granted = vec![
            Crossing::read_denied(read).descriptor,
            Crossing::write_outside(write).descriptor,
            Crossing::write_outside(std::path::Path::new("/home/dev/.cairn")).descriptor,
            "git status --short".to_string(),
        ];
        let checkout = std::path::Path::new("/work/wt");
        let baseline = sandbox::SandboxPolicy::for_run(checkout, &[], vec![]);
        let mut policy = baseline.clone();

        apply_session_grants(&mut policy, &granted);

        let mut expected = baseline.writable_extra;
        expected.push(write.to_path_buf());
        assert_eq!(policy.writable_extra, expected);
        assert_eq!(policy.readable_extra, vec![read.to_path_buf()]);
    }

    #[test]
    fn safe_jj_workspace_refresh_status_carveout_grants_only_repo_pointer_target() {
        let dir = tempfile::tempdir().unwrap();
        let worktree = dir.path().join("ws");
        let jj_dir = worktree.join(".jj");
        let store_repo = dir.path().join("store").join(".jj").join("repo");
        std::fs::create_dir_all(&jj_dir).unwrap();
        std::fs::create_dir_all(&store_repo).unwrap();
        std::fs::write(jj_dir.join("repo"), "../../store/.jj/repo\n").unwrap();

        let mut policy = {
            let mut policy =
                sandbox::SandboxPolicy::for_run(std::path::Path::new("/"), &[], Vec::new());
            policy.worktree = worktree.clone();
            policy.writable_extra = vec![];
            policy.deny_read = vec![];
            policy.writable_regex = vec![];
            policy.worktree_writable = true;
            policy.socket_resolvable = vec![];
            policy.control_sockets = Vec::new();
            policy.readable_extra = vec![];
            policy.violation_tag = sandbox::ViolationTag::fresh();
            policy.reach = Default::default();
            policy.withheld_logins = sandbox::withheld_from_fenced_runs();
            policy
        };
        apply_safe_jj_workspace_refresh_status_carveout(
            &mut policy,
            &worktree,
            Some("jj workspace update-stale && jj st"),
        );

        assert_eq!(
            policy.writable_extra,
            vec![store_repo.canonicalize().unwrap()]
        );
    }

    #[test]
    fn safe_jj_workspace_refresh_status_carveout_rejects_other_commands() {
        let dir = tempfile::tempdir().unwrap();
        let worktree = dir.path().join("ws");
        let jj_dir = worktree.join(".jj");
        let store_repo = dir.path().join("store").join(".jj").join("repo");
        std::fs::create_dir_all(&jj_dir).unwrap();
        std::fs::create_dir_all(&store_repo).unwrap();
        std::fs::write(jj_dir.join("repo"), "../../store/.jj/repo\n").unwrap();

        let mut policy = {
            let mut policy =
                sandbox::SandboxPolicy::for_run(std::path::Path::new("/"), &[], Vec::new());
            policy.worktree = worktree.clone();
            policy.writable_extra = vec![];
            policy.deny_read = vec![];
            policy.writable_regex = vec![];
            policy.worktree_writable = true;
            policy.socket_resolvable = vec![];
            policy.control_sockets = Vec::new();
            policy.readable_extra = vec![];
            policy.violation_tag = sandbox::ViolationTag::fresh();
            policy.reach = Default::default();
            policy.withheld_logins = sandbox::withheld_from_fenced_runs();
            policy
        };
        apply_safe_jj_workspace_refresh_status_carveout(
            &mut policy,
            &worktree,
            Some("jj workspace update-stale && jj st && touch outside"),
        );

        assert!(policy.writable_extra.is_empty());
    }
}
