//! OS sandbox policy construction for a run, including the read-only
//! live-checkout regime and the jj workspace-refresh carveout.

use crate::authorization::fence::descriptor_grant;
use crate::models::Fence;
use crate::orchestrator::Orchestrator;
use cairn_common::shell_words::command_for_classification;
use cairn_core_base::services::sandbox;

// The fence dial is the only gate on whether a fence profile exists: `allow`,
// or a spawn with no agent run behind it, has none. What the dial does not
// decide is the profile's *shape*, which follows the checkout:
// - **Executor checkout cwd**: a fenced spawn confines writes to the cell.
// - **User live-checkout cwd** (triage, project terminals): a fenced spawn keeps
//   the checkout readable but kernel-denies every write into it, and no session
//   grant, declared check, or accepted command re-opens it.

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

    // `jj workspace update-stale && jj st` is Cairn's own workspace-refresh
    // probe. Non-colocated jj workspaces keep the repo metadata behind a
    // `.jj/repo` pointer outside the worktree, so allow that exact metadata path
    // without turning the rest of the command into an unconfined run.
    policy.writable_extra.push(repo_dir);
}

/// Which checkout a process is about to run in.
///
/// This is structural, not inferable from the path. A job's execution home is an
/// ordinary detached Git checkout carrying no `.jj` markers — on disk it is
/// indistinguishable from the project's live checkout — yet one is the agent's
/// own writable home and the other is read-only for agents, non-negotiably. A
/// caller that knows which it holds says so; only the ambient host path, whose
/// cwd is either the agent's jj residence or the live checkout, may infer it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RunCheckout {
    /// The agent's own checkout: its jj residence, or its execution home.
    AgentOwned,
    /// The project's live checkout, read-only for agents.
    ProjectLive,
}

impl RunCheckout {
    /// Classify a cwd that is known to be either the agent's jj residence or the
    /// project's live checkout. An execution home is neither, so a surface that
    /// runs in one must state its class instead of calling this.
    pub fn infer(cwd: &str) -> Self {
        if cairn_core_base::jj::is_jj_dir(std::path::Path::new(cwd)) {
            Self::AgentOwned
        } else {
            Self::ProjectLive
        }
    }

    pub fn is_project_live(self) -> bool {
        matches!(self, Self::ProjectLive)
    }
}

/// What a process spawned for a run is wrapped in.
#[derive(Debug, Clone)]
pub enum RunConfinement {
    /// The fence confines the spawn; the operator credential boundary rides in
    /// the profile.
    Fenced {
        policy: Box<sandbox::SandboxPolicy>,
        fence: Fence,
    },
    /// The fence leaves the spawn open, but it is still agent work, so it
    /// carries the operator credential boundary alone.
    CredentialFloor,
    /// A project-declared check run in the agent's own checkout. It runs the
    /// way the check cadences run it (`Fleet::CHECK_CADENCE_SANDBOX_MODE`): the
    /// command is the project's but the code it runs is the branch's, so it
    /// carries the operator credential boundary on a machine that holds a
    /// credential, and nothing elsewhere, because macOS sandboxes do not nest
    /// and a suite that starts its own `sandbox-exec` exits 71 inside any
    /// profile at all.
    DeclaredCheck,
}

impl RunConfinement {
    /// The fence policy and the dial that produced it, when there is one.
    pub fn fenced(&self) -> Option<(&sandbox::SandboxPolicy, Fence)> {
        match self {
            Self::Fenced { policy, fence } => Some((policy.as_ref(), *fence)),
            Self::CredentialFloor | Self::DeclaredCheck => None,
        }
    }

    /// The spawn-seam form of this decision.
    pub fn into_confinement(self) -> sandbox::Confinement {
        match self {
            Self::Fenced { policy, .. } => sandbox::Confinement::Fenced(*policy),
            Self::CredentialFloor => sandbox::Confinement::CredentialFloor,
            Self::DeclaredCheck => sandbox::Confinement::for_branch_code(),
        }
    }

    /// The executor's name for this decision, given the checkout a fenced
    /// profile was shaped for.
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

/// The checks and test scripts a project declares, read once from its
/// canonical main checkout (the worktree `cwd` only when the project's
/// repository is unresolved), so a branch cannot declare its own.
///
/// One reading answers every command of a batch: a host spawn asks about its
/// one command, an executor-dispatched batch about each of its shell items.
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
            match crate::config::project_source_context::ProjectSourceContext::load_in(
                &orch.db.local,
                &orch.config_dir,
                project_id,
            )
            .await
            {
                // Checks held in the workspace store do not run in this version,
                // so they sanction no unconfined command either, and a Workspace
                // project's code tree declares nothing: its package.json scripts
                // are not read.
                Ok(context) if context.is_workspace() => Default::default(),
                Ok(context) => (
                    crate::config::project_settings::load_checks(
                        &context.source_for_checkout(checkout),
                    )
                    .unwrap_or_default(),
                    crate::config::check_exemption::load_project_scripts(checkout),
                ),
                // Without a resolved source nothing is known to be declared, so
                // the checkout's scripts are not read either.
                Err(error) => {
                    log::warn!("project {project_id}'s declared checks are unavailable: {error}");
                    Default::default()
                }
            };
        Self { checks, scripts }
    }

    /// The declarations of an in-tree checkout at `source`, which the caller
    /// has already established is trusted.
    #[cfg(test)]
    pub(crate) fn read(source: &std::path::Path) -> Self {
        Self {
            checks: crate::config::project_settings::load_checks(
                &crate::config::project_source::ProjectConfigSource::InTree { checkout: source },
            )
            .unwrap_or_default(),
            scripts: crate::config::check_exemption::load_project_scripts(source),
        }
    }

    /// Every check's `narrowMemoryClass` declaration as one, which an agent's
    /// ad hoc compile is judged by (`fleet::narrow_compile`): the union of
    /// their crate lists, so a compile is narrow only where every declaration
    /// would call it narrow. `None` when no check declares the split, and then
    /// every ad hoc compile keeps the heavy class.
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

    /// Whether `command` runs a declared check. A whole-line
    /// `bash -lc '<cmd>'` is read as `<cmd>`.
    pub(crate) fn declares(&self, command: &str) -> bool {
        crate::config::check_exemption::is_exempt_check_command(
            &command_for_classification(command),
            &self.checks,
            &self.scripts,
        )
    }
}

/// Whether `command` is a check or test the project declares; see
/// [`DeclaredChecks`].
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

/// Decide what a process spawned for a run is wrapped in.
///
/// Two separate questions are answered here. The fence dial decides whether a
/// *fence* profile exists, and nothing else does. Whether the spawn carries the
/// operator credential boundary is not the dial's question: every agent spawn
/// does, under `allow`, with no resolvable run identity (a project terminal an
/// agent created is an agent's process all the same), after an accepted dev
/// command, and when the OS cannot sandbox at all. The one
/// exception is a project-declared check in the agent's own checkout, which
/// runs as the check cadences do (see [`RunConfinement::DeclaredCheck`]).
pub async fn resolve_run_confinement(
    orch: &Orchestrator,
    cwd: &str,
    checkout_kind: RunCheckout,
    run_id: Option<&str>,
    project_id: Option<&str>,
    command: Option<&str>,
) -> RunConfinement {
    resolve_run_confinement_for(
        orch,
        cwd,
        checkout_kind,
        run_id,
        project_id,
        command,
        PolicyHost::Runner,
    )
    .await
}

/// Resolve only explicit/session grants for transport. The resident executor
/// supplies defaults from its own account, not from the runner's environment.
pub async fn resolve_resident_run_confinement(
    orch: &Orchestrator,
    cwd: &str,
    checkout_kind: RunCheckout,
    run_id: Option<&str>,
    project_id: Option<&str>,
    command: Option<&str>,
) -> RunConfinement {
    resolve_run_confinement_for(
        orch,
        cwd,
        checkout_kind,
        run_id,
        project_id,
        command,
        PolicyHost::Executor,
    )
    .await
}

#[derive(Clone, Copy)]
enum PolicyHost {
    Runner,
    Executor,
}

fn run_fence_policy(
    checkout: &std::path::Path,
    readonly: bool,
    deny_read: Vec<std::path::PathBuf>,
    host: PolicyHost,
) -> sandbox::SandboxPolicy {
    let mut policy = if readonly {
        sandbox::SandboxPolicy::for_readonly_checkout(checkout, &[], deny_read)
    } else {
        sandbox::SandboxPolicy::for_run(checkout, &[], deny_read)
    };
    if matches!(host, PolicyHost::Executor) {
        // Clear defaults before applying grants: an explicit grant can name a
        // runner-default path and must not be lost by subtracting paths later.
        policy.writable_extra.clear();
    }
    policy
}

pub fn resident_sandbox_policy(
    policy: &sandbox::SandboxPolicy,
) -> cairn_common::executor_protocol::ResidentSandboxPolicy {
    cairn_common::executor_protocol::ResidentSandboxPolicy {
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

async fn resolve_run_confinement_for(
    orch: &Orchestrator,
    cwd: &str,
    checkout_kind: RunCheckout,
    run_id: Option<&str>,
    project_id: Option<&str>,
    command: Option<&str>,
    host: PolicyHost,
) -> RunConfinement {
    use crate::authorization::fence::resolve_fence_policy;

    // Exemptions and carveouts match what the command runs, so a whole-line
    // `bash -lc '<cmd>'` is read as `<cmd>`; anything else as written.
    let classified = command.map(command_for_classification);
    let classified = classified.as_deref();

    // The checkout decides the fenced profile's shape. The live checkout is
    // read-only for a fenced agent and non-grantable with it: run_one routes a
    // denial there to a plain explanation rather than a fence prompt, since no
    // grant can publish through someone else's working tree.
    let readonly_non_worktree = checkout_kind.is_project_live();

    // Project-declared check/test commands are trusted, not risky mutations: run
    // them with host permissions (no fence prompt, no idle-hang), matching the
    // turn-end cadence which already runs these exact commands unconfined.
    // Executor-checkout only — the live checkout stays read-only.
    //
    // The trust source is the CANONICAL main checkout, not the agent-mutable
    // worktree: the `checks` contract and package.json `scripts` are resolved from
    // the project's live main checkout (worktree used only as a fallback when the
    // project repo is unresolved). This is deliberately the OPPOSITE of the check
    // cadences, which bind their contract to the commit they evaluate: here the
    // question is not "which checks does this tree declare" but "has the project
    // sanctioned this command to run unconfined", and only the canonical checkout
    // can answer that. This runs host-side (not in the fenced agent subprocess),
    // so reading the main checkout is not a fence crossing, and a branch cannot
    // self-grant an unconfined run by committing its own check or package script.
    // See `crate::config::check_exemption` and docs/worktree-fence.md.
    if !readonly_non_worktree {
        if let (Some(cmd), Some(pid)) = (command, project_id) {
            if is_declared_check(orch, pid, cwd, cmd).await {
                log::info!(
                    "check-command exemption: running declared check/test unconfined (cwd={cwd})"
                );
                return RunConfinement::DeclaredCheck;
            }
        }
    }

    // The agent's dial decides whether a fence profile exists. `allow` means no
    // fence boundary, including on the project's live checkout — the operator
    // runs every agent at `allow` deliberately, and a fence the dial cannot
    // switch off is the dial lying. A spawn with no resolvable run identity has
    // no dial to consult.
    let Some(fence) = resolve_fence_policy(orch, run_id).await else {
        return RunConfinement::CredentialFloor;
    };
    if !sandbox::sandbox_applies(fence) {
        return RunConfinement::CredentialFloor;
    }

    if !sandbox::is_available() {
        log::warn!("OS sandbox unavailable on this host; running command without a fence profile (cwd={cwd})");
        return RunConfinement::CredentialFloor;
    }

    // The run's own session's grants: another agent's are not this spawn's.
    let granted: Vec<String> = match run_id {
        Some(run_id) => crate::authorization::containment_grants::session_for_run(orch, run_id)
            .await
            .map(|session_id| orch.containment_grants.session_crossings(&session_id))
            .unwrap_or_default(),
        None => Vec::new(),
    };

    let deny_read = orch.sandbox_deny_read();

    // User-owned acceptance is the single trust decision for an exact command
    // declared by this project. Accepted executor commands skip the fence
    // profile, restoring the user's normal shell state and external credential
    // access; the operator credential is not one of those. Live checkouts retain
    // their structural read-only wrapper.
    let accepted_command = match (classified, project_id) {
        (Some(command), Some(project_id)) => {
            let accepted = crate::config::settings::load_accepted_fence_commands(&orch.config_dir)
                .remove(project_id)
                .unwrap_or_default();
            // Shortcuts come from the project's canonical source, like the
            // declared checks above, so a branch cannot declare its own and an
            // untrusted in-tree project declares none: the primary checkout
            // (this run's `cwd` only when the repository is unresolved) for an
            // in-tree project, the pinned store snapshot for a Workspace one. A
            // project whose source cannot be resolved has no shortcuts, so
            // stays fenced.
            let main_repo = cairn_core_base::projects::crud::resolve_local_repo_path_and_key(
                &orch.db, project_id,
            )
            .await
            .ok()
            .and_then(|(path, _key)| path);
            let checkout = main_repo
                .as_deref()
                .map(std::path::Path::new)
                .unwrap_or_else(|| std::path::Path::new(cwd));
            let project_terminals =
                match crate::config::project_source_context::ProjectSourceContext::load_in(
                    &orch.db.local,
                    &orch.config_dir,
                    project_id,
                )
                .await
                {
                    Ok(context) => crate::config::project_settings::load_terminal_commands(
                        &context.source_for_checkout(checkout),
                    ),
                    Err(error) => {
                        log::warn!(
                            "project {project_id}'s terminal shortcuts are unavailable: {error}"
                        );
                        Vec::new()
                    }
                };
            crate::config::dev_commands::resolve_carveouts(command, &project_terminals, &accepted)
                .unconfined
        }
        _ => false,
    };
    if accepted_command && !readonly_non_worktree {
        log::info!(
            "accepted dev command matched project shortcut; launching unfenced (command={:?}, cwd={cwd})",
            command.unwrap_or_default()
        );
        return RunConfinement::CredentialFloor;
    }

    // A user live-checkout cwd is read-only (dropped from the writable set) but
    // readable; an executor checkout remains writable within its cell boundary. Session path
    // grants flow into either policy, but `for_readonly_checkout` drops any grant
    // that lies within (or contains) the checkout, so a grant can never re-open it.
    let checkout = std::path::Path::new(cwd);
    let mut policy = run_fence_policy(checkout, readonly_non_worktree, deny_read, host);
    apply_session_grants(&mut policy, &granted);
    if !readonly_non_worktree {
        apply_safe_jj_workspace_refresh_status_carveout(&mut policy, checkout, classified);
    }

    RunConfinement::Fenced {
        policy: Box::new(policy),
        fence,
    }
}

/// Add a session's grants to a policy under the rule a rerun's approval meets, so
/// a grant no crossing could have earned there (the `write` verb can self-approve
/// a path such as a Cairn home) does not arrive through a terminal's policy. A
/// grant this policy refuses is dropped and the spawn stays narrower.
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
            let mut policy = run_fence_policy(checkout, readonly, vec![], PolicyHost::Executor);
            let serialized = serde_json::to_value(resident_sandbox_policy(&policy)).unwrap();
            assert_eq!(serialized["writableExtra"], serde_json::json!([]));
            let wire: cairn_common::executor_protocol::ResidentSandboxPolicy =
                serde_json::from_value(serialized).unwrap();
            for default in &defaults {
                assert!(!wire
                    .writable_extra
                    .contains(&default.to_string_lossy().into_owned()));
            }
            // Defaults are removed before grants, so an explicit path survives
            // independently of which machine's defaults happen to contain it.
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

    /// A session grant reaches a policy under the rule an approval meets: a read
    /// stays a read, a write lands, and neither a Cairn home nor a command's text
    /// gets in.
    #[test]
    fn session_grants_reach_a_policy_only_as_a_bounded_grant() {
        use crate::authorization::fence::Crossing;
        let read = std::path::Path::new("/outside/known_hosts");
        // Present on every platform the fence runs on: Landlock grants only a
        // path that exists.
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

        let mut policy = sandbox::SandboxPolicy {
            worktree: worktree.clone(),
            writable_extra: vec![],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            violation_tag: sandbox::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: sandbox::withheld_from_fenced_runs(),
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

        let mut policy = sandbox::SandboxPolicy {
            worktree: worktree.clone(),
            writable_extra: vec![],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            violation_tag: sandbox::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: sandbox::withheld_from_fenced_runs(),
        };
        apply_safe_jj_workspace_refresh_status_carveout(
            &mut policy,
            &worktree,
            Some("jj workspace update-stale && jj st && touch outside"),
        );

        assert!(policy.writable_extra.is_empty());
    }
}
