//! `fenced_command`: the operator accepts one exact command, and Cairn runs it
//! once on one executor, outside the requesting agent's path fence but under
//! the operator-credential floor.
//!
//! Everything the card shows and the act binds is fixed by Cairn, never taken
//! from the agent: the commit is the filing run's branch head, the executor's
//! stable and device identities come from the live registry, and the working
//! directory is resolved inside the checkout. The act is offered only on an
//! executor whose measured `OperatorCredentialRead` edge is `Refused` and
//! current, and the acceptance binds that exact measurement and connection,
//! because the executor re-probes an edge whose inputs moved, and a floor
//! measured after acceptance is not the one the operator accepted.

use cairn_common::adjustment::Adjustment;
use cairn_common::executor_protocol::{
    ContainmentDeficiency, EdgeDisposition, EdgeId, EdgeRequirement, ExecutorHealthStatus,
    ExecutorInspection, MaximumDisposition, MutationPolicy, NodeScratchGrant, ProcessClass,
    ProcessSandboxMode, WorkloadEnvelope,
};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    DeclaredCommandTarget, ExecutorFloorWitness, FencedCommandAcceptance, FencedCommandAct,
    FencedCommandAlone, FencedCommandAloneReason, FencedCommandCommitFacts,
    FencedCommandExecutorFacts, FencedCommandFacts, FencedCommandSandbox, FencedCommandTarget,
};
use cairn_common::run_contract::RUN_BATCH_CEILING_MS;
use serde_json::Value;

use super::registry::ActorFacts;
use crate::orchestrator::Orchestrator;

pub(crate) mod commit_pin;
// Public only to the cross-crate landing tests, which drive a declared act
// through the PR crate's store fixture.
#[cfg(any(test, feature = "test-utils"))]
pub mod consumer;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod consumer;
#[cfg(any(test, feature = "test-utils"))]
pub mod declared;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod declared;
pub mod offer;
pub mod read_alternative;
pub(crate) use offer::offer_for;

pub(crate) const KIND: &str = "fenced_command";
pub(crate) const ACTOR: &str = "execution.fenced_command";

/// The one value the fleet's operator-act path accepts. Its fields are private
/// to this module, so only the consumer of an accepted, rechecked request can
/// build one: an agent's `run` verb cannot reach an unfenced spawn by type.
pub(crate) struct OperatorAct {
    act: FencedCommandAct,
    /// The project's repository, as a run batch's `ColocatedPath` names it.
    repository: String,
    cell_request_id: String,
    cell_attempt_id: String,
    node_scratch: Option<NodeScratchGrant>,
    /// The commit the cell checks out: the frozen commit, or for a declared
    /// `lands` act the default branch's tip at the run.
    base_commit: String,
    /// `AllowDelta` only for a declared `lands` act, whose tracked changes come
    /// back to be sealed; every other act's are discarded with the cell.
    mutation_policy: MutationPolicy,
    /// What the batch runs under: [`filed_sandbox`] of the act, or no sandbox
    /// for Cairn's one rerun of a floored act a sandbox refused. The batch,
    /// the card's facts and the report all read it from here.
    sandbox: ProcessSandboxMode,
    /// Whether the fleet records this cell's grant against its request
    /// attempt before sending it. Required, never optional: a `fenced_command`
    /// cell that reaches its grant with no policy is refused, not sent.
    grant_record: GrantRecord,
}

/// A `fenced_command` cell's grant-record policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GrantRecord {
    /// The attempt's first cell: write `granted_at` under this claim, then
    /// send. A failed write sends nothing.
    RecordBeforeSend(GrantMarker),
    /// A rerun with no sandbox, or a later `lands` run: an earlier cell of
    /// the same attempt was sent, and its record already stands.
    AlreadyGranted,
}

/// Which request attempt a cell's grant is recorded against, and under which
/// consumer claim (`store::mark_attempt_granted`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GrantMarker {
    pub(crate) attempt_id: String,
    pub(crate) claim_id: String,
}

impl OperatorAct {
    pub(crate) fn grant_record(&self) -> &GrantRecord {
        &self.grant_record
    }

    pub(crate) fn act(&self) -> &FencedCommandAct {
        &self.act
    }

    pub(crate) fn repository(&self) -> &str {
        &self.repository
    }

    pub(crate) fn cell_request_id(&self) -> &str {
        &self.cell_request_id
    }

    pub(crate) fn cell_attempt_id(&self) -> &str {
        &self.cell_attempt_id
    }

    pub(crate) fn node_scratch(&self) -> Option<&NodeScratchGrant> {
        self.node_scratch.as_ref()
    }

    pub(crate) fn base_commit(&self) -> &str {
        &self.base_commit
    }

    pub(crate) fn mutation_policy(&self) -> MutationPolicy {
        self.mutation_policy.clone()
    }

    pub(crate) fn sandbox(&self) -> ProcessSandboxMode {
        self.sandbox
    }

    #[cfg(test)]
    pub(crate) fn for_test(act: FencedCommandAct) -> Self {
        Self {
            base_commit: act.commit.clone(),
            sandbox: filed_sandbox(&act),
            act,
            repository: "/repo".into(),
            cell_request_id: "cell-request".into(),
            cell_attempt_id: "cell-attempt".into(),
            node_scratch: None,
            mutation_policy: MutationPolicy::PureVerdict,
            grant_record: GrantRecord::AlreadyGranted,
        }
    }

    /// [`Self::for_test`] as the named cell of an attempt.
    #[cfg(test)]
    pub(crate) fn for_test_cell(
        act: FencedCommandAct,
        cell_request_id: &str,
        cell_attempt_id: &str,
    ) -> Self {
        Self {
            cell_request_id: cell_request_id.into(),
            cell_attempt_id: cell_attempt_id.into(),
            ..Self::for_test(act)
        }
    }

    /// This act as its attempt's first cell, whose grant is recorded before
    /// it is sent.
    #[cfg(all(test, target_os = "macos"))]
    pub(crate) fn recording_its_grant(self) -> Self {
        Self {
            grant_record: GrantRecord::RecordBeforeSend(GrantMarker {
                attempt_id: self.cell_attempt_id.clone(),
                claim_id: "claim".into(),
            }),
            ..self
        }
    }

    /// Submit this act on the fleet's operator-act path, as the consumer
    /// does, on a task of its own.
    #[cfg(all(test, target_os = "macos"))]
    pub(crate) fn submitted_on_a_task(
        self,
        orch: Orchestrator,
    ) -> tokio::task::JoinHandle<(
        cairn_common::executor_protocol::CellRequest,
        cairn_common::executor_protocol::CellOutcome,
    )> {
        cairn_common::task::spawn(async move { orch.fleet.submit_operator_act(&orch, &self).await })
    }
}

/// How a run request's result names the confinement a run ran under.
pub(crate) fn confinement_phrase(sandbox: Option<ProcessSandboxMode>) -> &'static str {
    match sandbox {
        Some(ProcessSandboxMode::CredentialFloor) => ", under the credential floor",
        Some(ProcessSandboxMode::OperatorUnsandboxed) => ", with no sandbox",
        _ => "",
    }
}

/// The confinement an act runs under as filed: the operator credential floor
/// (outside the path fence, still unable to read Cairn's credentials), or no
/// sandbox when the filing asked for none.
pub(crate) fn filed_sandbox(act: &FencedCommandAct) -> ProcessSandboxMode {
    match act.sandbox {
        Some(FencedCommandSandbox::Unsandboxed) => ProcessSandboxMode::OperatorUnsandboxed,
        None => ProcessSandboxMode::CredentialFloor,
    }
}

/// The card shows the command in full, so it is bounded where a person can
/// still read every byte of it.
const MAX_COMMAND_BYTES: usize = 16 * 1024;

/// The containment a `fenced_command` executor must prove: an agent process
/// there is measured unable to read Cairn's operator credential.
pub(crate) fn credential_floor_envelope() -> WorkloadEnvelope {
    WorkloadEnvelope {
        process_class: ProcessClass::BatchSpawn,
        edges: vec![EdgeRequirement {
            edge: EdgeId::OperatorCredentialRead,
            maximum_disposition: MaximumDisposition::Refused,
        }],
    }
}

/// One executor as the act binds it, read from the live registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExecutorFloor {
    pub executor_id: String,
    pub device_id: String,
    pub name: String,
    pub os: String,
    pub online: bool,
    pub witness: ExecutorFloorWitness,
}

/// Why an executor cannot take the act, phrased for the agent and the card.
/// `deficiency` is what placement refused the floor for, when it got that far.
fn floor_refusal(
    name: &str,
    os: &str,
    disposition: Option<&EdgeDisposition>,
    deficiency: Option<&ContainmentDeficiency>,
) -> String {
    let measured = match disposition {
        None => "not measured".to_string(),
        Some(EdgeDisposition::Ambient { .. }) => {
            "ambient: an agent process there can read it".into()
        }
        Some(EdgeDisposition::Constrained { .. }) => "constrained, not refused".into(),
        Some(EdgeDisposition::Unmeasured { reason }) => format!("unmeasured ({reason})"),
        Some(EdgeDisposition::Refused { .. }) => match deficiency {
            Some(ContainmentDeficiency::FingerprintChanged) => format!(
                "refused, but an input that could widen it (its sandbox profile or mount table) changed since that measurement, so it no longer stands. {name}'s executor re-measures it on its own about a minute after the change settles; file again shortly"
            ),
            Some(deficiency) => format!(
                "refused, but that measurement is not current: {}",
                deficiency.describe()
            ),
            None => "refused, but that measurement is not current for this executor".into(),
        },
    };
    format!(
        "fenced_command is unavailable on {name} ({os}): its operator-credential floor is {measured}. \
         The act runs outside the path fence and is offered only where an agent process is measured \
         unable to read Cairn's credentials, which today means macOS executors. For a path this work \
         needs every time, ask for a declared writable path (cairn/7081) instead."
    )
}

/// Read one executor's identity and credential floor from an inspection.
pub(crate) fn floor_of(inspection: &ExecutorInspection) -> Result<ExecutorFloor, String> {
    let health = &inspection.health;
    let capabilities = &health.advertisement.capabilities;
    let name = inspection.name.clone();
    let os = capabilities.os.clone();
    let containment = capabilities
        .containment
        .as_ref()
        .ok_or_else(|| floor_refusal(&name, &os, None, None))?;
    let observation = containment
        .observations
        .iter()
        .find(|observation| observation.edge == EdgeId::OperatorCredentialRead);
    let disposition = observation.map(|observation| &observation.disposition);
    containment
        .satisfies(&credential_floor_envelope())
        .map_err(|refusal| floor_refusal(&name, &os, disposition, Some(&refusal.deficiency)))?;
    let observation = observation.ok_or_else(|| floor_refusal(&name, &os, None, None))?;
    let scope = observation
        .disposition
        .positive_scope()
        .ok_or_else(|| floor_refusal(&name, &os, disposition, None))?;
    Ok(ExecutorFloor {
        executor_id: health.identity.executor_id.clone(),
        device_id: health.identity.device_id.clone(),
        name,
        os,
        online: health.status == ExecutorHealthStatus::Online,
        witness: ExecutorFloorWitness {
            connection_generation: health.connection_generation,
            executor_build_id: containment.executor_build_id.clone(),
            boot_generation: containment.boot_generation.clone(),
            floor_fingerprint: scope.invalidation_fingerprint.digest.clone(),
            floor_measured_at_unix_ms: observation.observed_at_unix_ms,
        },
    })
}

/// The live floor of the executor with this stable id. An executor that is
/// not connected has no current measurement, so it cannot take the act.
pub(crate) fn executor_floor(
    orch: &Orchestrator,
    executor_id: &str,
) -> Result<ExecutorFloor, String> {
    let inspection = orch
        .fleet
        .inspect_executors(crate::fleet::unix_time_ms())
        .into_iter()
        .find(|inspection| inspection.health.identity.executor_id == executor_id)
        .ok_or_else(|| {
            format!(
                "fenced_command is unavailable: executor {} is not connected, so its credential floor has no current measurement",
                crate::fleet::management::public_name(orch, executor_id)
            )
        })?;
    floor_of(&inspection)
}

/// Normalize a repository-relative directory, refusing anything that could
/// leave the checkout. The repository root is the empty string.
pub(crate) fn normalize_cwd(cwd: Option<&str>) -> Result<String, String> {
    let Some(raw) = cwd.map(str::trim).filter(|cwd| !cwd.is_empty()) else {
        return Ok(String::new());
    };
    let outside = || {
        format!("fenced_command cwd `{raw}` must be a directory inside the checkout, relative to the repository root")
    };
    if raw.starts_with('/') || raw.starts_with('\\') || raw.contains('\0') || raw.contains(':') {
        return Err(outside());
    }
    let mut parts = Vec::new();
    for part in raw.split(['/', '\\']) {
        match part {
            "" | "." => {}
            ".." => return Err(outside()),
            part => parts.push(part),
        }
    }
    Ok(parts.join("/"))
}

/// The keys a `fenced_command` filing carries flat beside `kind` and
/// `rationale`.
const FLAT_KEYS: [&str; 7] = [
    "command", "declared", "params", "cwd", "timeout", "executor", "sandbox",
];

/// The one filing shape, as every refusal of a malformed filing quotes it.
pub(crate) const FLAT_SHAPE: &str = "a fenced_command filing is {kind:\"fenced_command\", command, rationale, cwd?, timeout?, executor?, sandbox?: \"none\"} or {kind:\"fenced_command\", declared, params?, rationale, executor?}, with the keys beside kind";

const DECLARED_TAKES_NO_SANDBOX: &str =
    "a declared fenced_command runs as its declaration says and takes no sandbox";

const NESTED_TARGET: &str =
    "a run request's keys sit beside kind; the nested target is the older spelling of the same filing";
const TIMEOUT_MS: &str = "a run request's timeout is `timeout`, in milliseconds like a run item's";
const CWD_ELSEWHERE: &str = "a run request's cwd is inside the checkout; a directory elsewhere is reached with cd, which the operator sees on the card";

/// Lift a `fenced_command` filing's flat keys into the structured `target`
/// the kind parses, so the shared filing record keeps refusing every stray
/// key. The older nested `target:{executor, command, cwd, timeoutMs}` means
/// exactly one flat filing, so it is mapped rather than refused, and a `cwd`
/// outside the checkout becomes a leading `cd` on the command. Each mapping
/// is returned as an adjustment for the reply. Other kinds pass untouched.
pub(crate) fn lift_filing(payload: &mut Value) -> Result<Vec<Adjustment>, String> {
    if payload.get("kind").and_then(Value::as_str) != Some(KIND) {
        return Ok(Vec::new());
    }
    let Some(filing) = payload.as_object_mut() else {
        return Ok(Vec::new());
    };
    let mut adjustments = Vec::new();
    if let Some(timeout) = filing.remove("timeoutMs") {
        if filing.get("timeout").is_some_and(|given| *given != timeout) {
            return Err(format!(
                "`timeout` and `timeoutMs` give different timeouts; give `timeout` alone. {FLAT_SHAPE}"
            ));
        }
        filing.insert("timeout".into(), timeout);
        adjustments.push(Adjustment::new(
            "payload.timeoutMs",
            "`timeoutMs`",
            "`timeout`",
            TIMEOUT_MS,
        ));
    }
    match filing.remove("target") {
        None | Some(Value::Null) => {}
        Some(Value::Object(nested)) => {
            for (key, value) in nested {
                let flat = if key == "timeoutMs" {
                    "timeout"
                } else {
                    key.as_str()
                };
                if !FLAT_KEYS.contains(&flat) {
                    return Err(format!(
                        "`target.{key}` is not a fenced_command key; {FLAT_SHAPE}"
                    ));
                }
                match filing.get(flat) {
                    Some(given) if *given != value => {
                        return Err(format!(
                            "`{flat}` and `target.{key}` give different values; give `{flat}` once, beside kind. {FLAT_SHAPE}"
                        ))
                    }
                    _ => {
                        filing.insert(flat.to_string(), value);
                    }
                }
            }
            adjustments.push(Adjustment::new(
                "payload.target",
                "nested `{executor, command, cwd, timeoutMs}`",
                "the same keys beside `kind`",
                NESTED_TARGET,
            ));
        }
        Some(other) => {
            return Err(format!(
                "fenced_command takes no `target` {other}; {FLAT_SHAPE}"
            ))
        }
    }
    if filing.contains_key("declared") && filing.contains_key("sandbox") {
        return Err(DECLARED_TAKES_NO_SANDBOX.into());
    }
    if let Some(cwd) = filing
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|cwd| cwd.starts_with('/') || cwd.starts_with('~'))
        .map(str::to_string)
    {
        if filing.contains_key("declared") {
            return Err(format!(
                "a declared fenced_command runs its declaration's command as written, from the checkout root, so it takes no cwd (`{cwd}` was given)"
            ));
        }
        if let Some(command) = filing.get("command").and_then(Value::as_str) {
            let quoted = quote_directory(&cwd);
            // Its own statement, so a failed `cd` ends the script before any
            // part of the command runs; `cd x && a; b` would still run `b`
            // in the checkout.
            let command = format!("cd {quoted} || exit\n{command}");
            filing.insert("command".into(), Value::String(command));
            filing.remove("cwd");
            adjustments.push(Adjustment::new(
                "payload.cwd",
                format!("`{cwd}`"),
                format!(
                    "a first line `cd {quoted} || exit` on the command, run from the checkout root"
                ),
                CWD_ELSEWHERE,
            ));
        }
    }
    let target: serde_json::Map<String, Value> = FLAT_KEYS
        .iter()
        .filter_map(|key| filing.remove(*key).map(|value| (key.to_string(), value)))
        .collect();
    if !target.is_empty() {
        filing.insert("target".into(), Value::Object(target));
    }
    Ok(adjustments)
}

/// `directory` as one shell word that still expands a leading `~` or
/// `~user`, so `~/my dir` reaches the operator's home.
fn quote_directory(directory: &str) -> String {
    let (home, rest) = match directory.strip_prefix('~') {
        Some(after) => {
            let user_end = after.find('/').unwrap_or(after.len());
            let user = &after[..user_end];
            if user
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
            {
                // The slash ending the tilde prefix stays unquoted, or bash
                // would not expand it.
                let prefix_end = (user_end + 2).min(directory.len());
                (&directory[..prefix_end], &directory[prefix_end..])
            } else {
                ("", directory)
            }
        }
        None => ("", directory),
    };
    let plain = |text: &str| {
        text.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || matches!(c, '/' | '.' | '_' | '-' | '+' | ',' | '@' | '%' | ':')
        })
    };
    if rest.is_empty() || plain(rest) {
        format!("{home}{rest}")
    } else {
        format!("{home}'{}'", rest.replace('\'', "'\\''"))
    }
}

/// What a filing asks for: one exact command, or a project-declared one by
/// name. The two shapes never combine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FilingTarget {
    Raw(FencedCommandTarget),
    Declared(DeclaredCommandTarget),
}

/// Parse and validate what the agent asked for, after [`lift_filing`]. Pure:
/// no registry or branch state is consulted here.
pub(crate) fn parse_target(raw: Option<&Value>) -> Result<FilingTarget, String> {
    let shape = format!("fenced_command needs a command: {FLAT_SHAPE}");
    let raw = raw.ok_or(shape.clone())?;
    if raw.get("declared").is_some() {
        let declared = "a declared fenced_command target is {declared, params, executor?}";
        let target: DeclaredCommandTarget =
            serde_json::from_value(raw.clone()).map_err(|error| format!("{declared}: {error}"))?;
        if target.declared.trim().is_empty() {
            return Err("fenced_command `declared` names no approved command".into());
        }
        if target
            .executor
            .as_deref()
            .is_some_and(|executor| executor.trim().is_empty())
        {
            return Err("fenced_command `executor` is blank; omit it to let Cairn choose".into());
        }
        return Ok(FilingTarget::Declared(target));
    }
    let target: FencedCommandTarget =
        serde_json::from_value(raw.clone()).map_err(|error| format!("{shape} ({error})"))?;
    if target.command.trim().is_empty() {
        return Err("fenced_command requires a nonblank command".into());
    }
    if target.command.len() > MAX_COMMAND_BYTES || target.command.contains('\0') {
        return Err(format!(
            "fenced_command command must be at most {MAX_COMMAND_BYTES} bytes with no NUL; the operator reads every byte of it"
        ));
    }
    if target
        .executor
        .as_deref()
        .is_some_and(|executor| executor.trim().is_empty())
    {
        return Err(
            "fenced_command `executor` is blank; omit it for the operator's desktop machine".into(),
        );
    }
    match target.timeout {
        Some(0) => return Err("fenced_command timeout must be positive milliseconds".into()),
        Some(timeout) if timeout > u64::from(RUN_BATCH_CEILING_MS) => {
            return Err(format!(
                "fenced_command timeout {timeout} ms exceeds the batch ceiling of {RUN_BATCH_CEILING_MS} ms"
            ))
        }
        _ => {}
    }
    Ok(FilingTarget::Raw(target))
}

/// Whether the filer's own `run` could already run this command, which makes
/// the operator's press needless. Only what is exact before running counts:
/// path-level denials are seen only after a run, so every other command is
/// `Fenced` and the instructions say to try `run` first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RunPosture {
    Fenced,
    /// The run's fence is `allow`. Carries the desktop executor's public name,
    /// which is where this request would have run.
    FenceAllows {
        desktop: String,
    },
    DeclaredCheck,
    AcceptedDevCommand,
}

impl RunPosture {
    fn refusal(&self) -> Option<String> {
        match self {
            Self::Fenced => None,
            Self::FenceAllows { desktop } => Some(format!(
                "Your fence is `allow` for this run, so nothing stops `run` from running this command: run it with `run`; no operator request is needed. `run` confines it the same way this request would (only Cairn's credentials are out of reach). Two differences: this request runs on the operator's desktop machine, so give the batch `executor:{{name:\"{desktop}\"}}` to run there too; and `run` sets the operator's login-shell PATH but no other login-shell variable, so export any other variable the command needs inside the command itself. If `run` failed with a sandbox refusal such as `Cannot run while sandboxed`, file this again with `sandbox:\"none\"`."
            )),
            Self::DeclaredCheck => Some(format!(
                "{} Nothing was filed.",
                offer::DECLARED_CHECK_RUNS_AS_CHECK
            )),
            Self::AcceptedDevCommand => Some(
                "This command is a dev command the operator already accepted for this project, which `run` launches outside the fence: run it with `run`; no operator request is needed. Nothing was filed."
                    .into(),
            ),
        }
    }
}

/// Everything a raw filing's act is frozen from, gathered from the live run,
/// fleet and project. Separate from [`derive_act`] so the act's derivation is
/// pure.
#[derive(Debug, Clone)]
pub(crate) struct FilingContext {
    /// The floor of the executor the act would run on, or why it cannot.
    pub floor: Result<ExecutorFloor, String>,
    pub project_id: String,
    /// The filing run's branch and its head.
    pub branch: String,
    pub commit: String,
    /// The requesting agent's home URI.
    pub node: String,
    pub posture: RunPosture,
}

/// The act a raw filing freezes. A command `run` could already run is refused
/// first, then a cwd outside the checkout, then an executor that cannot take
/// the act. A filing with no sandbox is never one `run` could run: `run`,
/// checks and accepted dev commands all run under the credential floor's
/// profile, which is what refused it.
pub(crate) fn derive_act(
    target: FencedCommandTarget,
    context: FilingContext,
) -> Result<FencedCommandAct, String> {
    if let Some(refusal) = context
        .posture
        .refusal()
        .filter(|_| target.sandbox.is_none())
    {
        return Err(refusal);
    }
    let cwd = normalize_cwd(target.cwd.as_deref())?;
    let floor = context.floor?;
    Ok(FencedCommandAct {
        executor_id: floor.executor_id,
        device_id: floor.device_id,
        project_id: context.project_id,
        branch: context.branch,
        commit: context.commit,
        cwd,
        command: target.command,
        timeout_ms: target.timeout.unwrap_or(u64::from(RUN_BATCH_CEILING_MS)),
        node: context.node,
        sandbox: target.sandbox,
        declaration: None,
    })
}

/// The run posture of `command` for the filing run: its fence mode, then the
/// project's declared checks and accepted dev commands, both read from the
/// project's canonical checkout as `run` reads them.
async fn run_posture(
    orch: &Orchestrator,
    run_id: &str,
    project_id: &str,
    command: &str,
) -> RunPosture {
    use crate::authorization::fence::resolve_fence_policy;
    if matches!(
        resolve_fence_policy(orch, Some(run_id)).await,
        Some(crate::models::Fence::Allow)
    ) {
        return RunPosture::FenceAllows {
            desktop: crate::fleet::management::public_name(orch, crate::fleet::desktop_executor()),
        };
    }
    let repository = crate::projects::crud::resolve_local_repo_path_and_key(&orch.db, project_id)
        .await
        .ok()
        .and_then(|(path, _key)| path)
        .unwrap_or_default();
    if crate::runs::batches::sandbox_policy::is_declared_check(
        orch,
        project_id,
        &repository,
        command,
    )
    .await
    {
        return RunPosture::DeclaredCheck;
    }
    let accepted = crate::config::settings::load_accepted_fence_commands(&orch.config_dir)
        .remove(project_id)
        .unwrap_or_default();
    let terminals = match crate::config::project_source_context::ProjectSourceContext::load_in(
        &orch.db.local,
        &orch.config_dir,
        project_id,
    )
    .await
    {
        Ok(context) => crate::config::project_settings::load_terminal_commands(&context.source()),
        Err(error) => {
            log::warn!("project {project_id}'s terminal shortcuts are unavailable: {error}");
            Vec::new()
        }
    };
    let classified = cairn_common::shell_words::command_for_classification(command);
    if crate::config::dev_commands::resolve_carveouts(&classified, &terminals, &accepted).unconfined
    {
        return RunPosture::AcceptedDevCommand;
    }
    RunPosture::Fenced
}

/// Freeze the act a filing names: for a raw command, the run's own branch
/// head, the executor's registry identity (the operator's desktop machine when
/// the filing names none), and a cwd inside the checkout; for a declared one,
/// what [`declared::freeze`] reads at the default branch's tip. Refuses before
/// anything is persisted when `run` could run the command itself or the
/// executor's floor is not measured refused.
pub(crate) async fn freeze(
    orch: &Orchestrator,
    request: &CallbackRequest,
    raw: Option<&Value>,
) -> Result<FencedCommandAct, String> {
    let target = match parse_target(raw)? {
        FilingTarget::Declared(target) => return declared::freeze(orch, request, target).await,
        FilingTarget::Raw(target) => target,
    };
    let floor = match target.executor.as_deref() {
        Some(reference) => crate::fleet::management::resolve_executor_reference(orch, reference),
        None => Ok(crate::fleet::desktop_executor().to_string()),
    }
    .and_then(|executor_id| executor_floor(orch, &executor_id));
    let agent = crate::callback::run_context::authenticated_agent(&orch.db, request).await?;
    let resolution = crate::runs::branch::resolve_current_for_read(orch, request).await?;
    let posture = run_posture(orch, &agent.run_id, &resolution.project_id, &target.command).await;
    // Counted from the log: how often agents file what `run` could already run.
    let refused = match posture {
        _ if target.sandbox.is_some() => None,
        RunPosture::Fenced => None,
        RunPosture::FenceAllows { .. } => Some("fence_allow"),
        RunPosture::DeclaredCheck => Some("declared_check"),
        RunPosture::AcceptedDevCommand => Some("accepted_dev_command"),
    };
    if let Some(reason) = refused {
        log::info!(
            "fenced_command: refused filing ({reason}) from {} in project {}",
            agent.home,
            resolution.project_id
        );
    }
    derive_act(
        target,
        FilingContext {
            floor,
            project_id: resolution.project_id,
            branch: resolution.rev,
            commit: resolution.commit_id,
            node: agent.home,
            posture,
        },
    )
}

/// The canonical stored target: one encoding, so the store, the digest and
/// the coalescing key all name the same bytes.
pub fn encode_act(act: &FencedCommandAct) -> Result<String, String> {
    serde_json::to_string(act)
        .map_err(|error| format!("fenced_command act is unencodable: {error}"))
}

pub fn decode_act(target: Option<&str>) -> Result<FencedCommandAct, String> {
    let target = target.ok_or("fenced_command request has no frozen act")?;
    let act: FencedCommandAct = serde_json::from_str(target)
        .map_err(|error| format!("fenced_command frozen act is unreadable: {error}"))?;
    if encode_act(&act)? != target {
        return Err("fenced_command frozen act is not in canonical form".into());
    }
    Ok(act)
}

/// Two filings coalesce exactly when their frozen acts are equal.
pub(crate) fn coalescing_key(encoded: &str) -> String {
    use sha2::Digest;
    format!("{KIND}:{:x}", sha2::Sha256::digest(encoded.as_bytes()))
}

/// The requesting node's open scratch, if it has one and the act carries it.
/// Never creates one. A declared act runs the default branch's own scripts,
/// not the filer's files, so it carries no scratch and runs with a private
/// `$TMPDIR`.
pub(crate) async fn node_scratch_now(
    orch: &Orchestrator,
    act: &FencedCommandAct,
) -> Result<Option<crate::node_scratch::NodeScratch>, String> {
    if act.declaration.is_some() {
        return Ok(None);
    }
    crate::node_scratch::owner::open_by_uri(&orch.db.local, &act.node)
        .await
        .map_err(|error| format!("the requesting node's $TMPDIR is unreadable: {error}"))
}

/// Legacy acceptances can only recover a nonempty accepted head belonging
/// to one extant scratch that demonstrably preceded the approval.
pub(super) async fn recover_legacy_inputs(
    orch: &Orchestrator,
    acceptance: &cairn_common::requests::RequestAcceptance,
) -> Result<(), (cairn_common::requests::HeldRunInputFailure, String)> {
    use crate::storage::RowExt;
    use cairn_common::requests::HeldRunInputFailure as Failure;
    use cairn_db::{storage::requests as store, turso::params};
    let db = &orch.db.local;
    let temporary =
        |error: crate::storage::DbError| (Failure::TemporarySyncFailure, error.to_string());
    if store::held_run_inputs(db, &acceptance.attempt_id)
        .await
        .map_err(temporary)?
        .is_some()
    {
        return Ok(());
    }
    let accepted = acceptance.fenced_command.as_ref().ok_or_else(|| {
        (
            Failure::ScratchMissing,
            "the old approval names no scratch".into(),
        )
    })?;
    let head = accepted.scratch_head.as_deref().ok_or_else(|| {
        (
            Failure::ScratchMissing,
            "the old approval did not distinguish an empty scratch from no scratch".into(),
        )
    })?;
    let scratches = db
        .query_all(
            "SELECT id,head_seq FROM node_scratches
         WHERE owner_uri=?1 AND project_id=?2 AND head_commit=?3
           AND created_at<?4 AND closed_at IS NULL LIMIT 2",
            params![
                crate::node_scratch::owner::node_uri(&accepted.act.node),
                accepted.act.project_id.as_str(),
                head,
                acceptance.accepted_at.saturating_mul(1000)
            ],
            |row| Ok((row.text(0)?, row.i64(1)?.max(0) as u64)),
        )
        .await
        .map_err(temporary)?;
    let [(id, sequence)] = scratches.as_slice() else {
        return Err((
            Failure::ScratchMissing,
            "the old approval's exact scratch is not identifiable".into(),
        ));
    };
    let inputs = store::HeldRunInputs {
        request_id: acceptance.request_ids[0].clone(),
        root_attempt_id: acceptance.attempt_id.clone(),
        local_issue: None,
        project_id: accepted.act.project_id.clone(),
        commit: accepted.act.commit.clone(),
        scratch: Some(store::HeldRunScratch {
            id: id.clone(),
            head: Some(head.into()),
            sequence: *sequence,
        }),
    };
    let repo = crate::runs::branch::project_repository_path(orch, &inputs.project_id)
        .await
        .map_err(|error| (Failure::CommitUnavailable, error.to_string()))?;
    let pin = commit_pin::stage(
        &repo,
        &inputs.request_id,
        &inputs.root_attempt_id,
        &inputs.commit,
    )
    .await
    .map_err(|error| (Failure::CommitUnavailable, error))?;
    let db = db.clone();
    cairn_common::task::spawn(async move {
        let _pin = pin;
        store::install_legacy_run_inputs(&db, &inputs).await
    })
    .await
    .map_err(|error| (Failure::TemporarySyncFailure, error.to_string()))?
    .map_err(temporary)
}

/// The facts the card renders, and the witness an acceptance freezes. Any
/// error is why the request cannot be accepted now, published as an
/// unavailable facts version.
pub(crate) async fn facts(orch: &Orchestrator, target: Option<&str>) -> Result<ActorFacts, String> {
    let act = decode_act(target)?;
    let floor = available_floor(orch, &act)?;
    let scratch_head = node_scratch_now(orch, &act)
        .await?
        .and_then(|scratch| scratch.head_commit);
    let read_alternative = read_alternative::for_act(orch, &act).await;
    facts_with_floor(orch, act, floor, scratch_head, read_alternative)
}

pub(super) fn facts_for_held_inputs(
    orch: &Orchestrator,
    target: Option<&str>,
    scratch_head: Option<String>,
) -> Result<ActorFacts, String> {
    let act = decode_act(target)?;
    let floor = available_floor(orch, &act)?;
    facts_with_floor(orch, act, floor, scratch_head, None)
}

fn available_floor(orch: &Orchestrator, act: &FencedCommandAct) -> Result<ExecutorFloor, String> {
    let floor = executor_floor(orch, &act.executor_id)?;
    if floor.device_id != act.device_id {
        return Err(format!(
            "{} now presents a different device than the one this request was filed for, and the act is frozen to that device. Nothing will make it acceptable; decline it or have it filed again",
            floor.name
        ));
    }
    if !floor.online {
        return Err(format!(
            "{} is not online; the request can be accepted once it reconnects",
            floor.name
        ));
    }
    Ok(floor)
}

fn facts_with_floor(
    orch: &Orchestrator,
    act: FencedCommandAct,
    floor: ExecutorFloor,
    scratch_head: Option<String>,
    read_alternative: Option<String>,
) -> Result<ActorFacts, String> {
    let mut document = card(
        &act,
        &floor,
        orch.fleet.compile_slot_width(&floor.executor_id),
    );
    document.read_alternative = read_alternative;
    Ok(ActorFacts {
        upstream_contribution: None,
        document: serde_json::to_value(document)
            .map_err(|error| format!("fenced_command facts are unencodable: {error}"))?,
        running_version: None,
        main_commit: None,
        candidate_commit: None,
        base_commit: None,
        policy_project_id: None,
        drain: None,
        fenced_command: Some(FencedCommandAcceptance {
            act,
            witness: floor.witness,
            scratch_head,
        }),
    })
}

/// The card for `act` on `floor`. A raw command's card carries no consequence
/// sentence: its command, machine and commit lines are the whole of it. The
/// requesting node's scratch is not printed: the card cannot show its
/// contents, so its row says only that the act runs what it holds at the press.
/// `slot_width` is the compile slot width the machine last announced.
fn card(
    act: &FencedCommandAct,
    floor: &ExecutorFloor,
    slot_width: Option<u32>,
) -> FencedCommandFacts {
    FencedCommandFacts {
        executor: FencedCommandExecutorFacts {
            name: floor.name.clone(),
            os: floor.os.clone(),
            executor_id: floor.executor_id.clone(),
            device_id: floor.device_id.clone(),
            credential_floor: "refused".into(),
        },
        commit: FencedCommandCommitFacts {
            id: act.commit.clone(),
            branch: act.branch.clone(),
            diff_uri: format!("{}/diff", act.node),
        },
        cwd: act.cwd.clone(),
        command: act.command.clone(),
        interpreter: crate::fleet::operator_act::OPERATOR_ACT_INTERPRETER
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .into(),
        sandbox: Some(filed_sandbox(act)),
        timeout_ms: act.timeout_ms,
        node: act.node.clone(),
        consequence: act
            .declaration
            .as_ref()
            .map(|declared| declared::card_consequence(act, declared, &floor.name)),
        declaration: act.declaration.clone(),
        alone: alone(act, &floor.name, slot_width),
        read_alternative: None,
    }
}

/// Whether `act`'s command will hold `machine` alone, in the executor's own
/// verdict (`build_jobs::ShellJobs::runs_alone`) and the hold's own wording
/// (`AloneReason::consequence`), at the compile slot width the machine last
/// announced. The executor decides at launch from its own width; without a
/// width, a literal count proves no fit and the note says it runs alone.
pub(crate) fn alone(
    act: &FencedCommandAct,
    machine: &str,
    slot_width: Option<u32>,
) -> Option<FencedCommandAlone> {
    use cairn_common::executor_protocol::{build_jobs::ShellJobs, AloneReason};
    let read = ShellJobs::of(&act.command);
    let hold = read.runs_alone(slot_width)?;
    let (reason, cause) = match (hold, read, slot_width) {
        (AloneReason::CommandSetsJobs, ShellJobs::AtMost(jobs), Some(width)) => (
            FencedCommandAloneReason::CommandSetsJobs,
            format!("it sets cargo's build jobs to {jobs}, more than its {width}-job compile slot"),
        ),
        (AloneReason::CommandSetsJobs, ..) => (
            FencedCommandAloneReason::CommandSetsJobs,
            "it sets cargo's build jobs itself".to_string(),
        ),
        // A filed command states no admission, so no caller hold applies.
        (AloneReason::CallerStated, ..) => return None,
    };
    Some(FencedCommandAlone {
        reason,
        sentence: format!(
            "Runs alone on {machine}: {cause}, so {} there.",
            hold.consequence()
        ),
    })
}

/// What a filer can do about a command that will run alone.
pub(crate) const ALONE_WAY_OUT: &str = "To share the machine, drop the jobs setting (the executor sets cargo's jobs to the slot's width) or write it as a plain number within that width, or withdraw it and build elsewhere.";

#[cfg(test)]
mod alone_tests {
    use super::*;

    fn act(command: &str) -> FencedCommandAct {
        FencedCommandAct {
            executor_id: "exec".into(),
            device_id: "device".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: command.into(),
            timeout_ms: 3 * 60 * 60 * 1000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: None,
            declaration: None,
        }
    }

    #[test]
    fn a_command_that_sets_cargos_jobs_is_named_as_running_alone() {
        let alone = alone(
            &act("CARGO_BUILD_JOBS=6 nice -n 10 cargo build --release"),
            "local",
            None,
        )
        .unwrap();
        assert_eq!(alone.reason, FencedCommandAloneReason::CommandSetsJobs);
        assert_eq!(
            alone.sentence,
            "Runs alone on local: it sets cargo's build jobs itself, so compile-class and unclassified work wait until it ends there."
        );
        assert_eq!(alone_for("cargo build --release"), None);
        assert_eq!(alone_for("date; ls; tail -n 20 log"), None);
    }

    fn alone_for(command: &str) -> Option<FencedCommandAlone> {
        alone(&act(command), "local", None)
    }

    /// The machine's announced slot width decides whether a literal count
    /// fits, as the executor will at launch; an unknown width proves no fit.
    #[test]
    fn a_literal_count_is_named_alone_only_where_it_outgrows_the_machines_slot() {
        let specimen = act("CARGO_BUILD_JOBS=6 nice -n 10 cargo build --release");
        assert_eq!(alone(&specimen, "local", Some(14)), None);
        assert_eq!(alone(&specimen, "local", Some(6)), None);
        assert_eq!(
            alone(&specimen, "small", Some(4)).unwrap().sentence,
            "Runs alone on small: it sets cargo's build jobs to 6, more than its 4-job compile slot, so compile-class and unclassified work wait until it ends there."
        );
        assert!(alone(&specimen, "local", None).is_some());
        assert_eq!(
            alone(&act("cargo build -j $N"), "local", Some(64))
                .unwrap()
                .sentence,
            "Runs alone on local: it sets cargo's build jobs itself, so compile-class and unclassified work wait until it ends there."
        );
    }
}

pub(crate) const SCRATCH_MOVED: &str = "the requesting node's $TMPDIR changed since this was accepted (a batch of that node wrote to it); nothing ran. The card is current; accept again to run what it holds now";

/// Whether the machine and scratch standing now are the ones accepted. The
/// branch is deliberately not compared: the cell checks out the frozen commit,
/// so what runs is what the operator reviewed however the branch has moved.
fn check_live(
    accepted: &FencedCommandAcceptance,
    floor: &ExecutorFloor,
    scratch_head: Option<&str>,
) -> Result<(), String> {
    check_machine(accepted, floor)?;
    if scratch_head != accepted.scratch_head.as_deref() {
        return Err(SCRATCH_MOVED.into());
    }
    Ok(())
}

/// Whether the machine standing now is the one accepted: the same device, on
/// the same connection, with the same credential-floor measurement, online.
pub(crate) fn check_machine(
    accepted: &FencedCommandAcceptance,
    floor: &ExecutorFloor,
) -> Result<(), String> {
    if floor.device_id != accepted.act.device_id {
        return Err("executor identity changed since acceptance; nothing ran".into());
    }
    if floor.witness != accepted.witness {
        let ExecutorFloorWitness {
            connection_generation,
            executor_build_id,
            boot_generation,
            floor_fingerprint,
            floor_measured_at_unix_ms,
        } = &accepted.witness;
        let now = &floor.witness;
        let moved: Vec<&str> = [
            (
                connection_generation != &now.connection_generation,
                "it reconnected",
            ),
            (
                executor_build_id != &now.executor_build_id,
                "its executor build changed",
            ),
            (boot_generation != &now.boot_generation, "it restarted"),
            (
                floor_fingerprint != &now.floor_fingerprint
                    || floor_measured_at_unix_ms != &now.floor_measured_at_unix_ms,
                "its credential floor was re-measured",
            ),
        ]
        .into_iter()
        .filter_map(|(changed, what)| changed.then_some(what))
        .collect();
        return Err(format!(
            "{} changed since acceptance ({}); nothing ran, and the operator must accept again",
            floor.name,
            moved.join(", ")
        ));
    }
    if !floor.online {
        return Err(format!("{} is not online; nothing ran", floor.name));
    }
    Ok(())
}

/// The act and witness this request accepted, unchanged against the registry
/// and the node's scratch now. Every refusal here is before any effect.
pub(crate) async fn recheck_live(
    orch: &Orchestrator,
    accepted: &FencedCommandAcceptance,
) -> Result<ExecutorFloor, String> {
    let floor = executor_floor(orch, &accepted.act.executor_id)?;
    let scratch = node_scratch_now(orch, &accepted.act).await?;
    check_live(
        accepted,
        &floor,
        scratch
            .as_ref()
            .and_then(|scratch| scratch.head_commit.as_deref()),
    )?;
    Ok(floor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn accepted_act() -> FencedCommandAcceptance {
        FencedCommandAcceptance {
            act: act("make", "cairn://p/p/1/1/builder"),
            witness: ExecutorFloorWitness {
                connection_generation: 4,
                executor_build_id: "build-9".into(),
                boot_generation: "boot-1".into(),
                floor_fingerprint: "f".repeat(64),
                floor_measured_at_unix_ms: 1,
            },
            scratch_head: Some("c".repeat(40)),
        }
    }

    fn live(accepted: &FencedCommandAcceptance) -> ExecutorFloor {
        ExecutorFloor {
            executor_id: accepted.act.executor_id.clone(),
            device_id: accepted.act.device_id.clone(),
            name: "mac".into(),
            os: "macos".into(),
            online: true,
            witness: accepted.witness.clone(),
        }
    }

    #[test]
    fn the_claim_refuses_a_changed_device_measurement_connection_or_scratch() {
        let accepted = accepted_act();
        let head = "c".repeat(40);
        assert!(check_live(&accepted, &live(&accepted), Some(&head)).is_ok());

        let mut other_device = live(&accepted);
        other_device.device_id = "device-2".into();
        assert!(check_live(&accepted, &other_device, Some(&head))
            .unwrap_err()
            .contains("executor identity changed"));

        let mut reconnected = live(&accepted);
        reconnected.witness.connection_generation = 5;
        let mut remeasured = live(&accepted);
        remeasured.witness.floor_fingerprint = "0".repeat(64);
        let mut rebuilt = live(&accepted);
        rebuilt.witness.executor_build_id = "build-10".into();
        for moved in [reconnected, remeasured, rebuilt] {
            let error = check_live(&accepted, &moved, Some(&head)).unwrap_err();
            assert!(error.contains("must accept again"), "{error}");
            assert!(!error.contains("()"), "names what moved: {error}");
        }

        let mut offline = live(&accepted);
        offline.online = false;
        assert!(check_live(&accepted, &offline, Some(&head))
            .unwrap_err()
            .contains("not online"));

        assert_eq!(
            check_live(&accepted, &live(&accepted), Some(&"d".repeat(40))).unwrap_err(),
            SCRATCH_MOVED
        );
        assert_eq!(
            check_live(&accepted, &live(&accepted), None).unwrap_err(),
            SCRATCH_MOVED
        );
        let mut empty = accepted_act();
        empty.scratch_head = None;
        assert!(check_live(&empty, &live(&empty), None).is_ok());
    }

    /// A raw command's card says nothing beyond its command, machine and
    /// commit; only a declared command's card carries a consequence sentence.
    #[test]
    fn only_a_declared_card_carries_a_consequence() {
        let accepted = accepted_act();
        let raw = card(&accepted.act, &live(&accepted), None);
        assert_eq!(raw.consequence, None);
        let encoded = serde_json::to_value(&raw).unwrap();
        assert!(encoded.get("consequence").is_none(), "{encoded}");

        let mut declared = accepted.act.clone();
        declared.declaration = Some(cairn_common::requests::DeclaredAct {
            name: "bump".into(),
            label: "Bump the version".into(),
            consequence: "Lands 1.2.4.".into(),
            params: vec![],
            defined_by_commit: "b".repeat(40),
            declaration_digest: "e".repeat(64),
            lands: None,
            then: None,
            action: None,
        });
        let consequence = card(&declared, &live(&accepted), None).consequence.unwrap();
        assert!(
            consequence.starts_with("Lands 1.2.4. Runs agent/x's own `bump` once on mac"),
            "{consequence}"
        );

        // An action's card says what it starts and where that builds, and
        // that acceptance runs no shell command.
        let mut action = declared.clone();
        if let Some(declared) = action.declaration.as_mut() {
            declared.consequence = "Publishes 1.2.4.".into();
            declared.action = Some(cairn_common::requests::DeclaredPublish {
                kind: "desktopRelease".into(),
                version: "1.2.4".into(),
                rehearsal: false,
                channel: None,
                release_version: None,
            });
        }
        let consequence = card(&action, &live(&accepted), None).consequence.unwrap();
        assert!(
            consequence.starts_with("Publishes 1.2.4. Starts ")
                && consequence.contains("desktopRelease 1.2.4 when you accept")
                && consequence.contains("The release builds on Cairn's publisher machines")
                && consequence.contains("no shell command runs on acceptance"),
            "{consequence}"
        );

        // A rehearsal's card says nothing is published.
        if let Some(declared) = action.declaration.as_mut() {
            declared.consequence = "Rehearses 1.2.4.".into();
            declared.action.as_mut().unwrap().rehearsal = true;
        }
        let consequence = card(&action, &live(&accepted), None).consequence.unwrap();
        assert!(
            consequence.contains("Starts a rehearsal of ")
                && consequence.contains("in shadow mode and publishes nothing")
                && !consequence.contains("The release builds"),
            "{consequence}"
        );

        // A rehearsal of main names the snapshot it builds, not a version.
        if let Some(declared) = action.declaration.as_mut() {
            declared.consequence = "Rehearses main.".into();
            declared.action.as_mut().unwrap().version = "main".into();
        }
        let consequence = card(&action, &live(&accepted), None).consequence.unwrap();
        let snapshot = format!("{}@{}", action.branch, "b".repeat(12));
        assert!(
            consequence.contains(&format!(
                "Starts a rehearsal of {}'s desktopRelease at {snapshot}, at the version that commit's package.json names"
            , action.project_id))
                && consequence.contains("publishes nothing")
                && !consequence.contains("desktopRelease main"),
            "{consequence}"
        );
    }

    #[test]
    fn the_scratch_head_is_part_of_what_an_acceptance_binds() {
        let accepted = accepted_act();
        let mut other = accepted_act();
        other.scratch_head = Some("d".repeat(40));
        let digest = |fenced: &FencedCommandAcceptance| {
            crate::operator_requests::registry::act_digest(
                cairn_common::requests::RequestKind::FencedCommand,
                Some("target"),
                Some(fenced),
                None,
            )
        };
        assert_ne!(digest(&accepted), digest(&other));
    }

    #[test]
    fn cwd_stays_inside_the_checkout() {
        assert_eq!(normalize_cwd(None).unwrap(), "");
        assert_eq!(normalize_cwd(Some(" . ")).unwrap(), "");
        assert_eq!(
            normalize_cwd(Some("src-tauri/./os/")).unwrap(),
            "src-tauri/os"
        );
        for outside in [
            "/tmp",
            "..",
            "a/../../b",
            "C:\\Users",
            "\\\\server\\share",
            "a/..",
        ] {
            assert!(normalize_cwd(Some(outside)).is_err(), "{outside}");
        }
    }

    /// A payload lifted as the filing path lifts it, and the target it parses to.
    fn lifted(mut payload: Value) -> (Result<FilingTarget, String>, Vec<Adjustment>) {
        match lift_filing(&mut payload) {
            Ok(adjustments) => (parse_target(payload.get("target")), adjustments),
            Err(error) => (Err(error), Vec::new()),
        }
    }

    fn filing(extra: Value) -> Value {
        let mut payload = json!({"kind":"fenced_command","rationale":"r"});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        payload
    }

    #[test]
    fn the_target_is_typed_bounded_and_never_carries_a_commit() {
        let (ok, _) = lifted(filing(json!({"command":"ls"})));
        assert!(matches!(
            ok.unwrap(),
            FilingTarget::Raw(FencedCommandTarget {
                sandbox: None,
                timeout: None,
                executor: None,
                ..
            })
        ));
        for forged in ["commit", "executorId", "deviceId", "node", "branch"] {
            let mut raw = json!({"command":"ls"});
            raw[forged] = json!("forged");
            assert!(parse_target(Some(&raw)).is_err(), "{forged}");
        }
        assert!(lifted(filing(json!({"command":"  "}))).0.is_err());
        assert!(parse_target(Some(&json!("ls"))).is_err());
        let (missing, _) = lifted(filing(json!({})));
        assert!(missing.unwrap_err().contains("command, rationale"));
        assert!(lifted(filing(json!({"command":"ls","timeout":0})))
            .0
            .is_err());
        let over = u64::from(RUN_BATCH_CEILING_MS) + 1;
        assert!(lifted(filing(json!({"command":"ls","timeout":over})))
            .0
            .is_err());
        let blank = lifted(filing(json!({"command":"ls","executor":" "}))).0;
        assert!(blank.unwrap_err().contains("omit it"));
        let long = "x".repeat(MAX_COMMAND_BYTES + 1);
        assert!(lifted(filing(json!({ "command": long }))).0.is_err());
        // A raw command and a declared name never combine.
        assert!(lifted(filing(json!({"command":"ls","declared":"bump"})))
            .0
            .is_err());
    }

    /// The older nested target names exactly one flat filing, so it is mapped
    /// and reported; only a flat and a nested key that disagree are refused.
    #[test]
    fn a_nested_target_is_mapped_and_reported() {
        let (target, adjustments) = lifted(filing(json!({"target":{
            "executor":"local","command":"ls","cwd":"src","timeoutMs":5_000
        }})));
        assert_eq!(
            target.unwrap(),
            FilingTarget::Raw(FencedCommandTarget {
                executor: Some("local".into()),
                command: "ls".into(),
                cwd: Some("src".into()),
                sandbox: None,
                timeout: Some(5_000),
            })
        );
        assert_eq!(adjustments.len(), 1);
        assert!(adjustments[0].to_string().contains("`payload.target`"));
        // A flat key repeating the nested one's value is the same filing.
        let (same, _) = lifted(filing(json!({"command":"ls","target":{"command":"ls"}})));
        assert!(same.is_ok());
        let (flat_timeout, adjustments) = lifted(filing(json!({"command":"ls","timeoutMs":9})));
        assert!(matches!(
            flat_timeout.unwrap(),
            FilingTarget::Raw(FencedCommandTarget {
                sandbox: None,
                timeout: Some(9),
                ..
            })
        ));
        assert!(adjustments[0].to_string().contains("`timeoutMs`"));
    }

    #[test]
    fn conflicting_flat_and_nested_values_are_refused() {
        let error = lifted(filing(
            json!({"command":"ls","target":{"command":"pwd","executor":"local"}}),
        ))
        .0
        .unwrap_err();
        assert!(error.contains("different values"), "{error}");
        let error = lifted(filing(json!({"command":"ls","timeout":1,"timeoutMs":2})))
            .0
            .unwrap_err();
        assert!(error.contains("different timeouts"), "{error}");
        let error = lifted(filing(json!({"target":{"command":"ls","shell":"zsh"}})))
            .0
            .unwrap_err();
        assert!(error.contains("`target.shell`"), "{error}");
        assert!(lifted(filing(json!({"target":"ls"}))).0.is_err());
    }

    /// A floor whose inputs moved under it is refused saying so and what to
    /// do, and the same machine is accepted again once its executor has
    /// re-measured, bound to the new measurement.
    #[test]
    fn a_drifted_floor_is_refused_until_the_executor_re_measures_it() {
        use cairn_common::executor_protocol::{
            ContainmentObservations, EdgeFingerprint, EdgeObservation, EffectClass, Fingerprint,
            FingerprintAlgorithm, ObservedEffect, PositiveScope, ProbeVersion, RemotePlatform,
        };
        let edge = EdgeId::OperatorCredentialRead;
        let definition = edge.definition();
        let fingerprint = |digest: &str| Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: digest.into(),
            inputs: definition.invalidation_inputs.to_vec(),
        };
        let floor = |probed: &str, current: &str| ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: Some(RemotePlatform::DarwinArm64),
            current_fingerprints: vec![EdgeFingerprint {
                edge,
                fingerprint: Some(fingerprint(current)),
            }],
            observations: vec![EdgeObservation {
                edge,
                disposition: EdgeDisposition::Refused {
                    scope: PositiveScope {
                        executor_build_id: "b".into(),
                        boot_generation: "g".into(),
                        platform: RemotePlatform::DarwinArm64,
                        process_class: definition.key.process_class,
                        carrier: definition.key.carrier,
                        policy_mode: definition.key.policy_mode,
                        probe_version: ProbeVersion::V1,
                        claim_revision: definition.claim_revision,
                        invalidation_fingerprint: fingerprint(probed),
                    },
                    observed: ObservedEffect {
                        effect: EffectClass::Read,
                        positive_control_passed: true,
                        detail: "refused".into(),
                    },
                },
                observed_at_unix_ms: 1,
            }],
        };
        let mut desktop = crate::resource_support::executors::testing::inspection("local", true);
        desktop.health.advertisement.capabilities.os = "macos".into();

        desktop.health.advertisement.capabilities.containment =
            Some(floor("before the mount", "after the mount"));
        let refused = floor_of(&desktop).unwrap_err();
        assert!(
            refused.contains("changed since that measurement")
                && refused.contains("re-measures it on its own"),
            "{refused}"
        );

        desktop.health.advertisement.capabilities.containment =
            Some(floor("after the mount", "after the mount"));
        let accepted = floor_of(&desktop).unwrap();
        assert_eq!(accepted.witness.floor_fingerprint, "after the mount");
    }

    /// `sandbox:"none"` is the one value the key takes; it lifts from the
    /// flat and the nested spelling, freezes into the act, runs the act with
    /// no sandbox, and is part of what coalesces. A declared filing takes no
    /// sandbox, and an act filed without the key encodes as it always did.
    #[test]
    fn a_filing_may_ask_for_no_sandbox_and_nothing_else() {
        let none = raw(filing(
            json!({"command":"log show --last 5m","sandbox":"none"}),
        ));
        assert_eq!(none.sandbox, Some(FencedCommandSandbox::Unsandboxed));
        let nested = raw(filing(
            json!({"target":{"command":"log show --last 5m","sandbox":"none"}}),
        ));
        assert_eq!(nested.sandbox, Some(FencedCommandSandbox::Unsandboxed));
        for bad in [json!("off"), json!(true), json!("None"), json!(null)] {
            let given = filing(json!({"command":"ls","sandbox":bad.clone()}));
            if bad.is_null() {
                assert_eq!(raw(given).sandbox, None);
                continue;
            }
            let error = lifted(given).0.unwrap_err();
            assert!(error.contains("sandbox?: \"none\""), "{bad}: {error}");
        }
        let declared = lifted(filing(json!({"declared":"bump","sandbox":"none"})))
            .0
            .unwrap_err();
        assert_eq!(declared, DECLARED_TAKES_NO_SANDBOX);

        let unsandboxed = derive_act(none, context(RunPosture::Fenced)).unwrap();
        assert_eq!(unsandboxed.sandbox, Some(FencedCommandSandbox::Unsandboxed));
        assert_eq!(
            filed_sandbox(&unsandboxed),
            ProcessSandboxMode::OperatorUnsandboxed
        );
        let floored = derive_act(
            raw(filing(json!({"command":"log show --last 5m"}))),
            context(RunPosture::Fenced),
        )
        .unwrap();
        assert_eq!(filed_sandbox(&floored), ProcessSandboxMode::CredentialFloor);
        let floored_encoding = encode_act(&floored).unwrap();
        assert!(!floored_encoding.contains("sandbox"), "{floored_encoding}");
        let unsandboxed_encoding = encode_act(&unsandboxed).unwrap();
        assert!(unsandboxed_encoding.contains("\"sandbox\":\"none\""));
        assert_eq!(
            decode_act(Some(&unsandboxed_encoding)).unwrap(),
            unsandboxed
        );
        assert_ne!(
            coalescing_key(&floored_encoding),
            coalescing_key(&unsandboxed_encoding)
        );
    }

    /// What `run` could already run is refused for a floored filing, but a
    /// filing with no sandbox is never one: `run`, checks and accepted dev
    /// commands all run under the floor's profile, which is what refused it.
    #[test]
    fn a_filing_with_no_sandbox_is_never_refused_as_runnable() {
        for posture in [
            RunPosture::Fenced,
            RunPosture::FenceAllows {
                desktop: "studio".into(),
            },
            RunPosture::DeclaredCheck,
            RunPosture::AcceptedDevCommand,
        ] {
            let target = raw(filing(json!({"command":"log show","sandbox":"none"})));
            assert!(
                derive_act(target, context(posture.clone())).is_ok(),
                "{posture:?}"
            );
        }
        let allow = derive_act(
            raw(filing(json!({"command":"log show"}))),
            context(RunPosture::FenceAllows {
                desktop: "studio".into(),
            }),
        )
        .unwrap_err();
        assert!(
            allow.contains("file this again with `sandbox:\"none\"`"),
            "{allow}"
        );
    }

    /// The rewritten command, run by bash as the act runs it: a `cd` that fails
    /// runs no part of a multi-statement command, and one that succeeds runs
    /// all of it in that directory.
    #[cfg(unix)]
    #[test]
    fn a_failed_cd_runs_no_part_of_the_command() {
        let rewritten =
            |cwd: &str, command: &str| match lifted(filing(json!({"command":command,"cwd":cwd})))
                .0
                .unwrap()
            {
                FilingTarget::Raw(target) => target.command,
                other => panic!("{other:?}"),
            };
        let bash = |script: &str| {
            std::process::Command::new(crate::fleet::operator_act::OPERATOR_ACT_INTERPRETER)
                .args(["-c", script])
                .output()
                .unwrap()
        };
        let commands = [
            "printf first; printf second",
            "printf first\nprintf second",
            "if true; then printf first; fi; printf second",
            "{ printf first; }; printf second",
            "false && printf first || printf second",
        ];
        let missing =
            std::env::temp_dir().join(format!("cairn-no-such-dir-{}", std::process::id()));
        for command in commands {
            let run = bash(&rewritten(missing.to_str().unwrap(), command));
            assert!(!run.status.success(), "{command}");
            assert!(
                run.stdout.is_empty(),
                "{command}: {:?}",
                String::from_utf8_lossy(&run.stdout)
            );
        }
        let present = std::env::temp_dir().join(format!("cairn cd test {}", std::process::id()));
        std::fs::create_dir_all(&present).unwrap();
        let present = present.canonicalize().unwrap();
        let run = bash(&rewritten(
            present.to_str().unwrap(),
            "printf first; pwd -P",
        ));
        let _ = std::fs::remove_dir(&present);
        assert!(run.status.success());
        assert_eq!(
            String::from_utf8_lossy(&run.stdout),
            format!("first{}\n", present.display())
        );
    }

    /// A cwd outside the checkout is reached with a visible `cd`, quoted so a
    /// space or quote stays one word and `~` still means the operator's home.
    #[test]
    fn a_cwd_outside_the_checkout_becomes_a_leading_cd() {
        let cases = [
            ("~/projects/x", "cd ~/projects/x || exit\nmake"),
            ("~", "cd ~ || exit\nmake"),
            ("/Users/op/My Repo", "cd '/Users/op/My Repo' || exit\nmake"),
            ("~/it's here", "cd ~/'it'\\''s here' || exit\nmake"),
            ("~alice/src", "cd ~alice/src || exit\nmake"),
        ];
        for (cwd, command) in cases {
            let (target, adjustments) = lifted(filing(json!({"command":"make","cwd":cwd})));
            assert_eq!(
                target.unwrap(),
                FilingTarget::Raw(FencedCommandTarget {
                    executor: None,
                    command: command.into(),
                    cwd: None,
                    sandbox: None,
                    timeout: None,
                }),
                "{cwd}"
            );
            assert!(
                adjustments[0].to_string().contains("`payload.cwd`"),
                "{cwd}"
            );
        }
        // A checkout-relative cwd stays the act's cwd.
        let (inside, adjustments) = lifted(filing(json!({"command":"make","cwd":"web"})));
        assert!(adjustments.is_empty());
        assert!(matches!(
            inside.unwrap(),
            FilingTarget::Raw(FencedCommandTarget { cwd: Some(_), .. })
        ));
        // A declared command is not the agent's to rewrite.
        let error = lifted(filing(json!({"declared":"bump","cwd":"~/x"})))
            .0
            .unwrap_err();
        assert!(error.contains("takes no cwd"), "{error}");
    }

    fn context(posture: RunPosture) -> FilingContext {
        let accepted = accepted_act();
        let mut floor = live(&accepted);
        floor.executor_id = crate::fleet::desktop_executor().into();
        FilingContext {
            floor: Ok(floor),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "b".repeat(40),
            node: "cairn://p/p/1/1/builder".into(),
            posture,
        }
    }

    fn raw(payload: Value) -> FencedCommandTarget {
        match lifted(payload).0.unwrap() {
            FilingTarget::Raw(target) => target,
            other => panic!("not a raw target: {other:?}"),
        }
    }

    /// The minimal filing an agent writes derives every fact the act binds,
    /// on the operator's desktop machine.
    #[test]
    fn a_minimal_filing_lifts_and_derives_the_desktop_target() {
        let parsed = crate::operator_requests::wait::split_filing(&json!({
            "kind":"fenced_command","command":"gh auth status","rationale":"r"
        }))
        .unwrap();
        assert!(parsed.wait);
        let target = match parse_target(parsed.input.target.as_ref()).unwrap() {
            FilingTarget::Raw(target) => target,
            other => panic!("{other:?}"),
        };
        assert_eq!(target.executor, None, "no executor means the desktop");
        let act = derive_act(target, context(RunPosture::Fenced)).unwrap();
        assert_eq!(act.executor_id, "colocated");
        assert_eq!(act.device_id, "device-1");
        assert_eq!(act.branch, "agent/x");
        assert_eq!(act.commit, "b".repeat(40));
        assert_eq!(act.cwd, "");
        assert_eq!(act.command, "gh auth status");
        assert_eq!(act.timeout_ms, u64::from(RUN_BATCH_CEILING_MS));
        assert_eq!(act.node, "cairn://p/p/1/1/builder");
        assert_eq!(act.declaration, None);
    }

    #[test]
    fn a_command_run_could_already_run_is_refused_with_how() {
        let target = || raw(filing(json!({"command":"gh auth status"})));
        let allow = derive_act(
            target(),
            context(RunPosture::FenceAllows {
                desktop: "studio".into(),
            }),
        )
        .unwrap_err();
        for said in [
            "Your fence is `allow`",
            "run it with `run`",
            "executor:{name:\"studio\"}",
            "login-shell PATH but no other login-shell variable",
        ] {
            assert!(allow.contains(said), "{said}: {allow}");
        }
        let check = derive_act(target(), context(RunPosture::DeclaredCheck)).unwrap_err();
        assert!(check.contains("cairn:~/checks"), "{check}");
        let dev = derive_act(target(), context(RunPosture::AcceptedDevCommand)).unwrap_err();
        assert!(dev.contains("run it with `run`"), "{dev}");
        // A fenced run whose executor cannot take the act hears why.
        let mut unavailable = context(RunPosture::Fenced);
        unavailable.floor = Err("fenced_command is unavailable on linux-box".into());
        assert!(derive_act(target(), unavailable)
            .unwrap_err()
            .contains("linux-box"));
    }

    /// A declared filing names the command and its params, never the text,
    /// commit or branch, and never mixes with the raw shape.
    #[test]
    fn a_declared_target_names_the_command_and_never_its_text() {
        let declared =
            parse_target(Some(&json!({"declared":"bump","params":{"version":"sm"}}))).unwrap();
        assert_eq!(
            declared,
            FilingTarget::Declared(DeclaredCommandTarget {
                declared: "bump".into(),
                params: [("version".to_string(), "sm".to_string())].into(),
                executor: None,
            })
        );
        for forged in ["command", "commit", "branch", "cwd", "timeout"] {
            let mut raw = json!({"declared":"bump","params":{"version":"sm"}});
            raw[forged] = json!("forged");
            assert!(parse_target(Some(&raw)).is_err(), "{forged}");
        }
        assert!(parse_target(Some(&json!({"declared":" "}))).is_err());
        assert!(parse_target(Some(&json!({"declared":"bump","executor":""}))).is_err());
    }

    fn act(command: &str, node: &str) -> FencedCommandAct {
        FencedCommandAct {
            executor_id: "exec-1".into(),
            device_id: "device-1".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: command.into(),
            timeout_ms: 1_000,
            node: node.into(),
            sandbox: None,
            declaration: None,
        }
    }

    #[test]
    fn identical_acts_share_a_key_and_any_difference_including_the_node_opens_another() {
        let one = encode_act(&act("make", "cairn://p/p/1/1/builder")).unwrap();
        let same = encode_act(&act("make", "cairn://p/p/1/1/builder")).unwrap();
        let other_command = encode_act(&act("make install", "cairn://p/p/1/1/builder")).unwrap();
        let other_node = encode_act(&act("make", "cairn://p/p/2/1/builder")).unwrap();
        assert_eq!(coalescing_key(&one), coalescing_key(&same));
        assert_ne!(coalescing_key(&one), coalescing_key(&other_command));
        assert_ne!(coalescing_key(&one), coalescing_key(&other_node));
        assert_eq!(
            decode_act(Some(&one)).unwrap(),
            act("make", "cairn://p/p/1/1/builder")
        );
        let reordered = one.replacen("{\"executor_id\"", "{ \"executor_id\"", 1);
        assert!(decode_act(Some(&reordered)).is_err());
    }
}
