use std::path::{Path, PathBuf};

use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};

use crate::authorization::containment_grants::Grantee;
use crate::authorization::handoff::Handoff;
use crate::authorization::normalize::normalize_command;
use crate::authorization::permission::{self, await_permission_decision, PermissionWait};
use crate::callback::types::McpCallbackRequest;
use crate::models::{AgentReach, Fence};
use crate::orchestrator::Orchestrator;
use cairn_core_base::run_context;
use cairn_core_base::services::sandbox::{NO_PATH_RECOVERED, NO_POLICY_TO_WIDEN};
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

mod command_refusal;

#[doc(hidden)]
pub const EXECUTOR_PREDATES_BOUNDED_RERUN: &str = "The executor running this item predates bounded reruns: it would rerun an approved item with no fence at all, so this crossing is refused rather than offered for approval. Updating that executor restores the prompt.";

const READ_DESCRIPTOR_PREFIX: &str = "read:";

fn read_descriptor(path: &Path) -> String {
    format!("{READ_DESCRIPTOR_PREFIX}{}", path.display())
}

#[doc(hidden)]
pub fn descriptor_grant(descriptor: &str) -> Option<(PathBuf, CrossingAccess)> {
    match descriptor.strip_prefix(READ_DESCRIPTOR_PREFIX) {
        Some(path) => Some((PathBuf::from(path), CrossingAccess::Read)),
        None if descriptor.starts_with('/') => {
            Some((PathBuf::from(descriptor), CrossingAccess::Write))
        }
        None => None,
    }
}

pub enum RunFenceResolution {
    Ambient,
    Resolved(String, Fence),
    Unavailable(String),
}

pub async fn resolve_run_fence(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> RunFenceResolution {
    match resolve_run_reach(orch, request).await {
        Ok(Some((run_id, reach))) => RunFenceResolution::Resolved(run_id, reach.fence),
        Ok(None) => RunFenceResolution::Ambient,
        Err(diagnostic) => RunFenceResolution::Unavailable(diagnostic),
    }
}

pub async fn resolve_run_reach(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<(String, AgentReach)>, String> {
    let Some(run_id) = request.run_id.clone().filter(|id| !id.is_empty()) else {
        return Ok(None);
    };
    run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|error| {
            format!(
                "permission context unavailable: authenticated run is missing or expired ({error})"
            )
        })?;
    match run_reach(orch, &run_id).await {
        Ok(reach) => Ok(Some((run_id, reach))),
        Err(reason) => Err(format!(
            "permission context unavailable: authenticated run has no resolvable fence policy: {reason}"
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum CrossingKind {
    SensitiveHostRead,
    ExternalHostWrite,
    ShellPathCrossing,
    ShellCommandEscape,
}

impl CrossingKind {
    // WHY: persisted in permission_requests.tool_input; pending rows outlive the build.
    #[doc(hidden)]
    pub fn tag(self) -> &'static str {
        match self {
            CrossingKind::SensitiveHostRead => "sensitive_host_read",
            CrossingKind::ExternalHostWrite => "external_host_write",
            CrossingKind::ShellPathCrossing => "shell_path_crossing",
            CrossingKind::ShellCommandEscape => "shell_command_escape",
        }
    }

    const ALL: [CrossingKind; 4] = [
        CrossingKind::SensitiveHostRead,
        CrossingKind::ExternalHostWrite,
        CrossingKind::ShellPathCrossing,
        CrossingKind::ShellCommandEscape,
    ];

    fn is_path_scoped(self) -> bool {
        match self {
            CrossingKind::SensitiveHostRead
            | CrossingKind::ExternalHostWrite
            | CrossingKind::ShellPathCrossing => true,
            CrossingKind::ShellCommandEscape => false,
        }
    }
}

pub(crate) fn tag_is_path_scoped(tag: &str) -> bool {
    CrossingKind::ALL
        .iter()
        .any(|kind| kind.tag() == tag && kind.is_path_scoped())
}

#[derive(Debug, Clone)]
pub struct Crossing {
    kind: CrossingKind,
    verb: &'static str,
    pub descriptor: String,
    summary: String,
    command: Option<String>,
    reported: Option<String>,
    unapprovable: Option<String>,
    offer: Option<RequestOffer>,
    item_stream_id: Option<String>,
    // WHY: the approved replay re-dispatches the already-normalized call, so these
    // are the only record of the original call's adjustments.
    call_notes: Vec<String>,
}

#[derive(Debug, Clone)]
struct RequestOffer {
    executor: String,
    declared_check: bool,
}

impl Crossing {
    pub fn read_denied(path: &Path) -> Self {
        Crossing {
            kind: CrossingKind::SensitiveHostRead,
            verb: "read",
            summary: format!("read a sensitive denied path: {}", path.display()),
            descriptor: read_descriptor(path),
            command: None,
            reported: None,
            unapprovable: None,
            offer: None,
            item_stream_id: None,
            call_notes: Vec::new(),
        }
    }

    pub fn write_outside(path: &Path) -> Self {
        let descriptor = path.display().to_string();
        Crossing {
            kind: CrossingKind::ExternalHostWrite,
            verb: "write",
            summary: format!("write an external host path: {descriptor}"),
            descriptor,
            command: None,
            reported: None,
            unapprovable: None,
            offer: None,
            item_stream_id: None,
            call_notes: Vec::new(),
        }
    }

    pub fn shell_path(path: &Path, command: &str) -> Self {
        let descriptor = path.display().to_string();
        Crossing {
            kind: CrossingKind::ShellPathCrossing,
            verb: "run",
            summary: format!(
                "the sandbox refused a write to {descriptor}. Approving reruns this item under the same fence with {descriptor} also writable, and everything beneath it if it is a directory. Nothing else changes."
            ),
            descriptor,
            command: Some(command.to_string()),
            reported: None,
            unapprovable: None,
            offer: None,
            item_stream_id: None,
            call_notes: Vec::new(),
        }
    }

    fn shell_read(path: &Path, command: &str) -> Self {
        let shown = path.display();
        Crossing {
            kind: CrossingKind::SensitiveHostRead,
            verb: "run",
            summary: format!(
                "the sandbox refused a read of {shown}. Approving reruns this item under the same fence with {shown} also readable, and everything beneath it if it is a directory. It stays unwritable, and nothing else changes."
            ),
            descriptor: read_descriptor(path),
            command: Some(command.to_string()),
            reported: None,
            unapprovable: None,
            offer: None,
            item_stream_id: None,
            call_notes: Vec::new(),
        }
    }

    pub fn for_denied_item(
        path: Option<&Path>,
        rerun: Option<&CrossingRerun>,
        label: &str,
        command: &str,
        reported: Option<&str>,
    ) -> Self {
        let unapprovable = match rerun {
            Some(CrossingRerun::Widened { .. }) if path.is_some() => None,
            Some(CrossingRerun::Widened { .. }) => Some(NO_PATH_RECOVERED.to_string()),
            Some(CrossingRerun::Refused { reason }) => Some(reason.clone()),
            None => Some(EXECUTOR_PREDATES_BOUNDED_RERUN.to_string()),
        };
        let crossing = match (path, rerun) {
            (
                Some(path),
                Some(CrossingRerun::Widened {
                    access: CrossingAccess::Read,
                }),
            ) => Self::shell_read(path, command),
            (Some(path), _) => Self::shell_path(path, command),
            (None, _) => Self::unattributed_denial(label, command, reported),
        };
        Crossing {
            unapprovable,
            ..crossing
        }
    }

    pub fn shell_command(summary: String, command: &str) -> Self {
        Crossing {
            kind: CrossingKind::ShellCommandEscape,
            verb: "run",
            descriptor: normalize_command_for_descriptor(command),
            summary,
            command: Some(command.to_string()),
            reported: None,
            unapprovable: Some(NO_PATH_RECOVERED.to_string()),
            offer: None,
            item_stream_id: None,
            call_notes: Vec::new(),
        }
    }

    pub fn with_item_stream(self, item_stream_id: Option<String>) -> Self {
        Self {
            item_stream_id,
            ..self
        }
    }

    pub fn with_call_notes(self, call_notes: Vec<String>) -> Self {
        Self { call_notes, ..self }
    }

    #[doc(hidden)]
    pub fn stored_tool_input(
        &self,
        summary: &str,
        request: &McpCallbackRequest,
    ) -> serde_json::Value {
        let mut stored = serde_json::json!({
            "kind": self.kind.tag(),
            "verb": self.verb,
            "descriptor": self.descriptor,
            "summary": summary,
            "request": request,
            "item_stream_id": self.item_stream_id,
        });
        if let Some(payload) = stored["request"]["payload"].as_object_mut() {
            payload.remove("verified_read_run");
        }
        if matches!(self.verb, "read" | "read_batch")
            && matches!(
                request.origin,
                Some(cairn_common::protocol::DispatchOrigin::RunCredential)
            )
        {
            stored["verified_read_run"] = serde_json::json!(request.run_id);
        }
        if !self.call_notes.is_empty() {
            stored["call_notes"] = serde_json::json!(self.call_notes);
        }
        stored
    }

    pub fn offering_request(self, executor: &str, declared_check: bool) -> Self {
        Crossing {
            offer: Some(RequestOffer {
                executor: executor.to_string(),
                declared_check,
            }),
            ..self
        }
    }

    fn request_offer(&self, orch: &Orchestrator) -> Option<String> {
        if self.kind != CrossingKind::ShellCommandEscape
            || self.unapprovable.as_deref() == Some(NO_POLICY_TO_WIDEN)
        {
            return None;
        }
        let offer = self.offer.as_ref()?;
        let command = self.command.as_deref()?;
        Some(request_offer_on(orch, &offer.executor, command, offer.declared_check, false).text)
    }

    #[doc(hidden)]
    pub fn unattributed_denial(label: &str, command: &str, reported: Option<&str>) -> Self {
        let mut summary = format!(
            "the sandbox denied an access made inside this item, and the denied path could not be recovered: {label}"
        );
        if let Some(line) = reported {
            summary.push_str(&format!("\nthe item's output reports (unverified): {line}"));
        }
        Crossing {
            reported: reported.map(str::to_string),
            ..Self::shell_command(summary, command)
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_verb_for_test(self, verb: &'static str) -> Self {
        Self { verb, ..self }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn summary_for_test(&self) -> &str {
        &self.summary
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn unapprovable_for_test(&self) -> Option<&str> {
        self.unapprovable.as_deref()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn kind_for_test(&self) -> CrossingKind {
        self.kind
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn stored_tool_input_for_test(&self) -> String {
        self.stored_tool_input(
            &self.summary,
            &McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: "/wt".to_string(),
                run_id: Some("run-1".to_string()),
                tool: self.verb.to_string(),
                tool_use_id: Some("tool-1".to_string()),
                payload: serde_json::json!({}),
                origin: None,
                callback_id: None,
            },
        )
        .to_string()
    }

    #[doc(hidden)]
    pub fn host_path(&self) -> Option<&Path> {
        self.kind.is_path_scoped().then(|| {
            Path::new(
                self.descriptor
                    .strip_prefix(READ_DESCRIPTOR_PREFIX)
                    .unwrap_or(&self.descriptor),
            )
        })
    }

    #[doc(hidden)]
    pub fn route_refusal(&self) -> Option<String> {
        use cairn_core_base::services::sandbox::host_temp_refusal::{
            host_temp_refusal, is_host_temp_path, reported_host_temp_write,
        };
        use cairn_core_base::services::sandbox::scratch_refusal;
        let written_path = matches!(
            self.kind,
            CrossingKind::ShellPathCrossing | CrossingKind::ExternalHostWrite
        )
        .then(|| self.host_path())
        .flatten();
        self.command
            .as_deref()
            .and_then(command_refusal::denied_command_refusal)
            .or_else(|| {
                matches!(self.kind, CrossingKind::ShellPathCrossing)
                    .then(|| self.host_path())
                    .flatten()
                    .and_then(command_refusal::recovered_git_write_refusal)
            })
            .or_else(|| {
                self.reported
                    .as_deref()
                    .and_then(command_refusal::reported_git_write_refusal)
            })
            .or_else(|| {
                written_path
                    .filter(|path| scratch_refusal::scratch_root_containing(path).is_some())
                    .map(scratch_refusal::scratch_root_refusal)
            })
            .or_else(|| {
                self.reported
                    .as_deref()
                    .and_then(scratch_refusal::reported_scratch_root_write)
                    .map(|path| scratch_refusal::scratch_root_refusal(&path))
            })
            .or_else(|| {
                written_path
                    .filter(|path| is_host_temp_path(path))
                    .map(Path::to_path_buf)
                    .or_else(|| self.reported.as_deref().and_then(reported_host_temp_write))
                    .map(|path| host_temp_refusal(&[path], &[], None))
            })
    }
}

#[derive(Debug)]
pub enum FenceDecision {
    Allow,
    Deny(String),
    Suspended,
    Unavailable(String),
}

pub async fn raise_fence(
    orch: &Orchestrator,
    run_id: &str,
    fence: Fence,
    request: &McpCallbackRequest,
    crossing: Crossing,
) -> FenceDecision {
    raise_fence_with_handoff(orch, run_id, fence, request, crossing, Handoff::Unwatched).await
}

pub(crate) async fn raise_fence_with_handoff(
    orch: &Orchestrator,
    run_id: &str,
    fence: Fence,
    request: &McpCallbackRequest,
    crossing: Crossing,
    handoff: Handoff,
) -> FenceDecision {
    let grantee = match fence {
        Fence::Ask => Grantee::for_call(orch, run_id, request).await,
        Fence::Allow | Fence::Deny => Grantee::default(),
    };
    if let Some(decision) = decide_without_asking(orch, fence, &crossing, &grantee) {
        return decision;
    }

    let tool_use_id = request
        .tool_use_id
        .clone()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    let mut embedded = request.clone();
    if embedded.run_id.as_deref() != Some(run_id) {
        embedded.origin = None;
    }
    embedded.run_id = Some(run_id.to_string());
    embedded.tool_use_id = Some(tool_use_id.clone());

    let mut summary = crossing.summary.clone();
    if crossing.verb == "run" {
        let note = match fenced_item_selection(
            &embedded,
            crossing.item_stream_id.as_deref(),
        ) {
            Some(selection) => selection.partial_note(),
            None => Some("If this call suspends, Cairn cannot identify the item to rerun safely. An approval after suspension will not rerun the batch.".into()),
        };
        if let Some(note) = note {
            summary.push_str("\n\n");
            summary.push_str(&note);
        }
    }
    let tool_input = crossing.stored_tool_input(&summary, &embedded);

    let wait = await_permission_decision(
        orch,
        run_id,
        &tool_use_id,
        crossing.verb,
        &tool_input,
        handoff,
    );
    let inline = crate::runs::inline_child::marked_child(request).is_some()
        || crate::callback::delivery::serving_inline_child();
    match crate::runs::inline_child::serve_marked(request, wait).await {
        PermissionWait::Decided(response) => {
            if response_is_allow(&response) {
                FenceDecision::Allow
            } else {
                FenceDecision::Deny(permission::denial_text(&crossing.summary, &response))
            }
        }
        // WHY: nothing resumes an inline child, so a suspension is no answer for it.
        PermissionWait::Suspended if inline => {
            FenceDecision::Unavailable(crate::runs::inline_child::NO_SUSPENSION_INLINE.into())
        }
        PermissionWait::Suspended => FenceDecision::Suspended,
        PermissionWait::Unavailable(error) => FenceDecision::Unavailable(error),
        PermissionWait::Withdrawn(cause) => FenceDecision::Unavailable(format!(
            "the permission for this crossing was withdrawn: {}",
            cause.sentence()
        )),
    }
}

pub fn decide_without_asking(
    orch: &Orchestrator,
    fence: Fence,
    crossing: &Crossing,
    grantee: &Grantee,
) -> Option<FenceDecision> {
    if let Some(path) = crossing.host_path() {
        if let Some(refusal) =
            crate::authorization::protected::denied_path_refusal(&orch.config_dir, path)
        {
            return Some(FenceDecision::Deny(refusal.to_string()));
        }
    }

    match fence {
        Fence::Allow => Some(FenceDecision::Allow),
        Fence::Deny => Some(FenceDecision::Deny(
            crossing.route_refusal().unwrap_or_else(|| {
                format!(
                    "Denied by agent fence policy (fence: deny): {}",
                    crossing.summary
                )
            }),
        )),
        Fence::Ask => {
            if let Some(refusal) = crossing.route_refusal() {
                return Some(FenceDecision::Deny(refusal));
            }
            if let Some(reason) = &crossing.unapprovable {
                return Some(FenceDecision::Deny(match crossing.request_offer(orch) {
                    Some(offer) => format!("{reason}\n\n{offer}"),
                    None => reason.clone(),
                }));
            }
            orch.containment_grants
                .answers_crossing(grantee, &crossing.descriptor)
                .then_some(FenceDecision::Allow)
        }
    }
}

fn response_is_allow(response_json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(response_json)
        .ok()
        .and_then(|value| {
            value
                .get("behavior")
                .and_then(|b| b.as_str())
                .map(|b| b == "allow")
        })
        .unwrap_or(false)
}

pub struct CommandRequestOffer {
    pub ready: bool,
    pub text: String,
}

fn request_offer_on(
    orch: &Orchestrator,
    executor: &str,
    command: &str,
    declared_check: bool,
    unsandboxed: bool,
) -> CommandRequestOffer {
    let (name, on_desktop, floor) =
        match cairn_fleet::management::resolve_executor_reference(orch, executor) {
            Ok(id) => (
                cairn_fleet::management::public_name(orch, &id),
                id == cairn_fleet::handle::desktop_executor(),
                crate::operator_requests::fenced_command::executor_floor(orch, &id).map(|_| ()),
            ),
            Err(error) => (executor.to_string(), false, Err(error)),
        };
    CommandRequestOffer {
        ready: floor.is_ok(),
        text: crate::operator_requests::fenced_command::offer_for(
            command,
            Some(&name),
            on_desktop,
            floor,
            declared_check,
            unsandboxed,
        ),
    }
}

pub fn profile_refusal_offer(orch: &Orchestrator, executor: &str, command: &str) -> String {
    request_offer_on(orch, executor, command, false, true).text
}

pub fn withheld_login_offer(
    orch: &Orchestrator,
    executor: &str,
    command: &str,
) -> CommandRequestOffer {
    request_offer_on(orch, executor, command, false, false)
}

#[doc(hidden)]
pub fn normalize_command_for_descriptor(command: &str) -> String {
    normalize_command(command)
}

#[doc(hidden)]
pub fn fenced_item_selection(
    request: &McpCallbackRequest,
    stream_id: Option<&str>,
) -> Option<FencedItemSelection> {
    if request.tool != "run" {
        return None;
    }
    let (mut payload, _) = cairn_common::run_grammar::normalize_run_input(&request.payload).ok()?;
    let items = payload.get_mut("commands")?.as_array_mut()?;
    let count = items.len();
    let index = match stream_id {
        Some(stream_id) => {
            let index = cairn_common::run_contract::run_item_index(stream_id)?;
            if cairn_common::run_contract::run_item_stream_id(
                request.tool_use_id.as_deref()?,
                index,
            ) != stream_id
            {
                return None;
            }
            index
        }
        None if count == 1 => 0,
        None => return None,
    };
    let item = items.get(index)?.clone();
    let parsed: crate::runs::batches::types::RunItem = serde_json::from_value(item.clone()).ok()?;
    if parsed
        .target
        .as_deref()
        .is_some_and(cairn_common::run_admission::is_scoped_tool_target)
    {
        return None;
    }
    if [parsed.command, parsed.code, parsed.target]
        .iter()
        .filter(|source| source.is_some())
        .count()
        != 1
    {
        return None;
    }
    *items = vec![item];
    let withheld_commit = if count > 1 {
        let call = payload.as_object_mut()?;
        call.remove("conflict_markers_reason");
        call.remove("commit_msg")
            .is_some_and(|value| !value.is_null())
    } else {
        false
    };
    let mut request = request.clone();
    request.payload = payload;
    Some(FencedItemSelection {
        request,
        index,
        count,
        withheld_commit,
    })
}

#[doc(hidden)]
pub struct FencedItemSelection {
    pub request: McpCallbackRequest,
    index: usize,
    count: usize,
    pub withheld_commit: bool,
}

impl FencedItemSelection {
    pub(crate) fn partial_note(&self) -> Option<String> {
        (self.count > 1).then(|| {
            let item = self.index + 1;
            let count = self.count;
            let publication = if self.withheld_commit {
                " The original batch's requested commit is not published by this replay."
            } else {
                ""
            };
            format!(
                "Approval of a parked run reruns only item {item} of {count}. Other items may already have run and will not be rerun.{publication}"
            )
        })
    }
}

#[doc(hidden)]
pub async fn resolve_fence_policy(orch: &Orchestrator, run_id: Option<&str>) -> Option<Fence> {
    fence_policy_for_run(orch, run_id?).await.ok()
}

async fn reach_for(
    orch: &Orchestrator,
    run_id: Option<&str>,
    what: &str,
) -> Result<Option<AgentReach>, String> {
    let Some(run_id) = run_id.filter(|id| !id.is_empty()) else {
        return Ok(None);
    };
    run_reach(orch, run_id).await.map(Some).map_err(|reason| {
        format!("{what} was refused, because what this run may reach could not be read: {reason}")
    })
}

pub async fn refuse_relay_only(
    orch: &Orchestrator,
    run_id: Option<&str>,
    what: &str,
) -> Result<(), String> {
    match reach_for(orch, run_id, what).await? {
        Some(reach) if reach.is_relay_only() => Err(format!(
            "{what} is not available to a relay-only agent, because Cairn holds only `run` commands, sub-agents and thread services to that network limit. Use a `run` command, or file a child issue for work that needs this."
        )),
        _ => Ok(()),
    }
}

pub async fn refuse_relay_only_web(
    orch: &Orchestrator,
    run_id: Option<&str>,
    what: &str,
) -> Result<(), String> {
    match reach_for(orch, run_id, what).await? {
        Some(reach) if reach.is_relay_only() => Err(format!(
            "{what} is not available to a relay-only agent: this run is held to `network: relayOnly`, so Cairn opens no outside address for it. Retrying won't change that. File a child issue for work that needs one."
        )),
        _ => Ok(()),
    }
}

pub async fn mcp_reach(orch: &Orchestrator, run_id: Option<&str>) -> Result<AgentReach, String> {
    reach_for(orch, run_id, "An external MCP server")
        .await
        .map(|reach| reach.unwrap_or(AgentReach::WIDEST))
}

pub async fn fence_policy_for_run(orch: &Orchestrator, run_id: &str) -> Result<Fence, String> {
    run_reach(orch, run_id).await.map(|reach| reach.fence)
}

struct Seat {
    agent: Option<String>,
    execution: Option<String>,
    parent: Option<String>,
    service_thread: Option<String>,
}

async fn seat(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<Option<Seat>, String> {
    db.query_opt(
        "SELECT agent_config_id, execution_id, parent_job_id, service_thread_id
           FROM jobs WHERE id = ?1 LIMIT 1",
        params![job_id],
        |row| {
            Ok(Seat {
                agent: row.opt_text(0)?,
                execution: row.opt_text(1)?,
                parent: row.opt_text(2)?,
                service_thread: row.opt_text(3)?,
            })
        },
    )
    .await
    .map_err(|e| format!("the run's job could not be read ({e})"))
}

async fn definition_reach(
    db: &cairn_core_base::storage::LocalDb,
    execution_id: &str,
    agent_config_id: &str,
) -> Result<Option<AgentReach>, String> {
    let snapshot_json = db
        .query_opt_text(
            "SELECT snapshot FROM executions WHERE id = ?1 LIMIT 1",
            params![execution_id],
        )
        .await
        .map_err(|e| format!("its execution could not be read ({e})"))?
        .ok_or_else(|| "its execution has no snapshot".to_string())?;
    let snapshot = crate::config::snapshot_migrate::load(&snapshot_json)
        .map_err(|e| format!("its execution snapshot could not be read ({e})"))?;
    Ok(snapshot
        .agents
        .get(agent_config_id)
        .map(|agent| agent.reach()))
}

async fn service_reach(orch: &Orchestrator, thread_id: Option<&str>) -> Result<AgentReach, String> {
    let reach = match thread_id {
        Some(thread_id) => crate::threads::thread_reach(orch, thread_id).await?,
        None => AgentReach::default(),
    };
    Ok(AgentReach {
        fence: Fence::Deny,
        ..reach
    })
}

pub async fn run_reach(orch: &Orchestrator, run_id: &str) -> Result<AgentReach, String> {
    if let Some(service) = orch.project_services.runs.get(run_id) {
        return service_reach(orch, service.owner.thread_id()).await;
    }
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|e| format!("the run's database could not be resolved ({e})"))?;
    let job_id = db
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
            params![run_id],
        )
        .await
        .map_err(|e| format!("the run's job could not be read ({e})"))?
        .ok_or_else(|| "the run has no job".to_string())?;
    let mut own = seat(&db, &job_id)
        .await?
        .ok_or_else(|| "the run has no job".to_string())?;
    let mut seen = std::collections::HashSet::from([job_id]);
    // WHY: a workflow is a script with no agent of its own, so no snapshot names it and it acts for
    // the job that called it.
    while crate::execution::jobs::is_workflow_agent_config(own.agent.as_deref()) {
        let Some(caller) = own.parent.take() else {
            return Ok(AgentReach::default());
        };
        own = seat(&db, &caller)
            .await?
            .ok_or_else(|| "the job that called this workflow is gone".to_string())?;
        if !seen.insert(caller) {
            return Err("its chain of calling workflows does not end".to_string());
        }
    }
    if own.agent.as_deref() == Some(cairn_fleet::project_services::SERVICE_AGENT_CONFIG) {
        return service_reach(orch, own.service_thread.as_deref()).await;
    }
    let execution = own
        .execution
        .ok_or_else(|| "its job belongs to no execution".to_string())?;
    let agent = own
        .agent
        .ok_or_else(|| "its job names no agent".to_string())?;
    let mut reach = definition_reach(&db, &execution, &agent)
        .await?
        .ok_or_else(|| format!("its agent '{agent}' is not in its execution snapshot"))?;

    // WHY: a confined agent chooses which agent its task runs as, so the task's network and MCP
    // servers are bounded by every agent above it. A child issue has no parent job and keeps its own.
    let mut above = own.parent;
    while let Some(parent) = above.filter(|id| seen.insert(id.clone())) {
        let Some(ancestor) = seat(&db, &parent).await? else {
            break;
        };
        if let (Some(execution), Some(agent)) = (&ancestor.execution, &ancestor.agent) {
            match definition_reach(&db, execution, agent).await? {
                Some(ancestor) => {
                    reach = AgentReach {
                        fence: reach.fence,
                        ..reach.narrowest(&ancestor)
                    }
                }
                None if crate::execution::jobs::is_workflow_agent_config(Some(agent)) => {}
                None => {
                    return Err(format!(
                        "the agent '{agent}' above it is not in its execution snapshot"
                    ))
                }
            }
        }
        above = ancestor.parent;
    }
    Ok(reach)
}
