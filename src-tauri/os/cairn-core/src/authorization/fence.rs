use std::path::{Path, PathBuf};

use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};

use crate::authorization::containment_grants::Grantee;
use crate::authorization::handoff::Handoff;
use crate::authorization::normalize::normalize_command;
use crate::authorization::permission::{self, await_permission_decision, PermissionWait};
use crate::callback::types::McpCallbackRequest;
use crate::models::Fence;
use crate::orchestrator::Orchestrator;
use cairn_core_base::run_context;
use cairn_core_base::services::sandbox::{NO_PATH_RECOVERED, NO_POLICY_TO_WIDEN};
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

mod command_refusal;

const EXECUTOR_PREDATES_BOUNDED_RERUN: &str = "The executor running this item predates bounded reruns: it would rerun an approved item with no fence at all, so this crossing is refused rather than offered for approval. Updating that executor restores the prompt.";

const READ_DESCRIPTOR_PREFIX: &str = "read:";

fn read_descriptor(path: &Path) -> String {
    format!("{READ_DESCRIPTOR_PREFIX}{}", path.display())
}

pub(crate) fn descriptor_grant(descriptor: &str) -> Option<(PathBuf, CrossingAccess)> {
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
    let Some(run_id) = request.run_id.clone().filter(|id| !id.is_empty()) else {
        return RunFenceResolution::Ambient;
    };
    if let Err(error) = run_context::lookup_run_routed(&orch.db, request).await {
        return RunFenceResolution::Unavailable(format!(
            "permission context unavailable: authenticated run is missing or expired ({error})"
        ));
    }
    match fence_policy_for_run(orch, &run_id).await {
        Ok(fence) => RunFenceResolution::Resolved(run_id, fence),
        Err(reason) => RunFenceResolution::Unavailable(format!(
            "permission context unavailable: authenticated run has no resolvable fence policy: {reason}"
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrossingKind {
    SensitiveHostRead,
    ExternalHostWrite,
    ShellPathCrossing,
    ShellCommandEscape,
}

impl CrossingKind {
    // WHY: persisted in permission_requests.tool_input; pending rows outlive the build.
    pub(crate) fn tag(self) -> &'static str {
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

    fn stored_tool_input(&self, summary: &str, request: &McpCallbackRequest) -> serde_json::Value {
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

    pub(crate) fn unattributed_denial(label: &str, command: &str, reported: Option<&str>) -> Self {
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

    fn host_path(&self) -> Option<&Path> {
        self.kind.is_path_scoped().then(|| {
            Path::new(
                self.descriptor
                    .strip_prefix(READ_DESCRIPTOR_PREFIX)
                    .unwrap_or(&self.descriptor),
            )
        })
    }

    fn route_refusal(&self) -> Option<String> {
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
        match crate::fleet::management::resolve_executor_reference(orch, executor) {
            Ok(id) => (
                crate::fleet::management::public_name(orch, &id),
                id == crate::fleet::desktop_executor(),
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

fn normalize_command_for_descriptor(command: &str) -> String {
    normalize_command(command)
}

pub(crate) fn fenced_item_selection(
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

pub(crate) struct FencedItemSelection {
    pub(crate) request: McpCallbackRequest,
    index: usize,
    count: usize,
    withheld_commit: bool,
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

#[cfg(test)]
#[test]
fn a_fenced_replay_selects_by_stream_not_command_and_withholds_batch_publication() {
    let first = serde_json::json!({"command": "same", "timeout": 1});
    let denied = serde_json::json!({"command": "same", "timeout": 2});
    let last = serde_json::json!({"command": "other"});
    let mut original = McpCallbackRequest {
        tool: "run".into(),
        tool_use_id: Some("call:one".into()),
        payload: serde_json::json!({
            "commands": [first, denied, last],
            "executor": {"name": "fixed"},
            "sequential": true,
            "commit_msg": "publish both",
            "conflict_markers_reason": "fixture",
        }),
        ..Default::default()
    };
    let selected = fenced_item_selection(&original, Some("call:one:1")).unwrap();
    assert_eq!(selected.request.tool_use_id, original.tool_use_id);
    assert_eq!(
        selected.request.payload,
        serde_json::json!({
            "commands": [denied],
            "executor": {"name": "fixed"},
            "sequential": true,
        })
    );
    assert!(selected.withheld_commit);
    assert_eq!(original.payload["commands"].as_array().unwrap().len(), 3);

    for stream in [
        None,
        Some("other:1"),
        Some("call:one:01"),
        Some("call:one:3"),
        Some("call:one:check-1"),
    ] {
        assert!(
            fenced_item_selection(&original, stream).is_none(),
            "{stream:?}"
        );
    }
    original.payload["commands"] = serde_json::json!([denied]);
    let legacy = fenced_item_selection(&original, None).unwrap();
    assert_eq!(legacy.request.payload, original.payload);
    for item in [
        serde_json::json!({}),
        serde_json::json!({"target": "cairn:~/tools/probe"}),
        serde_json::json!({"target": "cairn://p/test/harness/refusals/tools/probe"}),
    ] {
        original.payload["commands"] = serde_json::json!([item]);
        assert!(fenced_item_selection(&original, None).is_none());
    }
}

#[doc(hidden)]
pub async fn resolve_fence_policy(orch: &Orchestrator, run_id: Option<&str>) -> Option<Fence> {
    fence_policy_for_run(orch, run_id?).await.ok()
}

pub async fn fence_policy_for_run(orch: &Orchestrator, run_id: &str) -> Result<Fence, String> {
    if orch.project_services.runs.get(run_id).is_some() {
        return Ok(Fence::Deny);
    }
    let owning_db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|e| format!("the run's database could not be resolved ({e})"))?;

    let (agent_config_id, execution_id) = owning_db
        .read(|conn| {
            let run_id = run_id.to_string();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT j.agent_config_id, j.execution_id
                        FROM runs r
                        JOIN jobs j ON r.job_id = j.id
                        WHERE r.id = ?1
                        LIMIT 1
                        ",
                        params![run_id.as_str()],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok((row.opt_text(0)?, row.opt_text(1)?)))
                    .transpose()
            })
        })
        .await
        .map_err(|e| format!("the run's job could not be read ({e})"))?
        .ok_or_else(|| "the run has no job".to_string())?;

    if agent_config_id.as_deref() == Some(cairn_fleet::project_services::SERVICE_AGENT_CONFIG) {
        return Ok(Fence::Deny);
    }

    let execution_id = execution_id.ok_or_else(|| "its job belongs to no execution".to_string())?;
    let agent_config_id = agent_config_id.ok_or_else(|| "its job names no agent".to_string())?;

    let snapshot_json = owning_db
        .query_opt_text(
            "SELECT snapshot FROM executions WHERE id = ?1 LIMIT 1",
            params![execution_id.as_str()],
        )
        .await
        .map_err(|e| format!("its execution could not be read ({e})"))?
        .ok_or_else(|| "its execution has no snapshot".to_string())?;

    let snapshot = crate::config::snapshot_migrate::load(&snapshot_json)
        .map_err(|e| format!("its execution snapshot could not be read ({e})"))?;
    let agent = snapshot
        .agents
        .get(&agent_config_id)
        .ok_or_else(|| format!("its agent '{agent_config_id}' is not in its execution snapshot"))?;
    Ok(agent.fence.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[tokio::test]
    async fn an_approved_read_recovers_only_the_verified_run_from_its_permission_record() {
        use cairn_common::protocol::DispatchOrigin;
        use cairn_core_base::run_context::InstallationReadAccess;

        let orch = permission::testing::test_orchestrator().await;
        permission::testing::seed_permission_lineage(&orch).await;
        orch.db
            .local
            .execute(
                "UPDATE projects SET workspace_id = 'default' WHERE id = 'project-1'",
                (),
            )
            .await
            .unwrap();

        let crossing = Crossing {
            verb: "read_batch",
            ..Crossing::read_denied(Path::new("/test/approved"))
        };
        let mut request = McpCallbackRequest {
            run_id: Some("run-1".into()),
            tool: "read_batch".into(),
            payload: serde_json::json!({"paths": ["file:/test/approved", "cairn://db"]}),
            origin: Some(DispatchOrigin::RunCredential),
            ..Default::default()
        };
        let detail = |request: &McpCallbackRequest| {
            super::super::permission::parse_crossing_detail(
                &crossing.stored_tool_input("read", request).to_string(),
            )
            .unwrap()
        };

        let replay = detail(&request).replay_request("run-1");
        assert_eq!(replay.origin, Some(DispatchOrigin::RunCredential));
        assert_eq!(
            orch.installation_read_access(&replay).await.unwrap(),
            InstallationReadAccess::PersonalWorkspace
        );
        assert_eq!(detail(&request).replay_request("other-run").origin, None);
        request.origin = None;
        assert_eq!(detail(&request).replay_request("run-1").origin, None);

        request.payload["verified_read_run"] = serde_json::json!("run-1");
        let mut stored = crossing.stored_tool_input("read", &request);
        assert!(stored.get("verified_read_run").is_none());
        assert!(stored["request"]["payload"]
            .get("verified_read_run")
            .is_none());
        let detail = |stored: &serde_json::Value| {
            super::super::permission::parse_crossing_detail(&stored.to_string()).unwrap()
        };
        let replay = detail(&stored).replay_request("run-1");
        assert_eq!(replay.origin, None);
        assert!(orch.installation_read_access(&replay).await.is_err());

        stored["verified_read_run"] = serde_json::json!("unrelated");
        assert_eq!(detail(&stored).replay_request("run-1").origin, None);

        stored["verified_read_run"] = serde_json::json!("run-1");
        stored["verb"] = serde_json::json!("write");
        assert_eq!(detail(&stored).replay_request("run-1").origin, None);
    }

    #[test]
    fn shell_command_crossing_normalizes_descriptor() {
        let c = Crossing::shell_command("blocked".to_string(), "sudo   rm  -rf /");
        assert_eq!(
            c.descriptor,
            normalize_command_for_descriptor("sudo rm -rf /")
        );
    }

    #[tokio::test]
    async fn an_unattributed_git_internal_write_is_refused_with_its_route_and_scopes_nothing() {
        let reported = "fatal: Unable to create '/home/dev/.cairn-exec/managed-objects/e2e056b6025ecec5f1bbfb1d6fc1026e8a3b75fa93873322d535a125c6742df7/repository.git/worktrees/slot-6/index.lock': Permission denied";
        let crossing = || Crossing::unattributed_denial("uv run -", "uv run -", Some(reported));

        let c = crossing();
        assert_eq!(c.kind, CrossingKind::ShellCommandEscape);
        assert_eq!(c.descriptor, normalize_command_for_descriptor("uv run -"));
        assert!(c.host_path().is_none());

        let orch = permission::testing::test_orchestrator().await;
        for fence in [Fence::Ask, Fence::Deny] {
            match raise_fence(&orch, "run-1", fence, &run_request(), crossing()).await {
                FenceDecision::Deny(_) => {}
                other => panic!("{fence:?}: expected the git-writer refusal, got {other:?}"),
            }
        }
        assert_eq!(
            permission_rows(&orch).await,
            0,
            "the refusal must not put an escape prompt on anyone's desk"
        );

        assert!(matches!(
            raise_fence(&orch, "run-1", Fence::Allow, &run_request(), crossing()).await,
            FenceDecision::Allow
        ));
    }

    #[tokio::test]
    async fn an_unattributed_denial_elsewhere_is_refused_for_having_no_path_to_approve() {
        let orch = permission::testing::test_orchestrator().await;
        for reported in [
            "error: cannot open '/Users/x/.ssh/known_hosts': Permission denied",
            "fatal: Unable to create '/home/dev/project/build/index.lock': Permission denied",
        ] {
            let crossing = || Crossing::unattributed_denial("uv run -", "uv run -", Some(reported));
            let c = crossing();
            assert_eq!(c.kind, CrossingKind::ShellCommandEscape);
            assert_eq!(c.route_refusal(), None, "{reported}");
            match raise_fence(&orch, "run-1", Fence::Ask, &run_request(), crossing()).await {
                FenceDecision::Deny(refusal) => assert_eq!(refusal, NO_PATH_RECOVERED),
                other => panic!("{reported}: expected the no-path refusal, got {other:?}"),
            }
        }
        assert_eq!(permission_rows(&orch).await, 0);
    }

    #[test]
    fn a_denied_items_card_states_the_access_the_rerun_gets() {
        let path = Path::new("/outside/a");
        let widened = |access| CrossingRerun::Widened { access };

        let write = Crossing::for_denied_item(
            Some(path),
            Some(&widened(CrossingAccess::Write)),
            "touch",
            "touch /outside/a",
            None,
        );
        assert_eq!(write.unapprovable, None);
        assert_eq!(write.descriptor, "/outside/a");
        assert_eq!(write.kind, CrossingKind::ShellPathCrossing);
        assert!(
            write.summary.contains("refused a write to /outside/a")
                && write.summary.contains("same fence")
                && write.summary.contains("also writable")
                && write.summary.contains("Nothing else changes"),
            "{}",
            write.summary
        );

        let read = Crossing::for_denied_item(
            Some(path),
            Some(&widened(CrossingAccess::Read)),
            "cat",
            "cat /outside/a",
            None,
        );
        assert_eq!(read.unapprovable, None);
        assert_eq!(read.descriptor, "read:/outside/a");
        assert_eq!(read.host_path(), Some(path));
    }

    #[tokio::test]
    async fn a_denied_item_with_no_bounded_rerun_is_refused_and_asks_nobody() {
        let orch = permission::testing::test_orchestrator().await;
        run_1_in_session_a(&orch).await;
        orch.containment_grants
            .grant_crossing("session-a", "/outside/a");
        let refused = CrossingRerun::Refused {
            reason: "no bounded grant here".to_string(),
        };
        let write = CrossingRerun::Widened {
            access: CrossingAccess::Write,
        };
        let path = Path::new("/outside/a");
        for (case, path, rerun, expected) in [
            (
                "the executor refused",
                Some(path),
                Some(&refused),
                "no bounded grant here",
            ),
            (
                "an older executor",
                Some(path),
                None,
                EXECUTOR_PREDATES_BOUNDED_RERUN,
            ),
            ("no path, widened", None, Some(&write), NO_PATH_RECOVERED),
        ] {
            let crossing = Crossing::for_denied_item(path, rerun, "sh -c", "mkdir x", None);
            match raise_fence(&orch, "run-1", Fence::Ask, &run_request(), crossing).await {
                FenceDecision::Deny(refusal) => assert_eq!(refusal, expected, "{case}"),
                other => panic!("{case}: expected a refusal, got {other:?}"),
            }
        }
        assert_eq!(permission_rows(&orch).await, 0);
    }

    #[tokio::test]
    async fn a_session_grant_answers_only_its_own_access() {
        let path = Path::new("/outside/a");
        let write = || Crossing::shell_path(path, "touch /outside/a");
        let read = || Crossing::read_denied(path);
        assert_eq!(
            descriptor_grant(&read().descriptor),
            Some((path.to_path_buf(), CrossingAccess::Read))
        );
        assert_eq!(
            descriptor_grant(&write().descriptor),
            Some((path.to_path_buf(), CrossingAccess::Write))
        );
        assert_eq!(descriptor_grant("git status --short"), None);

        let orch = permission::testing::test_orchestrator().await;
        let grantee = Grantee::session(Some("session-a".to_string()));
        let answered = |crossing: Crossing| {
            matches!(
                decide_without_asking(&orch, Fence::Ask, &crossing, &grantee),
                Some(FenceDecision::Allow)
            )
        };
        let grant = |descriptor: String| {
            orch.containment_grants.end_session("session-a");
            orch.containment_grants
                .grant_crossing("session-a", &descriptor);
        };

        grant(read().descriptor);
        assert!(answered(read()));
        assert!(!answered(write()));

        grant(write().descriptor);
        assert!(answered(write()));
        assert!(!answered(read()));
    }

    async fn permission_rows(orch: &Orchestrator) -> i64 {
        use cairn_core_base::storage::RowExt;
        orch.db
            .local
            .query_one("SELECT COUNT(*) FROM permission_requests", (), |row| {
                row.i64(0)
            })
            .await
            .unwrap()
    }

    async fn run_1_in_session_a(orch: &Orchestrator) {
        permission::testing::seed_permission_lineage(orch).await;
        permission::testing::seed_two_sessions(orch).await;
    }

    fn run_request() -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/wt".to_string(),
            run_id: Some("run-1".to_string()),
            tool: "run".to_string(),
            tool_use_id: Some("tool-1".to_string()),
            payload: serde_json::json!({"commands": [{"command": "touch /outside/x"}]}),
            origin: None,
        }
    }

    #[tokio::test]
    async fn a_recovered_git_internal_path_from_a_non_git_command_is_refused_with_its_route() {
        let orch = permission::testing::test_orchestrator().await;
        let path =
            "/Users/dev/.cairn-exec/managed-objects/m/repository.git/worktrees/slot-6/index.lock";
        for command in ["uv run -", "./scripts/rename.sh"] {
            let crossing = Crossing::shell_path(Path::new(path), command);
            assert_eq!(crossing.kind, CrossingKind::ShellPathCrossing);

            for fence in [Fence::Ask, Fence::Deny] {
                match raise_fence(&orch, "run-1", fence, &run_request(), crossing.clone()).await {
                    FenceDecision::Deny(_) => {}
                    other => panic!(
                        "{fence:?} {command}: expected the git-writer refusal, got {other:?}"
                    ),
                }
            }
        }
        assert_eq!(
            permission_rows(&orch).await,
            0,
            "no path-scoped crossing may reach anyone's desk"
        );
    }

    #[test]
    fn a_recovered_path_elsewhere_keeps_the_path_prompt() {
        for path in ["/outside/x", "/home/dev/project/build/index.lock"] {
            let c = Crossing::shell_path(Path::new(path), "uv run -");
            assert_eq!(c.kind, CrossingKind::ShellPathCrossing);
            assert_eq!(c.route_refusal(), None, "{path}");
        }
    }

    #[tokio::test]
    async fn a_path_denial_for_an_unrecognized_command_still_prompts() {
        let orch = permission::testing::test_orchestrator().await;
        orch.db
            .local
            .execute_script(
                "
                INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','Workspace',1,1);
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-1','ws','Project','prj','/tmp/project',1,1);
                INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                 VALUES ('issue-1','project-1',1,'Issue','active','active','none',1,1);
                INSERT INTO runs(id, issue_id, project_id, status, created_at, updated_at)
                 VALUES ('run-1','issue-1','project-1','live',1,1);
                "
                .to_string(),
            )
            .await
            .unwrap();
        let task = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                raise_fence(
                    &orch,
                    "run-1",
                    Fence::Ask,
                    &run_request(),
                    Crossing::shell_path(Path::new("/outside/x"), "touch /outside/x"),
                )
                .await
            })
        };
        for _ in 0..400 {
            if permission_rows(&orch).await > 0 || task.is_finished() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if task.is_finished() {
            match task.await.unwrap() {
                FenceDecision::Suspended => {}
                other => panic!("the fence answered without waiting on a prompt: {other:?}"),
            }
        } else {
            task.abort();
        }
        assert_eq!(permission_rows(&orch).await, 1);

        use cairn_core_base::storage::RowExt;
        let tool_input = orch
            .db
            .local
            .query_one("SELECT tool_input FROM permission_requests", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        let stored: serde_json::Value = serde_json::from_str(&tool_input).unwrap();
        assert_eq!(stored["kind"], CrossingKind::ShellPathCrossing.tag());
        assert_eq!(stored["descriptor"], "/outside/x");
    }

    #[tokio::test]
    async fn a_write_under_the_scratch_root_is_refused_by_name_on_every_surface() {
        use cairn_core_base::services::sandbox::scratch_refusal::scratch_root_refusal;
        let root = cairn_common::scratch::scratch_root();
        let sibling = root.join("triome-45-measure");
        let reported = format!(
            "mkdir: cannot create directory '{}': Permission denied",
            root.join("x").display()
        );
        type Case = (&'static str, Box<dyn Fn() -> Crossing>, String);
        let crossings: Vec<Case> = vec![
            (
                "recovered run path",
                Box::new({
                    let sibling = sibling.clone();
                    move || Crossing::shell_path(&sibling, "uv run -")
                }),
                scratch_root_refusal(&sibling),
            ),
            (
                "write verb",
                Box::new({
                    let sibling = sibling.join("notes.md");
                    move || Crossing::write_outside(&sibling)
                }),
                scratch_root_refusal(&sibling.join("notes.md")),
            ),
            (
                "reported Linux line",
                Box::new({
                    let reported = reported.clone();
                    move || Crossing::unattributed_denial("sh -c", "mkdir x", Some(&reported))
                }),
                scratch_root_refusal(&root.join("x")),
            ),
        ];

        let orch = permission::testing::test_orchestrator().await;
        run_1_in_session_a(&orch).await;
        orch.containment_grants
            .grant_crossing("session-a", &sibling.display().to_string());
        for (surface, crossing, expected) in &crossings {
            for fence in [Fence::Ask, Fence::Deny] {
                match raise_fence(&orch, "run-1", fence, &run_request(), crossing()).await {
                    FenceDecision::Deny(refusal) => assert_eq!(&refusal, expected, "{surface}"),
                    other => {
                        panic!("{surface} {fence:?}: expected the scratch refusal, got {other:?}")
                    }
                }
            }
            assert!(matches!(
                raise_fence(&orch, "run-1", Fence::Allow, &run_request(), crossing()).await,
                FenceDecision::Allow
            ));
        }
        assert_eq!(permission_rows(&orch).await, 0);
    }

    #[tokio::test]
    async fn a_write_under_tmp_is_refused_by_name_on_every_surface() {
        use cairn_core_base::services::sandbox::host_temp_refusal::host_temp_refusal;
        let answer = |path: &str| host_temp_refusal(&[PathBuf::from(path)], &[], None);
        type Case = (&'static str, fn() -> Crossing, String);
        let crossings: [Case; 3] = [
            (
                "recovered run path",
                || Crossing::shell_path(Path::new("/private/tmp/mine.rs"), "cp x /tmp/mine.rs"),
                answer("/private/tmp/mine.rs"),
            ),
            (
                "write verb",
                || Crossing::write_outside(Path::new("/tmp/notes.md")),
                answer("/tmp/notes.md"),
            ),
            (
                "reported Linux line",
                || {
                    Crossing::unattributed_denial(
                        "sh -c",
                        "cp x /tmp/mine.rs",
                        Some("cp: cannot create regular file '/tmp/mine.rs': Permission denied"),
                    )
                },
                answer("/tmp/mine.rs"),
            ),
        ];

        let orch = permission::testing::test_orchestrator().await;
        run_1_in_session_a(&orch).await;
        orch.containment_grants
            .grant_crossing("session-a", "/private/tmp/mine.rs");
        orch.containment_grants
            .grant_crossing("session-a", "/tmp/notes.md");
        for (surface, crossing, expected) in &crossings {
            for fence in [Fence::Ask, Fence::Deny] {
                match raise_fence(&orch, "run-1", fence, &run_request(), crossing()).await {
                    FenceDecision::Deny(refusal) => assert_eq!(&refusal, expected, "{surface}"),
                    other => {
                        panic!("{surface} {fence:?}: expected the /tmp refusal, got {other:?}")
                    }
                }
            }
        }
        assert_eq!(permission_rows(&orch).await, 0);

        assert_eq!(
            Crossing::shell_path(Path::new("/var/tmp/x"), "touch x").route_refusal(),
            Some(answer("/var/tmp/x"))
        );
        assert_eq!(
            Crossing::shell_path(Path::new("/var/folders/xx/yy/C/x"), "touch x").route_refusal(),
            None
        );
    }

    #[tokio::test]
    async fn a_remote_executors_scratch_root_is_refused_by_name_too() {
        let remote = Path::new("/home/dev/.cairn-executor/scratch/lab");
        let orch = permission::testing::test_orchestrator().await;
        for fence in [Fence::Ask, Fence::Deny] {
            match raise_fence(
                &orch,
                "run-1",
                fence,
                &run_request(),
                Crossing::shell_path(remote, "mkdir lab"),
            )
            .await
            {
                FenceDecision::Deny(_) => {}
                other => panic!("{fence:?}: expected the scratch refusal, got {other:?}"),
            }
        }
        assert_eq!(permission_rows(&orch).await, 0);
    }

    #[test]
    fn the_scratch_refusal_follows_the_git_refusals_and_only_covers_the_root() {
        let root = cairn_common::scratch::scratch_root();
        let tmpdir = cairn_common::paths::cairn_home().join("tmp/n1/tree/x");
        assert_eq!(
            Crossing::shell_path(&tmpdir, "uv run -").route_refusal(),
            None
        );
        assert_eq!(Crossing::read_denied(&root.join("x")).route_refusal(), None);

        let project = Path::new("/home/dev/projects/app/.cairn/scratch/x");
        assert_eq!(
            Crossing::shell_path(project, "uv run -").route_refusal(),
            None
        );
    }
}
