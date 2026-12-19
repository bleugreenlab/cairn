//! Logical namespace fence: the single primitive that gates sensitive host reads,
//! file writes, and shell commands for a fenced agent.
//!
//! All three verb handlers (`read`/`write`/`run`) detect a crossing and call
//! [`raise_fence`]. The fence consults the agent's [`Fence`] policy:
//!
//! - `Allow` — the crossing proceeds (no DB row, no prompt).
//! - `Deny` — the crossing is rejected immediately (headless/noninteractive runs).
//! - `Ask` — a session grant short-circuits to allow; otherwise the request
//!   suspends on the shared [`permission::await_permission_decision`]
//!   primitive (durable suspend, no auto-deny) and is answerable via the UI or
//!   the `permissions` resource.
//!
//! Shell `run` crossings are no longer detected by parsing the command string.
//! Each command Cairn spawns on the agent's behalf runs under a kernel
//! filesystem sandbox ([`cairn_core_base::services::sandbox`]); a blocked operation is
//! reported back as a [`cairn_core_base::services::sandbox::SandboxDenial`], and the `run`
//! handler turns that authoritative kernel denial into a [`Crossing`] and calls
//! [`raise_fence`]. This replaces the old best-effort `classify_shell_command`
//! string heuristic (which a subshell, `exec`, or env-indirection could evade)
//! with OS enforcement. The `read` and `write` handlers detect crossings by path
//! resolution, on the *same* boundary the `run` sandbox enforces: a `read` is
//! gated only when its path is in the sensitive denylist (reads are otherwise
//! broad, matching `run`); a `write` is gated when its target escapes the
//! logical project namespace. See `docs/worktree-fence.md`.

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

/// Why a crossing relayed by an executor that does not say what its rerun would
/// get cannot be approved.
const EXECUTOR_PREDATES_BOUNDED_RERUN: &str = "The executor running this item predates bounded reruns: it would rerun an approved item with no fence at all, so this crossing is refused rather than offered for approval. Updating that executor restores the prompt.";

/// The descriptor prefix of a read crossing. A session grant's descriptor is
/// what a policy is built from, and a bare path there is writable, so a read
/// needs a key of its own for a read grant to stay a read.
const READ_DESCRIPTOR_PREFIX: &str = "read:";

fn read_descriptor(path: &Path) -> String {
    format!("{READ_DESCRIPTOR_PREFIX}{}", path.display())
}

/// What a path-scoped descriptor grants: the path, and the access to it. `None`
/// for anything else, which names no path to grant.
pub(crate) fn descriptor_grant(descriptor: &str) -> Option<(PathBuf, CrossingAccess)> {
    match descriptor.strip_prefix(READ_DESCRIPTOR_PREFIX) {
        Some(path) => Some((PathBuf::from(path), CrossingAccess::Read)),
        None if descriptor.starts_with('/') => {
            Some((PathBuf::from(descriptor), CrossingAccess::Write))
        }
        None => None,
    }
}

/// Typed result of resolving the fence attached to a request. Ambient means no
/// authenticated identity was supplied; unavailable means one was supplied but
/// its context or policy could not be recovered.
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

/// What kind of boundary crossing was detected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrossingKind {
    SensitiveHostRead,
    ExternalHostWrite,
    /// A shell command referencing a resolved path outside the projection.
    ShellPathCrossing,
    /// A shell command the kernel blocked without reporting which path it
    /// touched. Separated from [`CrossingKind::ShellPathCrossing`] because
    /// there is no named path to widen, so no approval can run it: the fence
    /// refuses this kind, and only a stored row can still be answered.
    ShellCommandEscape,
}

impl CrossingKind {
    /// Stable tag stored in the request `tool_input` (so a legacy tool prompt's
    /// `tool_input` never parses as a crossing by accident).
    pub(crate) fn tag(self) -> &'static str {
        match self {
            CrossingKind::SensitiveHostRead => "sensitive_host_read",
            CrossingKind::ExternalHostWrite => "external_host_write",
            CrossingKind::ShellPathCrossing => "shell_path_crossing",
            CrossingKind::ShellCommandEscape => "shell_command_escape",
        }
    }

    /// Every kind, so a tag can be resolved back to one. A new variant that is
    /// not listed here fails [`every_kind_is_registered`], which is the test
    /// that keeps [`tag_is_path_scoped`] from silently defaulting it.
    const ALL: [CrossingKind; 4] = [
        CrossingKind::SensitiveHostRead,
        CrossingKind::ExternalHostWrite,
        CrossingKind::ShellPathCrossing,
        CrossingKind::ShellCommandEscape,
    ];

    /// Whether this kind's descriptor names a resolved host path, and therefore
    /// whether allowing it can widen anything.
    ///
    /// Exhaustive on purpose: adding a variant is a compile error here, which
    /// forces the question "what would allowing this widen?" to be answered
    /// rather than inherited.
    fn is_path_scoped(self) -> bool {
        match self {
            CrossingKind::SensitiveHostRead
            | CrossingKind::ExternalHostWrite
            | CrossingKind::ShellPathCrossing => true,
            CrossingKind::ShellCommandEscape => false,
        }
    }
}

/// Whether a **stored** crossing tag is one of the known path-scoped kinds.
///
/// Deliberately a positive test against a closed set, so an unrecognized tag is
/// treated as an escape. That covers two cases that would otherwise fail open,
/// in the one direction a security gate may fail:
///
/// - a row written by a build BEFORE the path/command split, which tagged both
///   shell crossings `shell_escape`. Pending prompts are durable and nothing
///   expires them, so an agent suspended on a command crossing across an
///   upgrade would otherwise resume able to answer a prompt that is only an
///   operator's. A descriptor-shape heuristic was considered and rejected: a normalized
///   command can begin with `/` (`/bin/cat /etc/shadow`), so it would read as a
///   path in exactly the case that matters. This over-restricts a legacy
///   path-scoped shell crossing to an operator for the life of that one pending
///   row, which is the acceptable direction;
/// - a kind added later whose author did not think about this gate.
pub(crate) fn tag_is_path_scoped(tag: &str) -> bool {
    CrossingKind::ALL
        .iter()
        .any(|kind| kind.tag() == tag && kind.is_path_scoped())
}

/// A detected boundary crossing awaiting a fence decision.
#[derive(Debug, Clone)]
pub struct Crossing {
    kind: CrossingKind,
    /// The verb that produced it: "read" | "write" | "run".
    verb: &'static str,
    /// Canonical key for session-grant matching (path or normalized command).
    pub descriptor: String,
    /// Human-readable summary for the UI and the deny message.
    summary: String,
    /// The agent's command exactly as written, for every `run` crossing
    /// whether path- or command-scoped. Consulted only for the instructive
    /// refusal, never for grant matching. Kept beside the descriptor because
    /// normalizing collapses the newlines that separate a script's commands.
    command: Option<String>,
    /// The output's own denial line, for a crossing whose path was not
    /// recovered. The agent's code wrote it, so like `command` it is consulted
    /// only for the instructive refusal, never for grant matching.
    reported: Option<String>,
    /// Why approving this crossing could not run the item, when that is so.
    /// Such a crossing is refused rather than put in front of anyone, and a
    /// session grant does not answer it either.
    unapprovable: Option<String>,
    /// Where the denied item ran, for the `fenced_command` request a refusal
    /// that no approval can answer offers instead. `None` offers nothing.
    offer: Option<RequestOffer>,
    /// The stream of the exact denied run item, not the enclosing batch.
    item_stream_id: Option<String>,
    /// The `Adjusted:` lines the denied item's `run` call carries. The stored
    /// request is the call as already read, so its replay reports none of
    /// them, and the batch's own answer was only the suspension marker: the
    /// approved replay's reply carries these.
    call_notes: Vec<String>,
}

/// What a refused `run` crossing needs to offer the operator request.
#[derive(Debug, Clone)]
struct RequestOffer {
    /// The executor's public name or stable id.
    executor: String,
    /// Whether the canonical project configuration declares the command as a
    /// check, which already runs unfenced as one.
    declared_check: bool,
}

impl Crossing {
    /// A read of a sensitive denylisted path (credential store, private key).
    /// Reads are otherwise broad; this is the only read the fence gates, kept
    /// consistent with the `run`-verb OS sandbox's read denylist.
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

    /// A kernel denial of a write to `path` inside the item that ran `command`.
    /// The summary is the approval card, so it states what the rerun gets.
    ///
    /// The descriptor is the path, so a session grant generalizes across
    /// commands touching it (parity with read/write crossings) rather than
    /// keying on the exact command bytes. The command is still carried: a
    /// recovered path does not change whether the item's blocked step has an
    /// ordinary in-sandbox route, so the instructive refusal must see it.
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

    /// A kernel denial of a read of `path` inside the item that ran `command`.
    /// Only the sensitive-read denylist refuses a read, which is what makes
    /// this the same kind as [`Crossing::read_denied`].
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

    /// The crossing for a denied `run` item, at either adjudication site.
    ///
    /// `path` is what the kernel's own record named. `rerun` is what the machine
    /// that would run the rerun said approving it gives, and it is what the card
    /// may promise, so anything short of a bounded rerun is refused here rather
    /// than asked about. `None` comes from an executor too old to say.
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

    /// Shell crossing with no recovered path. The descriptor is the normalized
    /// command.
    ///
    /// Its own kind, because no approval can run it. The others widen one named
    /// path under the same fence; here there is no path to widen, and the only
    /// other way to let the item proceed, a rerun with **no sandbox at all**, is
    /// not something an approval does. So it is refused with that reason, and
    /// the kind stays visible in a stored prompt rather than inferred later from
    /// a descriptor's shape.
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

    /// This crossing, carrying how its `run` call was read.
    pub fn with_call_notes(self, call_notes: Vec<String>) -> Self {
        Self { call_notes, ..self }
    }

    /// What a raised crossing stores as its permission's `tool_input`.
    fn stored_tool_input(&self, summary: &str, request: &McpCallbackRequest) -> serde_json::Value {
        let mut stored = serde_json::json!({
            "kind": self.kind.tag(),
            "verb": self.verb,
            "descriptor": self.descriptor,
            "summary": summary,
            "request": request,
            "item_stream_id": self.item_stream_id,
        });
        if !self.call_notes.is_empty() {
            stored["call_notes"] = serde_json::json!(self.call_notes);
        }
        stored
    }

    /// This crossing, offering a `fenced_command` request for its exact
    /// command on `executor` (a public name or stable id) when it is refused
    /// for having no path to approve.
    pub fn offering_request(self, executor: &str, declared_check: bool) -> Self {
        Crossing {
            offer: Some(RequestOffer {
                executor: executor.to_string(),
                declared_check,
            }),
            ..self
        }
    }

    /// The offer a refused command-scoped crossing appends, or `None`.
    ///
    /// Only a denial that recovered no path gets one: a path-scoped crossing
    /// has a bounded rerun or a reason specific to its path, and a spawn the
    /// fence did not confine was not refused by the fence at all. The floor is
    /// read live, so an executor that cannot take the act gets the reason
    /// rather than a request it would refuse.
    fn request_offer(&self, orch: &Orchestrator) -> Option<String> {
        if self.kind != CrossingKind::ShellCommandEscape
            || self.unapprovable.as_deref() == Some(NO_POLICY_TO_WIDEN)
        {
            return None;
        }
        let offer = self.offer.as_ref()?;
        let command = self.command.as_deref()?;
        Some(request_offer_on(
            orch,
            &offer.executor,
            command,
            offer.declared_check,
            false,
        ))
    }

    /// A kernel denial whose path was not recovered, inside the item that ran
    /// `command` (shown to the approver as `label`).
    ///
    /// Says only what is known: something the item ran was denied. The denial is
    /// usually a descendant's (the tool a script or `sh -c` started), so naming
    /// the item as what was blocked would blame a wrapper that started fine.
    /// `reported` is the output's own denial line, quoted for whoever answers;
    /// the command wrote it, so it stays in the summary and never reaches the
    /// descriptor a grant is scoped by. It may still select a refusal (see
    /// [`Crossing::route_refusal`]), because a refusal only narrows.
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

    /// The exact `tool_input` [`raise_fence`] would store for this crossing.
    ///
    /// Exists so a resolution test can seed a REAL stored prompt rather than a
    /// hand-written JSON blob that could drift from what the fence actually
    /// writes — which is how a test comes to assert something about a shape
    /// that no longer occurs.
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

    /// The host path this crossing names, or `None` for a command-scoped one.
    fn host_path(&self) -> Option<&Path> {
        self.kind.is_path_scoped().then(|| {
            Path::new(
                self.descriptor
                    .strip_prefix(READ_DESCRIPTOR_PREFIX)
                    .unwrap_or(&self.descriptor),
            )
        })
    }

    /// The instructive refusal for a crossing whose blocked step has an
    /// ordinary route inside the sandbox, or `None`.
    ///
    /// The command text is read first, because it can name the exact git
    /// subcommand. A git call made from an inline interpreter or a script is
    /// not in that text, so the denied path is read next. When the sandbox
    /// recovered it, a `run` crossing's descriptor is that path, and a
    /// git-internal one must be refused rather than prompted for, because an
    /// allow would open git's index or refs to direct writes. When it did not,
    /// the output's reported denial line stands in for it. That line is
    /// unverified, which is why it may only choose a refusal: it picks which
    /// refusal the agent reads, so a forged line can cost its author a better
    /// sentence but never widen access.
    ///
    /// A write under Cairn's scratch root is refused the same way, after the
    /// git refusals: by the path a `run` or `write` crossing names, else by the
    /// reported line. Nothing there is a workspace, and an allow would open a
    /// sibling of the job's own scratch dir that nothing owns or reclaims.
    ///
    /// A write under the machine's shared `/tmp` or `/var/tmp` is refused next,
    /// by the same
    /// two sources. The machine that ran the item normally answers it in the
    /// item's own result, naming its `$TMPDIR`, and never relays it; this
    /// catches one relayed by an executor that predates that, the `write`
    /// verb's absolute target, and a Linux denial line. The run's `$TMPDIR`
    /// takes the same write without asking anyone, so an allow would only
    /// restore the root the fence withholds.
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

/// The fence's verdict for a crossing.
#[derive(Debug)]
pub enum FenceDecision {
    /// Proceed with the crossing.
    Allow,
    /// Reject with this reason.
    Deny(String),
    /// The run durably suspended; the verb handler returns a suspend marker and
    /// the run re-drives the verb on resume.
    Suspended,
    /// The prompt boundary could not establish an answerable request. Execution
    /// remains closed, but this is infrastructure failure rather than denial.
    Unavailable(String),
}

/// Adjudicate a detected crossing under the agent's escape policy.
///
/// `run_id` is the canonical run the verb is executing under (resolved by the
/// caller). `request` is the originating verb request, embedded in the stored
/// `tool_input` so the slow-path resume can re-dispatch it verbatim.
pub async fn raise_fence(
    orch: &Orchestrator,
    run_id: &str,
    fence: Fence,
    request: &McpCallbackRequest,
    crossing: Crossing,
) -> FenceDecision {
    raise_fence_with_handoff(orch, run_id, fence, request, crossing, Handoff::Unwatched).await
}

/// [`raise_fence`] for a crossing relayed from an executor batch, whose
/// callback can close before the inline wait ends. A closed handoff withdraws
/// the request rather than parking the turn.
pub(crate) async fn raise_fence_with_handoff(
    orch: &Orchestrator,
    run_id: &str,
    fence: Fence,
    request: &McpCallbackRequest,
    crossing: Crossing,
    handoff: Handoff,
) -> FenceDecision {
    // Only an `ask` fence consults grants, so only it pays for the session read.
    let grantee = match fence {
        Fence::Ask => Grantee::for_call(orch, run_id, request).await,
        Fence::Allow | Fence::Deny => Grantee::default(),
    };
    if let Some(decision) = decide_without_asking(orch, fence, &crossing, &grantee) {
        return decision;
    }

    // Stable tool_use id so the slow-path resume attaches the synthetic
    // result to the verb call the agent is waiting on.
    let tool_use_id = request
        .tool_use_id
        .clone()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    // Retain the original call as evidence. On durable approval the stream
    // selector is checked against it again before any item is re-dispatched.
    let mut embedded = request.clone();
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

    // A crossing raised under a JavaScript cell's child call (a nested `run`
    // batch's item, on whatever task adjudicates it) waits as that child does:
    // inline to the cell's deadline, then withdrawn, never parked.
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
        // Nothing resumes an inline child, so a suspension handed back to
        // some other owner is still no answer for this crossing.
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

/// The decision a crossing gets without asking anyone: refused, allowed by the
/// fence policy, or allowed by a grant `grantee` holds. `None` means only a
/// prompt can answer it, and nothing has been recorded yet, so a caller that
/// must never ask (a `run` item served as a read) can decline the crossing here
/// instead.
pub fn decide_without_asking(
    orch: &Orchestrator,
    fence: Fence,
    crossing: &Crossing,
    grantee: &Grantee,
) -> Option<FenceDecision> {
    // A crossing that names a protected host path is refused outright, ahead of
    // the fence policy and ahead of the session-grant short circuit.
    //
    // This lives here rather than at a caller because there are two structurally
    // identical adjudication sites -- the in-runner one in `run/process.rs` and
    // the executor-relayed one in `fleet/mod.rs` -- and a rule attached to
    // either can be missed by the other, or by a third added later. Both reach
    // this function, so this is the invariant's real home.
    //
    // It does not consult `fence`, for the same reason
    // `authorization::protected` does not: containment decides whether a process
    // may cross a filesystem boundary, while this decides whether the
    // workspace's own capability set -- or the credential that approves changes
    // to it -- may be reached at all.
    if let Some(path) = crossing.host_path() {
        if let Some(refusal) =
            crate::authorization::protected::denied_path_refusal(&orch.config_dir, path)
        {
            return Some(FenceDecision::Deny(refusal.to_string()));
        }
    }

    // A blocked command whose blocked step has an ordinary route inside the
    // sandbox (a git index or ref write, named by the command, the recovered
    // path, or the output's denial line; see `command_refusal`) is answered with that
    // route instead of a prompt, so no operator is asked a question
    // whose only answers are harmful or futile. Unlike the protected-path
    // refusal above it leaves an `allow` fence alone: an agent trusted to
    // escape is spending nobody's attention, and its command does what it
    // says once unsandboxed.
    //
    // A crossing no approval could run is refused next, ahead of the session
    // grants: asking would offer an answer that changes nothing, and a grant
    // has nothing to add to the rerun either.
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
            // An unapprovable command escape still has one route that is not a
            // rerun: the operator running the exact command once. The refusal
            // offers that request; it files nothing.
            if let Some(reason) = &crossing.unapprovable {
                return Some(FenceDecision::Deny(match crossing.request_offer(orch) {
                    Some(offer) => format!("{reason}\n\n{offer}"),
                    None => reason.clone(),
                }));
            }
            // A grant answers only its own descriptor, for its own session or
            // the one call a `once` approval named. A read is not answered by a
            // write grant on its path: an agent may give itself the write, and
            // a read of the sensitive denylist is an operator's to allow.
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

/// Collapse a command to a stable descriptor for session-grant matching.
/// The one `fenced_command` offer a `run` refusal appends, for `command` on
/// `executor` (a public name or stable id). The floor is read live, so an
/// executor that cannot take the act gets the reason rather than a request it
/// would refuse.
fn request_offer_on(
    orch: &Orchestrator,
    executor: &str,
    command: &str,
    declared_check: bool,
    unsandboxed: bool,
) -> String {
    let (name, on_desktop, floor) =
        match crate::fleet::management::resolve_executor_reference(orch, executor) {
            Ok(id) => (
                crate::fleet::management::public_name(orch, &id),
                id == crate::fleet::desktop_executor(),
                crate::operator_requests::fenced_command::executor_floor(orch, &id).map(|_| ()),
            ),
            Err(error) => (executor.to_string(), false, Err(error)),
        };
    crate::operator_requests::fenced_command::offer_for(
        command,
        Some(&name),
        on_desktop,
        floor,
        declared_check,
        unsandboxed,
    )
}

/// The offer a `run` item appends when its output shows a sandbox profile
/// refused a tool that will not run inside any (the executor's typed
/// `profile_refusal`): the same command as a run request with no sandbox, on
/// the executor that ran it. Whatever the exit status: in `echo a; ps; echo
/// b` the refused part is otherwise lost behind a zero exit.
pub fn profile_refusal_offer(orch: &Orchestrator, executor: &str, command: &str) -> String {
    request_offer_on(orch, executor, command, false, true)
}

/// The offer a `run` item appends when its result names a withheld login
/// (`cairn_sandbox::withheld_login_refusal`): the same command as a run
/// request, which runs as the operator under the credential floor alone.
pub fn withheld_login_offer(orch: &Orchestrator, executor: &str, command: &str) -> String {
    request_offer_on(orch, executor, command, false, false)
}

fn normalize_command_for_descriptor(command: &str) -> String {
    normalize_command(command)
}

/// Identify the denied operation against its normalized original call. Do not
/// match command text: two items can run the same command with different settings.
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
    // Publication belongs to the original batch. A single item cannot satisfy
    // a commit request that covered siblings as well.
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

/// Resolve the effective worktree-fence policy for a run.
///
/// Path: run → job → execution → snapshot → agent.fence, applying
/// [`Fence::default`] when the field is `None`. The run ID is routed to its
/// owning private or team database before reading the execution snapshot.
/// Returns `None` when the authenticated coordinate cannot resolve; the reason
/// is [`fence_policy_for_run`]'s.
pub(crate) async fn resolve_fence_policy(
    orch: &Orchestrator,
    run_id: Option<&str>,
) -> Option<Fence> {
    fence_policy_for_run(orch, run_id?).await.ok()
}

/// [`resolve_fence_policy`], saying which link of the walk did not resolve.
///
/// The walk only answers for a job whose OWN agent some execution snapshot
/// names, so an unresolvable fence is nearly always a job that started without
/// that invariant being established. Naming the missing link is what turns a
/// refused `run` batch from a dead end into a pointer at the path that skipped it.
pub async fn fence_policy_for_run(orch: &Orchestrator, run_id: &str) -> Result<Fence, String> {
    // A live service run is fenced before any lookup that could fail.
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

    // A project service runs merged code on behalf of whoever calls it, so its
    // fence is fixed: never a prompt, never allowed. It has no execution
    // snapshot to fall through to, and must not reach the refusals below.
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

    /// A command-scoped crossing is its own kind, and that is load-bearing: the
    /// resolver reads the stored kind to decide whether allowing a stored prompt
    /// requires an operator, because such a prompt names no path to widen.
    #[test]
    fn shell_command_crossing_normalizes_descriptor() {
        let c = Crossing::shell_command("blocked".to_string(), "sudo   rm  -rf /");
        assert_eq!(
            c.descriptor,
            normalize_command_for_descriptor("sudo rm -rf /")
        );
    }

    /// posts/518: an inline `uv run -` script's git was denied its worktree
    /// index lock, the path was not recovered, and the operator got an escape
    /// prompt no answer could help. The output's denial line now selects the
    /// git-writer refusal, and still scopes nothing.
    #[tokio::test]
    async fn an_unattributed_git_internal_write_is_refused_with_its_route_and_scopes_nothing() {
        let reported = "fatal: Unable to create '/home/dev/.cairn-exec/managed-objects/e2e056b6025ecec5f1bbfb1d6fc1026e8a3b75fa93873322d535a125c6742df7/repository.git/worktrees/slot-6/index.lock': Permission denied";
        let crossing = || Crossing::unattributed_denial("uv run -", "uv run -", Some(reported));

        // Nothing a grant could be scoped by comes from the text.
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

        // An agent trusted to escape is left alone, as for a named git writer.
        assert!(matches!(
            raise_fence(&orch, "run-1", Fence::Allow, &run_request(), crossing()).await,
            FenceDecision::Allow
        ));
    }

    /// An unattributed denial whose output names anything other than a git
    /// directory's own records has no route to offer, and no path to approve:
    /// it gets the no-path refusal, and nobody is asked.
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

    /// The card promises what the rerun gets. A prompt exists only when the
    /// executor said the rerun is bounded, and a read stays a read.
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

    /// Every way a relayed denial can lack a bounded rerun is refused with its
    /// reason, under `ask` and ahead of a session grant, and nobody is asked.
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

    /// A read and a write of one path are two grants, and neither answers the
    /// other. The write may be self-approved, so if it answered the read it
    /// would launder the read past the operator gate on the sensitive denylist.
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

    /// `run-1` in `session-a` with no prompt filed, so a grant given to that
    /// session reaches the fence for `run-1`.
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

    /// An inline interpreter's git call is not in its command text, but on
    /// macOS the sandbox recovers the path it was denied. A path-scoped allow
    /// would hand the item git's index, so the recovered path selects the
    /// git-writer refusal instead, stated as the sandbox's own record.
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

    /// A recovered path outside a git directory's own records, including a
    /// file merely named `index.lock`, keeps the path-scoped prompt.
    #[test]
    fn a_recovered_path_elsewhere_keeps_the_path_prompt() {
        for path in ["/outside/x", "/home/dev/project/build/index.lock"] {
            let c = Crossing::shell_path(Path::new(path), "uv run -");
            assert_eq!(c.kind, CrossingKind::ShellPathCrossing);
            assert_eq!(c.route_refusal(), None, "{path}");
        }
    }

    /// A path denial whose command has no in-sandbox route still raises the
    /// path-scoped prompt, and the stored card states the rerun's effect.
    #[tokio::test]
    async fn a_path_denial_for_an_unrecognized_command_still_prompts() {
        let orch = permission::testing::test_orchestrator().await;
        // The stored prompt references its run.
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

    /// A write under Cairn's scratch root, however it reached the fence, is
    /// answered with the scratch refusal under `ask` and `deny`, ahead of any
    /// session grant, and puts nothing on anyone's desk; `allow` is unfenced.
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
        // A grant cannot open the root either: the refusal precedes the check.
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

    /// A write under `/tmp` that reaches the runner (relayed by an older
    /// executor, named by the `write` verb, or read off a Linux denial line) is
    /// refused by name under `ask` and `deny`, ahead of any session grant, and
    /// puts nothing on anyone's desk.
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
        // A grant made before this change cannot open it either.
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

        // `/var/tmp` is a shared temp root too; `/var/folders` is not this
        // answer's.
        assert_eq!(
            Crossing::shell_path(Path::new("/var/tmp/x"), "touch x").route_refusal(),
            Some(answer("/var/tmp/x"))
        );
        assert_eq!(
            Crossing::shell_path(Path::new("/var/folders/xx/yy/C/x"), "touch x").route_refusal(),
            None
        );
    }

    /// A remote executor's scratch root is refused by name too: an approval
    /// would open the root's path on the rerun, which would make it approvable
    /// there while it is refused here.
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

    /// A git-internal path keeps its own route even beneath the scratch root,
    /// and a path outside the root keeps the path prompt.
    #[test]
    fn the_scratch_refusal_follows_the_git_refusals_and_only_covers_the_root() {
        let root = cairn_common::scratch::scratch_root();
        let tmpdir = cairn_common::paths::cairn_home().join("tmp/n1/tree/x");
        assert_eq!(
            Crossing::shell_path(&tmpdir, "uv run -").route_refusal(),
            None
        );
        // A read is never a scratch-root write.
        assert_eq!(Crossing::read_denied(&root.join("x")).route_refusal(), None);

        // A project's own `.cairn/` folder is project content: a crossing into
        // another checkout's `.cairn/scratch` keeps today's path prompt. (The
        // node's own worktree is writable, so it never reaches this tier.)
        let project = Path::new("/home/dev/projects/app/.cairn/scratch/x");
        assert_eq!(
            Crossing::shell_path(project, "uv run -").route_refusal(),
            None
        );
    }
}
