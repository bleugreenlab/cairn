use cairn_common::adjustment::Adjustment;
use cairn_common::protocol::CallbackRequest;
use cairn_common::read::RunBatchEnvelope;
use cairn_common::requests::RequestKind;
use serde_json::{json, Value};

use super::{normalize_cwd, parse_target, quote_directory, run_posture, FilingTarget, RunPosture};
use crate::orchestrator::Orchestrator;
use crate::runs::batches::control::NestedAnswer;

const FENCE_ALLOW: &str = "your fence is `allow`, so your own `run` runs this command; next time call `run` yourself with the same `executor`. `run` sets the login shell's PATH and no other login-shell variable, so export any other variable inside the command; if `run` fails with a sandbox refusal such as `Cannot run while sandboxed`, file again with `sandbox:\"none\"`";

const ACCEPTED_DEV_COMMAND: &str = "the operator already accepted this dev command for this project, and `run` launches it outside the fence; next time call `run` yourself";

const DECLARED_CHECK: &str = "this is a check the project declares, which `run` runs unfenced as checks do; a check request (append {suite} to `cairn:~/checks`) runs it too and records a reusable verdict";

#[doc(hidden)]
pub fn reason(posture: RunPosture) -> &'static str {
    match posture {
        RunPosture::FenceAllows | RunPosture::Fenced => FENCE_ALLOW,
        RunPosture::AcceptedDevCommand => ACCEPTED_DEV_COMMAND,
        RunPosture::DeclaredCheck => DECLARED_CHECK,
    }
}

pub struct NestedRun {
    pub envelope: RunBatchEnvelope,
    pub detached: Option<String>,
}

pub struct RanDirectly {
    pub summary: String,
    pub text: String,
    pub data: Value,
    pub batch: Option<String>,
}

impl RanDirectly {
    pub fn reply(&self) -> String {
        format!("{}\n\n{}", self.summary, self.text)
    }
}

#[doc(hidden)]
pub fn run_command(command: &str, cwd: &str) -> String {
    if cwd.is_empty() {
        command.to_string()
    } else {
        format!("cd {} || exit\n{command}", quote_directory(cwd))
    }
}

#[doc(hidden)]
pub fn run_payload(command: String, timeout: Option<u64>, executor: &str) -> Value {
    let mut item = json!({ "command": command });
    if let Some(timeout) = timeout {
        item["timeout"] = json!(timeout);
    }
    json!({ "commands": [item], "executor": { "name": executor } })
}

pub struct DirectRun {
    pub request: CallbackRequest,
    pub answer: NestedAnswer,
    posture: RunPosture,
    executor: String,
    adjustments: Vec<Adjustment>,
    home: String,
    project_id: String,
    wait: bool,
}

pub async fn plan(
    orch: &Orchestrator,
    request: &CallbackRequest,
    payload: &Value,
) -> Option<Result<DirectRun, String>> {
    let parsed = super::super::wait::split_filing(payload).ok()?;
    if parsed.input.kind != RequestKind::FencedCommand {
        return None;
    }
    let FilingTarget::Raw(target) = parse_target(parsed.input.target.as_ref()).ok()? else {
        return None;
    };
    if target.sandbox.is_some() {
        return None;
    }
    let executor_id = match target.executor.as_deref() {
        Some(reference) => {
            cairn_fleet::management::resolve_executor_reference(orch, reference).ok()?
        }
        None => cairn_fleet::handle::default_operator_executor(&orch.fleet).ok()?,
    };
    let cwd = match normalize_cwd(target.cwd.as_deref()) {
        Ok(cwd) => cwd,
        Err(error) => return Some(Err(error)),
    };
    let command = run_command(&target.command, &cwd);
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .ok()?;
    let resolution = crate::runs::branch::resolve_current_for_read(orch, request)
        .await
        .ok()?;
    let posture = match run_posture(orch, &agent.run_id, &resolution.project_id, &command).await {
        Ok(posture) => posture,
        Err(error) => return Some(Err(error)),
    };
    posture.label()?;
    let executor = cairn_fleet::management::public_name(orch, &executor_id);

    let mut nested = request.clone();
    nested.tool = "run".into();
    // WHY: The nested run must not park or steer using the outer write's tool-use identity.
    nested.tool_use_id = None;
    nested.payload = run_payload(command, target.timeout, &executor);
    Some(Ok(DirectRun {
        request: nested,
        answer: if parsed.wait {
            NestedAnswer::InlineThenHandle
        } else {
            NestedAnswer::HandleAtOnce
        },
        posture,
        executor,
        adjustments: parsed.adjustments,
        home: agent.home,
        project_id: resolution.project_id,
        wait: parsed.wait,
    }))
}

impl DirectRun {
    pub fn conclude(self, orch: &Orchestrator, ran: NestedRun) -> Result<RanDirectly, String> {
        let concluded = conclude(self.posture, &self.executor, self.adjustments, ran);
        if let (Ok(ran), Some(label)) = (&concluded, self.posture.label()) {
            let (home, executor) = (&self.home, &self.executor);
            log::info!(
                "fenced_command: ran directly through run ({label}) on {executor} from {home} in project {}",
                self.project_id
            );
            use cairn_fleet::runner_events::{RunnerEvent, RunnerEventKind};
            orch.fleet.runner_events().record(
                RunnerEvent::new(RunnerEventKind::FencedCommandRanDirectly)
                    .cause(format!("{home}: {label} on {executor}"))
                    .detail(json!({
                        "requester": home,
                        "posture": label,
                        "executor": executor,
                        "wait": self.wait,
                        "detached": ran.batch.is_some(),
                    })),
            );
        }
        concluded
    }
}

#[doc(hidden)]
pub fn conclude(
    posture: RunPosture,
    executor: &str,
    parsed: Vec<Adjustment>,
    ran: NestedRun,
) -> Result<RanDirectly, String> {
    let label = posture.label().unwrap_or("fenced");
    let adjustment = Adjustment::new(
        "payload.kind",
        "`fenced_command` (an operator request)",
        format!(
            "`run` on {executor} (`executor:{{name:\"{executor}\"}}`), with no operator request"
        ),
        reason(posture),
    );
    let mut adjustments = vec![adjustment];
    adjustments.extend(parsed);
    let summary = cairn_common::adjustment::with_summary(
        format!("Ran directly through `run` on {executor}; nothing was filed."),
        &adjustments,
    );
    let envelope = ran.envelope;
    let mut text = envelope.text;
    if let Some(timeout) = envelope.timeout_summary {
        text.push_str("\n\n");
        text.push_str(&timeout);
    }
    let refused = envelope.invalid_input || (envelope.items.is_empty() && ran.detached.is_none());
    if refused {
        return Err(format!(
            "Nothing was filed: this run request was carried out through your own `run` on {executor} ({}), and `run` refused it:\n{}",
            reason(posture),
            text
        ));
    }
    let mut data = json!({ "ranBy": "run", "executor": executor, "posture": label });
    if let Some(batch) = &ran.detached {
        data["batch"] = json!(batch);
    }
    Ok(RanDirectly {
        summary,
        text,
        data,
        batch: ran.detached,
    })
}
