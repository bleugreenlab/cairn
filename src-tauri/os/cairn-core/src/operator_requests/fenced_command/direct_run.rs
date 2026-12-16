//! Run requests the filer's own `run` already runs (cairn/9530).
//!
//! A raw `fenced_command` filing asks the operator to run one command outside
//! the filer's fence. When the filer's `run` would already run that exact
//! command (its fence is `allow`, or the command is a check the project
//! declares or a dev command the operator accepted), the operator's press adds
//! nothing, so the filing is carried out through that `run` instead of being
//! filed: a nested call into the run handler, under the run's own admission,
//! fence, credential floor and containment. No operator grant is minted and
//! no request row is written. The reply is the run's result, headed by one
//! `Adjusted:` line naming the change (tenet 1463).
//!
//! A filing with `sandbox: "none"` and a declared filing never take this path:
//! both ask for what only the operator's act gives.
//!
//! The run handler lives above this crate, so the work is split: [`plan`]
//! judges a filing and builds the nested `run` request, the caller runs it
//! through the run handler, and [`DirectRun::conclude`] turns what it
//! answered into the write item's reply. The resource layer's one entry that
//! answers a filing without filing it tries the read
//! ([`super::read_alternative::serve_filing`]) first, then this.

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

fn reason(posture: RunPosture) -> &'static str {
    match posture {
        RunPosture::FenceAllows | RunPosture::Fenced => FENCE_ALLOW,
        RunPosture::AcceptedDevCommand => ACCEPTED_DEV_COMMAND,
        RunPosture::DeclaredCheck => DECLARED_CHECK,
    }
}

/// What a nested run answered with.
pub struct NestedRun {
    pub envelope: RunBatchEnvelope,
    /// The batch's handle when the call answered with it and the batch runs
    /// on; its result reaches the job as a notice.
    pub detached: Option<String>,
}

/// A filing carried out through the filer's own `run`.
pub struct RanDirectly {
    /// The write item's applied summary: what happened, then each
    /// `Adjusted:` line.
    pub summary: String,
    /// The run's own result: its output and exit status, or the batch's
    /// handle when it runs on detached.
    pub text: String,
    /// `{ranBy, executor, posture}`, and `batch` when the run detached.
    pub data: Value,
    /// The batch's handle when the run detached.
    pub batch: Option<String>,
}

impl RanDirectly {
    /// The summary and the run's result as one reply, for a filing that does
    /// not hold its call.
    pub fn reply(&self) -> String {
        format!("{}\n\n{}", self.summary, self.text)
    }
}

/// The command `run` executes for a filing: the filing's command, preceded by
/// a `cd` into its checkout-relative `cwd` on a line of its own, so a failed
/// `cd` runs no part of it (as [`super::lift_filing`] rewrites a `cwd`
/// outside the checkout).
fn run_command(command: &str, cwd: &str) -> String {
    if cwd.is_empty() {
        command.to_string()
    } else {
        format!("cd {} || exit\n{command}", quote_directory(cwd))
    }
}

/// The `run` payload a filing becomes. The executor is named on the call, so
/// it overrides any node default; no `commit_msg`, so a managed branch's
/// tracked changes are discarded as a `fenced_command` act's are.
fn run_payload(command: String, timeout: Option<u64>, executor: &str) -> Value {
    let mut item = json!({ "command": command });
    if let Some(timeout) = timeout {
        item["timeout"] = json!(timeout);
    }
    json!({ "commands": [item], "executor": { "name": executor } })
}

/// A filing the filer's own `run` would run, ready to run: the nested `run`
/// request and how its call answers, with what the reply and the count need.
pub struct DirectRun {
    /// A clone of the filing's callback, as `run` with the filing's command.
    pub request: CallbackRequest,
    pub answer: NestedAnswer,
    posture: RunPosture,
    executor: String,
    adjustments: Vec<Adjustment>,
    home: String,
    project_id: String,
    wait: bool,
}

/// Judge a run request: `Some` when the filer's own `run` would run it, with
/// `Err` for a `cwd` filing would refuse too, and `None` to leave it to the
/// filing path.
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
            crate::fleet::management::resolve_executor_reference(orch, reference).ok()?
        }
        None => crate::fleet::desktop_executor().to_string(),
    };
    let cwd = match normalize_cwd(target.cwd.as_deref()) {
        Ok(cwd) => cwd,
        Err(error) => return Some(Err(error)),
    };
    let command = run_command(&target.command, &cwd);
    let agent = crate::callback::run_context::authenticated_agent(&orch.db, request)
        .await
        .ok()?;
    let resolution = crate::runs::branch::resolve_current_for_read(orch, request)
        .await
        .ok()?;
    let posture = run_posture(orch, &agent.run_id, &resolution.project_id, &command).await;
    posture.label()?;
    let executor = crate::fleet::management::public_name(orch, &executor_id);

    let mut nested = request.clone();
    nested.tool = "run".into();
    // The write's tool use is not the run's: without one the batch is never
    // correlated with, steered through, or parked on the write's call.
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
    /// The write item's reply to what the nested run answered, and the count:
    /// the log line and the `fenced_command_ran_directly` runner event, both
    /// only for a batch `run` carried out, since one it refused started no
    /// work.
    pub fn conclude(self, orch: &Orchestrator, ran: NestedRun) -> Result<RanDirectly, String> {
        let concluded = conclude(self.posture, &self.executor, self.adjustments, ran);
        if let (Ok(ran), Some(label)) = (&concluded, self.posture.label()) {
            let (home, executor) = (&self.home, &self.executor);
            log::info!(
                "fenced_command: ran directly through run ({label}) on {executor} from {home} in project {}",
                self.project_id
            );
            use crate::fleet::runner_events::{RunnerEvent, RunnerEventKind};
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

/// The reply to a filing the nested run answered: the run's result headed by
/// the `Adjusted:` lines, or `Err` when `run` refused the batch. A command
/// that ran and exited non-zero is still carried out; only a batch that ran
/// nothing and runs on nowhere was refused.
fn conclude(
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
    let refused = envelope.invalid_input || (envelope.items.is_empty() && ran.detached.is_none());
    if refused {
        return Err(format!(
            "Nothing was filed: this run request was carried out through your own `run` on {executor} ({}), and `run` refused it:\n{}",
            reason(posture),
            envelope.text
        ));
    }
    let mut data = json!({ "ranBy": "run", "executor": executor, "posture": label });
    if let Some(batch) = &ran.detached {
        data["batch"] = json!(batch);
    }
    Ok(RanDirectly {
        summary,
        text: envelope.text,
        data,
        batch: ran.detached,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The command is judged as `run` executes it, so a checkout-relative cwd
    /// is a first line of its own that ends the script when it fails.
    #[test]
    fn a_cwd_becomes_the_run_commands_first_line() {
        assert_eq!(run_command("make", ""), "make");
        assert_eq!(run_command("make", "web"), "cd web || exit\nmake");
        assert_eq!(
            run_command("make", "my dir/x"),
            "cd 'my dir/x' || exit\nmake"
        );
    }

    /// The filing's timeout is the item's, its executor is the call's, and no
    /// commit is asked for.
    #[test]
    fn the_run_payload_carries_the_timeout_and_executor_and_no_commit() {
        assert_eq!(
            run_payload("echo hi".into(), Some(30_000), "studio"),
            json!({"commands":[{"command":"echo hi","timeout":30_000}],"executor":{"name":"studio"}})
        );
        assert_eq!(
            run_payload("echo hi".into(), None, "local"),
            json!({"commands":[{"command":"echo hi"}],"executor":{"name":"local"}})
        );
    }

    fn nested(text: &str, detached: Option<&str>) -> NestedRun {
        NestedRun {
            envelope: cairn_common::read::RunBatchEnvelope {
                text: text.into(),
                images: Vec::new(),
                invalid_input: false,
                data: None,
                over_ceiling: None,
                items: Vec::new(),
                batch: None,
                handle: None,
            },
            detached: detached.map(str::to_string),
        }
    }

    /// A batch `run` refused (it ran nothing and runs on nowhere) is the
    /// item's failure, and so is never counted as a run; a detached batch is
    /// carried out and names its handle.
    #[test]
    fn a_refused_batch_is_a_failure_and_a_detached_one_a_run() {
        let Err(refused) = conclude(
            RunPosture::FenceAllows,
            "local",
            Vec::new(),
            nested("This batch is already running", None),
        ) else {
            panic!("a batch that ran nothing is refused");
        };
        assert!(refused.starts_with("Nothing was filed"), "{refused}");
        assert!(
            refused.contains("This batch is already running"),
            "{refused}"
        );

        let mut invalid = nested("bad shape", Some("cairn:~/batches/1"));
        invalid.envelope.invalid_input = true;
        assert!(conclude(RunPosture::FenceAllows, "local", Vec::new(), invalid).is_err());

        let Ok(ran) = conclude(
            RunPosture::DeclaredCheck,
            "studio",
            Vec::new(),
            nested("still running", Some("cairn:~/batches/7")),
        ) else {
            panic!("a detached batch runs on");
        };
        assert_eq!(ran.batch.as_deref(), Some("cairn:~/batches/7"));
        assert_eq!(
            ran.data,
            json!({"ranBy":"run","executor":"studio","posture":"declared_check","batch":"cairn:~/batches/7"})
        );
        assert!(ran
            .summary
            .contains("`run` on studio (`executor:{name:\"studio\"}`)"));
    }

    /// Each posture that runs directly says why in its own words.
    #[test]
    fn each_posture_names_its_reason() {
        assert!(reason(RunPosture::FenceAllows).contains("fence is `allow`"));
        assert!(reason(RunPosture::FenceAllows).contains("sandbox:\"none\""));
        assert!(reason(RunPosture::AcceptedDevCommand).contains("accepted this dev command"));
        assert!(reason(RunPosture::DeclaredCheck).contains("cairn:~/checks"));
        assert_eq!(RunPosture::Fenced.label(), None);
    }
}
