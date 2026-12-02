//! Antigravity (`agy`) backend: Gemini agents run by Google's own CLI, which
//! owns its sign-in, its model calls and its agent loop. Cairn supplies the
//! instructions, the messages and its MCP server, and applies run and job
//! policy to what the session driver (`cairn_session::backends::agy`) reports.
//!
//! Policy this backend keeps (tenet 1472):
//! - The session verb only. Nothing here serves `complete`, `decide` or
//!   `embed`, and the facet refuses a tool-free launch.
//! - No credential from Cairn. The operator signs in by running `agy`
//!   themselves; a signed-out CLI holds the work as "authentication
//!   required" until they have, and Cairn never signs in.
//! - Limits come only from agy's own output. A quota holds the work until the
//!   reset agy printed; with none printed, until the operator continues it.
//!   Nothing retries on a clock of Cairn's.
//! - A turn completes only on agy's protocol result. Any other end retires
//!   the process, and the conversation continues in a new process resumed by
//!   its recorded id.
//!
//! The provider has no catalog entry yet, so no preset, allotment or setting
//! can select it; registering the backend makes it runnable for the
//! increments that add one.

use super::run_state::{
    resolve_run_db, run_backend_db, run_job_id, run_status, transition_run_to_live,
};
use super::{AgentBackend, SessionConfig};
use crate::agent_process::completion::ClaudeTurnOutcome;
use crate::models::RunStatus;
use crate::orchestrator::lifecycle::{
    apply_claude_artifact_handoff, apply_claude_turn_completion, was_host_interrupted,
    ClaudeTurnContext,
};
use crate::orchestrator::session::{
    assemble_prompt_segments, flatten_prompt_segments, insert_error_event,
    persist_system_prompt_event,
};
use crate::orchestrator::Orchestrator;
use crate::storage::{DbError, RowExt};
use cairn_models::interface::session::{
    AgySpec, ProviderSpec, SecretEnv, SessionError, SessionSpec, SessionStart,
};
use cairn_models::types::catalog::{DiscoveredModel, ServedVerb, Verb, Wire};
use cairn_models::wire::agy_stream::ProviderRefusal;
pub use cairn_session::backends::agy::AGY_BACKEND_NAME;
use cairn_session::backends::agy::{AgyHost, AgyRuntime, AgyTurnEnd};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::thread;

/// The backend key: the provider key the facet's session facts carry.
pub const AGY_BACKEND_KEY: &str = cairn_models::session::agy::AGY_PROVIDER;

pub struct AgyBackend;

impl AgentBackend for AgyBackend {
    fn name(&self) -> &str {
        AGY_BACKEND_NAME
    }

    /// Whether agy is installed, at the pinned version, is the session host's
    /// to answer at launch; there is no build of it for Windows.
    fn is_available(&self) -> Result<(), String> {
        if cfg!(windows) {
            Err("Antigravity's CLI runs only on macOS and Linux".to_string())
        } else {
            Ok(())
        }
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err(
            "Antigravity lists its models through its own CLI, which Cairn does not read yet"
                .to_string(),
        )
    }

    /// An agent session over agy's stream, and nothing else.
    fn serves(&self, _orch: &Orchestrator, _project_id: Option<&str>) -> Vec<ServedVerb> {
        vec![ServedVerb {
            verb: Verb::Session,
            wire: Wire::AgyStreamJson,
        }]
    }

    // `native_tools_removed` keeps the default refusal: agy's native tools
    // are denied by rule, not removed, and its web search stays available.

    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        _admitted: super::Admitted,
    ) -> Result<(), String> {
        if !config.bidirectional {
            return Err(
                "Antigravity runs only as a live agent session; it has no one-shot launch"
                    .to_string(),
            );
        }
        let run_id = config.run_id.clone();
        let session_id = Some(config.session_start.session_id().to_string());
        let run_db = resolve_run_db(AGY_BACKEND_NAME, orch, &run_id)?;

        // The stdio attachment authenticates by process lineage, which needs
        // no secret. One that did would have to be written into agy's MCP
        // config file, so it is refused rather than placed on disk.
        let bearer = config
            .mcp_bearer
            .as_ref()
            .ok_or_else(|| format!("run {run_id} has no MCP bearer to attach Cairn with"))?;
        if crate::mcp::run_bearer::mcp_credential_env(&config.mcp, bearer)?.is_some() {
            return Err(
                "Antigravity attaches Cairn only by process lineage; this host's attachment needs a credential, which Cairn will not write into agy's config"
                    .to_string(),
            );
        }

        let workspace = crate::workspace::instructions::read_workspace_instructions();
        let project = crate::workspace::instructions::read_project_instructions(
            std::path::Path::new(&config.working_dir),
        );
        let segments = assemble_prompt_segments(
            &crate::system_prompt::cairn_system_prompt(config.ambient),
            workspace.as_deref(),
            project.as_deref(),
            config.system_prompt_content.as_deref(),
            config.system_prompt_dynamic_tail.as_deref(),
        );
        persist_system_prompt_event(
            orch,
            &run_id,
            session_id.as_deref(),
            AGY_BACKEND_KEY,
            &segments,
        );

        let spec = SessionSpec {
            start: config.session_start.clone(),
            model: config.model.as_ref().map(|model| model.to_string()),
            // Passed through so the facet refuses what agy cannot honour,
            // rather than this backend silently dropping it.
            effort: config.reasoning_effort.clone(),
            approval: super::approval_mode(config.permissions.fence),
            output_schema: config.output_schema.clone(),
            cwd: config.working_dir.clone(),
            env: launch_env(
                &run_id,
                config
                    .identity
                    .as_ref()
                    .cloned()
                    .or_else(|| orch.get_identity()),
            ),
            mcp: Some(super::cairn_servers(&config.mcp)),
            secrets: SecretEnv::new(),
            account_id: None,
            provider: ProviderSpec::Agy(AgySpec {
                instructions: flatten_prompt_segments(&segments),
                usage_baseline: None,
            }),
        };

        let runtime = orch.models_runtime();
        let root = orch.run_bearers.pending_root(
            &config.mcp,
            crate::mcp::run_bearer::BearerScope::Run(run_id.clone()),
        );
        let launched = runtime
            .agy
            .open(runtime.host.as_ref(), spec)
            .map_err(|error| {
                let message = match &error {
                    SessionError::Spawn(reason) => format!("Failed to start Antigravity: {reason}"),
                    other => other.to_string(),
                };
                insert_error_event(orch, &run_id, session_id.as_deref(), &message);
                message
            })?;
        orch.run_bearers.record_root(
            root,
            launched
                .process
                .lock()
                .ok()
                .and_then(|child| child.as_ref().map(|child| child.id())),
        );
        if let Err(error) = transition_run_to_live(AGY_BACKEND_NAME, orch, &run_db, &run_id) {
            log::warn!("Failed to transition Antigravity run {run_id} to live: {error}");
        }

        let control = Arc::new(Mutex::new(Some(launched.control)));
        {
            let mut process = crate::agent_process::process::ActiveProcess::new(
                launched.process,
                control.clone(),
                session_id.clone(),
                run_job_id(AGY_BACKEND_NAME, &run_db, &run_id),
            );
            process.model = launched.facts.model.clone();
            process.facts = Some(launched.facts);
            orch.process_state
                .register_process(run_id.clone(), process)?;
        }
        {
            let mut guard = control.lock().map_err(|error| error.to_string())?;
            if let Some(control) = guard.as_mut() {
                control.open_turn(&config.message_content, config.opening_author)?;
            }
        }

        let confirm_conversation = matches!(config.session_start, SessionStart::New { .. });
        let orch = orch.clone();
        let emitter = orch.services.emitter.clone();
        crate::execution::jobs::spawn_reports_first_output(&orch, &run_id);
        let events = launched.events;
        thread::spawn(move || {
            let runtime = AgyRuntime {
                process_state: orch.process_state.clone(),
                boot_id: orch.boot_at.to_string(),
                host: Arc::new(AgyReaderHost {
                    transcripts: super::transcript_host::SessionTranscriptHost {
                        orch: orch.clone(),
                        emitter,
                        run_id: run_id.clone(),
                        session_id: session_id.clone(),
                        run_db: run_db.clone(),
                    },
                }),
            };
            runtime.reader_thread(&run_id, session_id, confirm_conversation, events, run_db);
        });
        Ok(())
    }

    fn supports_resume(&self) -> bool {
        true
    }

    /// A process whose turn completed takes the next message.
    fn supports_warm_processes(&self) -> bool {
        true
    }
}

/// The non-secret environment of a launch: the run identity Cairn's MCP
/// entry reports, and the git identity commits are authored with.
fn launch_env(
    run_id: &str,
    user: Option<crate::identity::UserIdentity>,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::from([("CAIRN_RUN_ID".to_string(), run_id.to_string())]);
    if let Some(user) = user {
        for (name, value) in [
            ("GIT_AUTHOR_NAME", &user.name),
            ("GIT_AUTHOR_EMAIL", &user.email),
            ("GIT_COMMITTER_NAME", &user.name),
            ("GIT_COMMITTER_EMAIL", &user.email),
        ] {
            env.insert(name.to_string(), value.clone());
        }
    }
    env
}

struct AgyReaderHost {
    transcripts: super::transcript_host::SessionTranscriptHost,
}

impl std::ops::Deref for AgyReaderHost {
    type Target = super::transcript_host::SessionTranscriptHost;
    fn deref(&self) -> &Self::Target {
        &self.transcripts
    }
}

impl AgyReaderHost {
    /// Whoever asked for this process's end (a stop, a park, a teardown, a
    /// handoff) settles the run; the reader only reports.
    fn host_owns_the_end(&self) -> bool {
        was_host_interrupted(&self.orch, &self.run_id)
            || self
                .orch
                .process_state
                .get_occupancy(&self.run_id)
                .is_none()
    }

    /// The turn ended short of completion and the process is retired. The run
    /// ends crashed with the turn interrupted, so the job stays resumable: its
    /// next message resumes the conversation in a new process.
    fn retire(&self, message: &str) {
        if !self.host_owns_the_end() {
            apply_claude_turn_completion(
                &self.orch,
                &self.emitter,
                &self.run_id,
                self.session_id.as_deref(),
                ClaudeTurnOutcome::Failed {
                    message: message.to_string(),
                },
                ClaudeTurnContext {
                    terminal_tool_completed: false,
                    terminal_interrupt_ack_pending: false,
                },
            );
        }
        crate::orchestrator::lifecycle::release_and_stop_process(&self.orch, &self.run_id);
    }

    fn hold(
        &self,
        refusal: &ProviderRefusal,
        evidence: &str,
        tool_in_flight: bool,
    ) -> Result<(), String> {
        use crate::orchestrator::wakes::{
            yield_and_arm_provider_limit_hold, ProviderLimitObservation,
            RESUME_GATE_AUTHENTICATION_REQUIRED, RESUME_GATE_TOOL_IN_FLIGHT,
            RESUME_GATE_UNDECLARED_RESET,
        };
        let now = chrono::Utc::now().timestamp();
        let hold = refusal_hold(refusal, now);
        // A tool call with no answer could run twice on resume, whatever the
        // refusal: only the operator decides.
        let gate = if tool_in_flight {
            Some(RESUME_GATE_TOOL_IN_FLIGHT)
        } else {
            match hold.gate {
                Some(HoldGate::UndeclaredReset) => Some(RESUME_GATE_UNDECLARED_RESET),
                Some(HoldGate::AuthenticationRequired) => Some(RESUME_GATE_AUTHENTICATION_REQUIRED),
                None => None,
            }
        };
        let db = self.run_db.clone();
        let run = self.run_id.clone();
        let (job_id, turn_id) = run_backend_db(AGY_BACKEND_NAME, async move {
            db.read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT r.job_id, t.id FROM runs r JOIN turns t ON t.run_id = r.id
                             WHERE r.id = ?1 ORDER BY t.sequence DESC LIMIT 1",
                            (run.as_str(),),
                        )
                        .await?;
                    let row = rows
                        .next()
                        .await?
                        .ok_or_else(|| DbError::internal("provider hold has no owning turn"))?;
                    Ok((row.text(0)?, row.text(1)?))
                })
            })
            .await
            .map_err(|error| error.to_string())
        })?;
        let observation = ProviderLimitObservation {
            job_id,
            run_id: self.run_id.clone(),
            turn_id: turn_id.clone(),
            backend: AGY_BACKEND_KEY.to_string(),
            account_id: None,
            retry_not_before: hold.retry_not_before,
            boundary_source: hold.boundary_source.to_string(),
            observed_text: Some(evidence.to_string()),
            resume_gate: gate,
            boundary_account_id: None,
            now,
        };
        let db = self.run_db.clone();
        let emitter = self.orch.services.emitter.clone();
        let held_turn = turn_id.clone();
        let armed = run_backend_db(AGY_BACKEND_NAME, async move {
            let hold = yield_and_arm_provider_limit_hold(&db, observation).await?;
            let change = cairn_db::changes::turn_db_change_for_id(&db, &held_turn, "update").await;
            let _ = emitter.emit("db-change", change);
            Ok::<_, String>(hold)
        })?;
        crate::orchestrator::lifecycle::warm_provider_held_run(&self.orch, &self.run_id);
        // The process is retired: the held work resumes in a new one.
        crate::orchestrator::lifecycle::release_and_stop_process(&self.orch, &self.run_id);
        if armed.observed_count == 1 {
            let content = hold_notice(refusal, hold.retry_not_before, tool_in_flight);
            crate::messages::transcript::insert_system_message_sync(
                &self.orch,
                &self.run_id,
                self.session_id.as_deref(),
                Some(&turn_id),
                &content,
                serde_json::json!({
                    "provider": AGY_BACKEND_KEY,
                    "kind": match refusal {
                        ProviderRefusal::Quota { .. } => "provider_limit_hold",
                        ProviderRefusal::AuthenticationRequired => "authentication_required",
                    },
                    "retryNotBefore": hold.retry_not_before,
                    "boundarySource": hold.boundary_source,
                    "resumeGate": gate,
                }),
            )?;
        }
        Ok(())
    }
}

impl AgyHost for AgyReaderHost {
    fn transcripts(&self) -> &dyn cairn_session::transcripts::TranscriptHost {
        &self.transcripts
    }

    fn error(&self, message: &str) {
        insert_error_event(
            &self.orch,
            &self.run_id,
            self.session_id.as_deref(),
            message,
        );
    }

    fn first_output(&self) {
        crate::execution::jobs::spawn_produced_first_output(&self.orch, &self.run_id);
    }

    fn complete(&self, end: AgyTurnEnd, terminal_tool_called: bool) {
        match end {
            AgyTurnEnd::Completed => apply_claude_turn_completion(
                &self.orch,
                &self.emitter,
                &self.run_id,
                self.session_id.as_deref(),
                ClaudeTurnOutcome::Completed,
                ClaudeTurnContext {
                    terminal_tool_completed: terminal_tool_called,
                    terminal_interrupt_ack_pending: false,
                },
            ),
            // The work was handed off before the process was stopped.
            AgyTurnEnd::Interrupted { .. } if terminal_tool_called => {
                apply_claude_artifact_handoff(&self.orch, &self.emitter, &self.run_id);
                crate::orchestrator::lifecycle::release_and_stop_process(&self.orch, &self.run_id);
            }
            AgyTurnEnd::Interrupted { message } | AgyTurnEnd::Failed { message } => {
                self.retire(&message)
            }
            AgyTurnEnd::Refused {
                refusal,
                evidence,
                message,
                tool_in_flight,
            } => {
                if let Err(error) = self.hold(&refusal, &evidence, tool_in_flight) {
                    log::warn!("Could not hold Antigravity run {}: {error}", self.run_id);
                    self.error(&format!(
                        "Cairn could not hold this work after Antigravity's refusal ({error}); it failed instead: {message}"
                    ));
                    self.retire(&message);
                }
            }
        }
    }

    fn recover_watchdog(
        &self,
        identity: &cairn_session::runs::watchdog_ledger::WatchdogIdentity,
        now: i64,
    ) -> Result<(), String> {
        crate::orchestrator::lifecycle::recover_provider_watchdog(&self.orch, identity, now)
            .map(|_| ())
    }

    /// Every turn the stream owed was reported before this. A process that a
    /// completed turn left warm, and that then died (a hard kill, an exit),
    /// ends its run as an exit: the conversation resumes from its id.
    fn eof(&self) {
        let status = run_status(AGY_BACKEND_NAME, &self.run_db, &self.run_id);
        let active = matches!(status.as_deref(), Some("starting" | "live"));
        if !active {
            return;
        }
        if self.host_owns_the_end() {
            crate::orchestrator::lifecycle::finalize_run(
                &self.orch,
                &self.run_id,
                RunStatus::Exited,
            );
            return;
        }
        let message = "Antigravity's process ended without completing the turn";
        let owned = crate::orchestrator::lifecycle::record_run_failure_if_active(
            &self.orch,
            &self.run_id,
            Some(&crate::models::TurnEndReason::Crash.to_string()),
            message,
        )
        .unwrap_or(true);
        if owned {
            self.error(message);
            crate::orchestrator::lifecycle::finalize_run(
                &self.orch,
                &self.run_id,
                RunStatus::Crashed,
            );
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldGate {
    UndeclaredReset,
    AuthenticationRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RefusalHold {
    retry_not_before: Option<i64>,
    boundary_source: &'static str,
    gate: Option<HoldGate>,
}

/// How a refusal holds the work. A quota waits on the reset agy printed, and
/// only a future one; anything else waits on the operator, never on a clock.
fn refusal_hold(refusal: &ProviderRefusal, now: i64) -> RefusalHold {
    match refusal {
        ProviderRefusal::Quota { resets_at } => {
            let reset = resets_at
                .as_deref()
                .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
                .map(|at| at.timestamp())
                .filter(|at| *at > now);
            match reset {
                Some(at) => RefusalHold {
                    retry_not_before: Some(at),
                    boundary_source: "agy_reported_reset",
                    gate: None,
                },
                None => RefusalHold {
                    retry_not_before: None,
                    boundary_source: "agy_no_reset",
                    gate: Some(HoldGate::UndeclaredReset),
                },
            }
        }
        ProviderRefusal::AuthenticationRequired => RefusalHold {
            retry_not_before: None,
            boundary_source: "authentication_required",
            gate: Some(HoldGate::AuthenticationRequired),
        },
    }
}

fn hold_notice(refusal: &ProviderRefusal, reset: Option<i64>, tool_in_flight: bool) -> String {
    let stamp = |at: i64| crate::clock::stamp(at).unwrap_or_else(|| at.to_string());
    let what = match (refusal, reset) {
        (ProviderRefusal::AuthenticationRequired, _) => {
            return "Authentication required: Antigravity's CLI is not signed in. Sign in by running `agy` yourself in a terminal on this machine, then continue this work. Cairn never signs in for you.".to_string();
        }
        (ProviderRefusal::Quota { .. }, Some(at)) => format!(
            "Antigravity reported a usage limit that resets at {}. Work is held until then",
            stamp(at)
        ),
        (ProviderRefusal::Quota { .. }, None) => {
            "Antigravity reported a usage limit without a reset time. Work is held until you continue it".to_string()
        }
    };
    if tool_in_flight {
        format!("{what}; a tool call was still waiting for its result, so it will not resume by itself, because resuming could run that call again. Continue it once you have checked.")
    } else if reset.is_some() {
        format!("{what}, then continues automatically.")
    } else {
        format!("{what}.")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_796_000_000;

    #[test]
    fn a_quota_waits_only_on_a_future_reset_agy_printed() {
        let hold = refusal_hold(
            &ProviderRefusal::Quota {
                resets_at: Some("2026-12-08T19:53:36Z".to_string()),
            },
            NOW,
        );
        assert_eq!(hold.retry_not_before, Some(1_796_759_616));
        assert_eq!(hold.gate, None);

        for resets_at in [None, Some("2020-01-01T00:00:00Z"), Some("not a time")] {
            let hold = refusal_hold(
                &ProviderRefusal::Quota {
                    resets_at: resets_at.map(str::to_string),
                },
                NOW,
            );
            assert_eq!(hold.retry_not_before, None, "{resets_at:?}");
            assert_eq!(hold.gate, Some(HoldGate::UndeclaredReset), "{resets_at:?}");
        }
    }

    #[test]
    fn a_signed_out_cli_waits_on_the_operator() {
        let hold = refusal_hold(&ProviderRefusal::AuthenticationRequired, NOW);
        assert_eq!(hold.retry_not_before, None);
        assert_eq!(hold.gate, Some(HoldGate::AuthenticationRequired));
        let notice = hold_notice(&ProviderRefusal::AuthenticationRequired, None, false);
        assert!(notice.starts_with("Authentication required"), "{notice}");
        assert!(notice.contains("running `agy` yourself"), "{notice}");
    }

    /// Tenet 1472: the session verb, over agy's own wire, and nothing a
    /// one-shot route could select. Native tools are denied by rule, not
    /// removed, so the backend never claims their removal.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_registered_backend_serves_only_sessions() {
        let orch = crate::orchestrator::models::tests::bare_orchestrator().await;
        let backend = super::super::backend_for_name(Some(AGY_BACKEND_KEY));
        assert_eq!(backend.name(), AGY_BACKEND_NAME);
        assert_eq!(
            backend.serves(&orch, None),
            vec![ServedVerb {
                verb: Verb::Session,
                wire: Wire::AgyStreamJson,
            }]
        );
        assert!(backend
            .response_completion_availability(&orch, None)
            .is_err());
        assert!(backend.native_tools_removed().is_err());
    }
}
