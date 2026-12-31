use crate::codex::app_server::AppServerClient;
use crate::interface::rewind::{CodexHistoryMode, DeliveryReceipt, NativeRewind, ProviderPin};
use crate::interface::session::{
    ExactTurn, ExactTurnInterrupt, ExactTurnInterruptError, InputAuthor, InputError,
    InterruptCause, ServerReply, SessionControl, SessionInput, EXACT_INTERRUPT_ACK_TIMEOUT,
};
use crate::wire::codex_app_server::errors::{
    active_turn_id_from_mismatch, is_no_active_turn_error,
};
#[cfg(test)]
use crate::wire::codex_app_server::goal::GoalClearResponse;
use crate::wire::codex_app_server::goal::{parse_response, Goal, GoalResponse, GoalStatus};
use crate::wire::MessageContent;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn unix_time_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub struct CodexControl {
    client: Arc<AppServerClient>,
    thread_id: String,
    cwd: String,
    model: Option<String>,
    reasoning_effort: Option<String>,
    service_tier: Option<String>,
    current_turn_id: Arc<Mutex<Option<String>>>,
    first_turn: FirstTurn,
    history_mode: CodexHistoryMode,
    last_delivered_turn: Mutex<Option<String>>,
}

#[derive(Default)]
struct FirstTurn {
    output_schema: Option<Value>,
    transcript_preload: Option<String>,
}

impl CodexControl {
    pub fn new(
        client: Arc<AppServerClient>,
        thread_id: String,
        cwd: String,
        model: Option<String>,
        reasoning_effort: Option<String>,
        service_tier: Option<String>,
        current_turn_id: Arc<Mutex<Option<String>>>,
    ) -> Self {
        Self {
            client,
            thread_id,
            cwd,
            model,
            reasoning_effort,
            service_tier,
            current_turn_id,
            first_turn: FirstTurn::default(),
            history_mode: CodexHistoryMode::Unreported,
            last_delivered_turn: Mutex::new(None),
        }
    }

    pub fn with_history_mode(mut self, history_mode: CodexHistoryMode) -> Self {
        self.history_mode = history_mode;
        self
    }

    fn record_started_turn(&self, response: &Value) -> Result<(), String> {
        self.client.thread_progress().touch(&self.thread_id);
        let turn_id = response
            .get("turn")
            .and_then(|turn| turn.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Ok(mut delivered) = self.last_delivered_turn.lock() {
            *delivered = turn_id.clone();
        }
        if let (Some(turn_id), Ok(mut current)) = (turn_id, self.current_turn_id.lock()) {
            *current = Some(turn_id);
        }
        Ok(())
    }

    pub fn with_opening(mut self, output_schema: Option<Value>, text: Option<String>) -> Self {
        self.first_turn = FirstTurn {
            output_schema,
            transcript_preload: text,
        };
        self
    }

    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    pub fn interrupt_untracked_turn(
        &self,
        turn_id: &str,
        cause: InterruptCause,
    ) -> Result<(), String> {
        match self.send_interrupt_for_turn(turn_id, cause) {
            Ok(()) => Ok(()),
            Err(error) if is_no_active_turn_error(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub fn interrupt_exact_and_wait(
        &self,
        expected_turn_id: &str,
        cause: InterruptCause,
    ) -> Result<ExactTurnInterrupt, ExactTurnInterruptError> {
        let cached_turn_id = || {
            self.cached_turn_id()
                .map_err(ExactTurnInterruptError::Delivery)
        };
        match cached_turn_id()? {
            None => {
                return Ok(ExactTurnInterrupt::AlreadyTerminal {
                    terminal_observed_at_ms: unix_time_ms(),
                })
            }
            Some(turn_id) if turn_id != expected_turn_id => {
                return Err(ExactTurnInterruptError::TargetAdvanced(format!(
                    "active Codex turn mismatch: expected {expected_turn_id}, found {turn_id}"
                )));
            }
            Some(_) => {}
        }
        match self.send_interrupt_for_turn(expected_turn_id, cause) {
            Ok(()) => {}
            Err(error) if is_no_active_turn_error(&error) => {
                return Ok(ExactTurnInterrupt::AlreadyTerminal {
                    terminal_observed_at_ms: unix_time_ms(),
                });
            }
            Err(error) => {
                return Err(ExactTurnInterruptError::Delivery(format!(
                    "interrupt delivery failed at {}ms: {error}",
                    unix_time_ms()
                )))
            }
        }
        let interrupt_response_at_ms = unix_time_ms();
        let deadline = Instant::now() + EXACT_INTERRUPT_ACK_TIMEOUT;
        loop {
            match cached_turn_id()? {
                None => {
                    return Ok(ExactTurnInterrupt::Acknowledged {
                        interrupt_response_at_ms,
                        terminal_observed_at_ms: unix_time_ms(),
                    })
                }
                Some(turn_id) if turn_id != expected_turn_id => {
                    return Err(ExactTurnInterruptError::TargetAdvanced(format!(
                        "active Codex turn mismatch after interrupt: expected {expected_turn_id}, found {turn_id}"
                    )));
                }
                Some(_) => {}
            }
            if Instant::now() >= deadline {
                return Err(ExactTurnInterruptError::Unacknowledged(format!(
                    "interrupt acknowledgement timed out after {}ms; interrupt_response_at_ms={}; timeout_observed_at_ms={}",
                    EXACT_INTERRUPT_ACK_TIMEOUT.as_millis(),
                    interrupt_response_at_ms,
                    unix_time_ms()
                )));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn silent_for(&self) -> Option<Duration> {
        self.client.thread_progress().silent_for(&self.thread_id)
    }

    pub fn turns_in_progress(&self, deadline: Instant) -> Result<Vec<String>, String> {
        super::thread::turns_in_progress_within(&self.client, &self.thread_id, deadline)
    }

    pub fn connection_failed(&self) -> bool {
        self.client.write_failed()
    }

    pub fn serves_turn(&self, turn_id: &str) -> Result<bool, String> {
        Ok(self.cached_turn_id()?.as_deref() == Some(turn_id))
    }

    pub fn get_goal(&self) -> Result<Option<Goal>, String> {
        let value = self.client.send_request(
            "thread/goal/get",
            serde_json::json!({ "threadId": self.thread_id }),
        )?;
        Ok(parse_response::<GoalResponse>("thread/goal/get", value)?.goal)
    }

    pub fn set_goal(
        &self,
        objective: Option<&str>,
        status: Option<GoalStatus>,
        token_budget: Option<Option<u64>>,
    ) -> Result<Goal, String> {
        let mut params = serde_json::json!({ "threadId": self.thread_id });
        if let Some(objective) = objective {
            params["objective"] = serde_json::json!(objective);
        }
        if let Some(status) = status {
            params["status"] = serde_json::to_value(status).expect("goal status serializes");
        }
        if let Some(token_budget) = token_budget {
            params["tokenBudget"] = serde_json::json!(token_budget);
        }
        let value = self.client.send_request("thread/goal/set", params)?;
        parse_response::<GoalResponse>("thread/goal/set", value)?
            .goal
            .ok_or_else(|| "Invalid Codex thread/goal/set response: missing goal".to_string())
    }

    #[cfg(test)]
    fn clear_goal(&self) -> Result<bool, String> {
        let value = self.client.send_request(
            "thread/goal/clear",
            serde_json::json!({ "threadId": self.thread_id }),
        )?;
        Ok(parse_response::<GoalClearResponse>("thread/goal/clear", value)?.cleared)
    }

    pub fn send_turn(&self, content: &MessageContent) -> Result<(), InputError> {
        let input = crate::wire::codex_app_server::build_codex_input(content)
            .map_err(InputError::NotAccepted)?;
        let mut params = serde_json::json!({
            "threadId": self.thread_id,
            "cwd": self.cwd,
            "input": input,
        });
        if let Some(ref model) = self.model {
            params["model"] = serde_json::json!(model);
        }
        if let Some(ref effort) = self.reasoning_effort {
            params["effort"] = serde_json::json!(effort);
        }
        if let Some(ref tier) = self.service_tier {
            params["serviceTier"] = serde_json::json!(tier);
        }
        let result = self.client.send_input("turn/start", params)?;
        Ok(self.record_started_turn(&result)?)
    }

    pub fn interrupt(&self, cause: InterruptCause) -> Result<(), String> {
        let Some(turn_id) = self.cached_turn_id()? else {
            return Ok(());
        };

        match self.send_interrupt_for_turn(&turn_id, cause.clone()) {
            Ok(()) => Ok(()),
            Err(error) if is_no_active_turn_error(&error) => Ok(()),
            Err(error) => {
                if let Some(active_turn_id) = active_turn_id_from_mismatch(&error) {
                    if active_turn_id != turn_id {
                        self.remember_turn_id(&active_turn_id)?;
                        return match self.send_interrupt_for_turn(&active_turn_id, cause) {
                            Ok(()) => Ok(()),
                            Err(retry_error) if is_no_active_turn_error(&retry_error) => Ok(()),
                            Err(retry_error) => Err(retry_error),
                        };
                    }
                }
                Err(error)
            }
        }
    }

    fn cached_turn_id(&self) -> Result<Option<String>, String> {
        let guard = self
            .current_turn_id
            .lock()
            .map_err(|e| format!("Lock poisoned: {}", e))?;
        Ok(guard.clone())
    }

    fn remember_turn_id(&self, turn_id: &str) -> Result<(), String> {
        let mut guard = self
            .current_turn_id
            .lock()
            .map_err(|e| format!("Lock poisoned: {}", e))?;
        *guard = Some(turn_id.to_string());
        Ok(())
    }

    fn send_interrupt_for_turn(&self, turn_id: &str, cause: InterruptCause) -> Result<(), String> {
        self.client
            .interrupt_turn(&self.thread_id, turn_id, cause, None)?;
        Ok(())
    }

    pub fn take_interrupt_cause(&self, turn_id: &str) -> Option<InterruptCause> {
        self.client.take_interrupt_cause(turn_id)
    }
}

impl SessionControl for CodexControl {
    fn correlates_mcp_callbacks(&self) -> bool {
        true
    }

    fn open_turn(
        &mut self,
        content: &MessageContent,
        author: InputAuthor,
    ) -> Result<(), InputError> {
        let first_turn = std::mem::take(&mut self.first_turn);
        let content = match first_turn.transcript_preload {
            Some(text) => content.with_text(InputAuthor::Cairn.label_text(text)),
            None => author.labelled(content).into_owned(),
        };
        let mut params = serde_json::json!({
            "threadId": self.thread_id.clone(),
            "cwd": self.cwd,
            "input": crate::wire::codex_app_server::build_codex_input(&content)
                .map_err(InputError::NotAccepted)?
        });
        if let Some(ref model) = self.model {
            params["model"] = serde_json::json!(model);
        }
        if let Some(ref schema) = first_turn.output_schema {
            params["outputSchema"] = super::params::codex_strict_output_schema(schema);
        }
        let response = self.client.send_input("turn/start", params)?;
        Ok(self.record_started_turn(&response)?)
    }

    fn send(&mut self, input: &SessionInput<'_>) -> Result<(), InputError> {
        self.send_turn(&input.author.labelled(input.content))
    }

    fn interrupt(
        &mut self,
        cause: InterruptCause,
    ) -> Result<crate::interface::session::InterruptDisposition, String> {
        CodexControl::interrupt(self, cause)
            .map(|()| crate::interface::session::InterruptDisposition::SessionStays)
    }

    fn interrupt_exact_turn(
        &mut self,
        turn: ExactTurn<'_>,
        cause: InterruptCause,
    ) -> Result<ExactTurnInterrupt, ExactTurnInterruptError> {
        self.interrupt_exact_and_wait(turn.provider_turn_id, cause)
    }

    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Err("Changing Codex model mid-turn not yet supported".to_string())
    }

    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Err("Changing Codex permission mode mid-session is not yet supported".to_string())
    }

    fn reply(&mut self, id: &Value, reply: ServerReply) -> Result<(), String> {
        self.client.reply(id, reply)
    }

    fn prepare_rewind(&mut self, rewind: &NativeRewind) -> Result<String, String> {
        let before_turn = rewind
            .codex_before_turn()
            .ok_or("Codex control received another provider's rewind")?;
        if rewind.conversation_id() != self.thread_id
            || self.history_mode != CodexHistoryMode::Paginated
        {
            return Err("Codex rewind does not match this paginated conversation".into());
        }
        if let Some(turn_id) = self.cached_turn_id()? {
            self.interrupt_exact_and_wait(&turn_id, InterruptCause::OperatorStop)
                .map_err(|error| error.to_string())?;
        }
        super::thread::apply_thread_revert(&self.client, &self.thread_id, before_turn, &self.cwd)?;
        *self
            .last_delivered_turn
            .lock()
            .map_err(|error| error.to_string())? = None;
        Ok(self.thread_id.clone())
    }

    fn delivery_receipt(&self) -> Option<DeliveryReceipt> {
        let turn_id = self.last_delivered_turn.lock().ok()?.clone()?;
        Some(DeliveryReceipt::Codex {
            thread_id: self.thread_id.clone(),
            turn_id,
            history_mode: self.history_mode.clone(),
            pin: self
                .client
                .server_version()
                .map(|version| ProviderPin::new(version, crate::managed::codex::CODEX_INTEGRATION)),
        })
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[allow(clippy::type_complexity)]
    fn scripted_stdin(
        turn_id: Option<&str>,
        responses: Vec<Result<Value, String>>,
    ) -> (
        CodexControl,
        Arc<Mutex<Vec<Value>>>,
        Arc<Mutex<Option<String>>>,
    ) {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = Arc::new(AppServerClient::for_test_scripted(
            responses,
            requests.clone(),
        ));
        let current_turn_id = Arc::new(Mutex::new(turn_id.map(str::to_string)));
        (
            CodexControl::new(
                client,
                "thread-1".to_string(),
                "/worktree".to_string(),
                None,
                None,
                None,
                current_turn_id.clone(),
            ),
            requests,
            current_turn_id,
        )
    }

    fn replacement_rewind(thread: &str) -> NativeRewind {
        use crate::interface::rewind::*;
        let pin = ProviderPin::built(RewindProvider::Codex).expect("Codex has a pin");
        let checkpoint = BoundCheckpoint {
            delivery_id: "delivery".into(),
            checkpoint: ProviderCheckpoint::Codex {
                pin: pin.clone(),
                thread_id: thread.into(),
                delivered_turn_id: "turn-b".into(),
                history_mode: CodexHistoryMode::Paginated,
            },
        };
        let evidence = BoundaryEvidence {
            delivery_id: "delivery".into(),
            position: DeliveryPosition::TurnOpening,
            preceding_exchange: ExchangeOutcome::Completed,
            excluded_exchange: ExchangeOutcome::Completed,
            tool_free: true,
            source_complete: true,
        };
        let live = LiveConversation {
            provider: RewindProvider::Codex,
            conversation_id: Some(thread.into()),
            pin: Some(pin),
        };
        let RewindSelection::Native(rewind) = select_rewind(Some(&checkpoint), &evidence, &live)
        else {
            panic!("verified tool-free boundary");
        };
        rewind
    }

    #[test]
    fn live_replacement_preparation_reverts_only_its_verified_idle_thread() {
        let home = tempfile::tempdir().unwrap();
        let (control, requests, _) = scripted_stdin(
            None,
            vec![
                read_reply(home.path(), "thread-1", "/worktree"),
                Ok(json!({"result": {
                    "thread":{"id":"thread-1","forkedFromId":null,"historyMode":"paginated"}
                }})),
            ],
        );
        let mut control = control.with_history_mode(CodexHistoryMode::Paginated);
        let rewind = replacement_rewind("thread-1");
        assert_eq!(control.prepare_rewind(&rewind).unwrap(), "thread-1");
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0]["method"], "thread/read");
        assert_eq!(
            sent[0]["params"],
            json!({"threadId":"thread-1","includeTurns":false})
        );
        assert_eq!(sent[1]["method"], "thread/revert");
        assert_eq!(
            sent[1]["params"],
            json!({"threadId":"thread-1","beforeTurnId":"turn-b"})
        );
        assert!(control.delivery_receipt().is_none());
    }

    fn read_reply(home: &std::path::Path, thread: &str, folder: &str) -> Result<Value, String> {
        let rollout =
            crate::session::codex::retention::record_thread_for_test(home, thread, folder);
        Ok(json!({"result": {"thread": {"id": "thread-1", "path": rollout}}}))
    }

    #[test]
    fn a_thread_not_shown_to_be_recorded_in_its_folder_is_never_reverted() {
        let home = tempfile::tempdir().unwrap();
        for reply in [
            read_reply(home.path(), "thread-1", "/job"),
            read_reply(home.path(), "another-thread", "/worktree"),
            Ok(json!({"result": {"thread": {"id": "thread-1", "cwd": "/worktree"}}})),
            Ok(json!({"result": {"thread": {"path": home.path().join("absent")}}})),
            Err("the transport closed".to_string()),
        ] {
            let case = format!("{reply:?}");
            let (control, requests, _) = scripted_stdin(None, vec![reply]);
            let mut control = control.with_history_mode(CodexHistoryMode::Paginated);
            let error = control
                .prepare_rewind(&replacement_rewind("thread-1"))
                .unwrap_err();
            assert!(
                crate::session::codex::thread::is_recorded_elsewhere_error(&error),
                "{case}: {error}"
            );
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 1, "{case}");
            assert_eq!(sent[0]["method"], "thread/read", "{case}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn only_the_start_folder_is_resolved_when_a_recorded_folder_is_compared_with_it() {
        let home = tempfile::tempdir().unwrap();
        let real = home.path().canonicalize().unwrap().join("start");
        std::fs::create_dir(&real).unwrap();
        let link = home.path().canonicalize().unwrap().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let (real, link) = (real.to_str().unwrap(), link.to_str().unwrap());
        for (recorded, start, reverted) in
            [(link, real, false), (real, link, true), (real, real, true)]
        {
            let (control, requests, _) = scripted_stdin(
                None,
                vec![
                    read_reply(home.path(), "thread-1", recorded),
                    Ok(json!({"result": {"thread": {
                        "id": "thread-1", "forkedFromId": null, "historyMode": "paginated"
                    }}})),
                ],
            );
            let mut control = control.with_history_mode(CodexHistoryMode::Paginated);
            control.cwd = start.to_string();
            let prepared = control.prepare_rewind(&replacement_rewind("thread-1"));
            assert_eq!(prepared.is_ok(), reverted, "{recorded} in {start}");
            let sent: Vec<_> = requests
                .lock()
                .unwrap()
                .iter()
                .map(|request| request["method"].as_str().unwrap().to_string())
                .collect();
            let expected = ["thread/read", "thread/revert"];
            assert_eq!(sent, expected[..1 + usize::from(reverted)]);
        }
    }

    #[test]
    fn live_replacement_preparation_rejects_unbound_control_without_rpc() {
        let (mut control, requests, _) = scripted_stdin(None, vec![]);
        assert!(control
            .prepare_rewind(&replacement_rewind("thread-1"))
            .is_err());
        let mut control = control.with_history_mode(CodexHistoryMode::Paginated);
        assert!(control
            .prepare_rewind(&replacement_rewind("other-thread"))
            .is_err());
        assert!(requests.lock().unwrap().is_empty());
    }

    fn request_turn_ids(requests: &Arc<Mutex<Vec<Value>>>) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| {
                assert_eq!(
                    request.get("method").and_then(Value::as_str),
                    Some("turn/interrupt")
                );
                request
                    .pointer("/params/turnId")
                    .and_then(Value::as_str)
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    #[test]
    fn only_an_answered_refusal_proves_a_turn_was_not_accepted() {
        let (control, _, _) = scripted_stdin(
            None,
            vec![
                Ok(json!({"error": {"code": -32602, "message": "too large"}})),
                Err("the transport closed".to_string()),
                Ok(json!({"error": {"code": -32603, "message": "internal agent died"}})),
            ],
        );
        let content = MessageContent::text("hello");
        assert!(matches!(
            control.send_turn(&content),
            Err(InputError::NotAccepted(reason)) if reason.contains("too large")
        ));
        for _ in ["a lost reply", "an internal error"] {
            assert!(matches!(
                control.send_turn(&content),
                Err(InputError::Unconfirmed(_))
            ));
        }
        assert!(matches!(
            control.send_turn(&MessageContent::text(" ")),
            Err(InputError::NotAccepted(_))
        ));
        control.client.close_stdin();
        assert!(matches!(
            control.send_turn(&content),
            Err(InputError::NotAccepted(_))
        ));
    }

    #[test]
    fn the_delivery_receipt_names_the_turn_start_answer() {
        let (control, _, current_turn_id) = scripted_stdin(
            None,
            vec![
                Ok(json!({ "result": { "turn": { "id": "turn-a" } } })),
                Ok(json!({ "result": { "turn": { "id": "turn-b" } } })),
            ],
        );
        let mut control = control.with_history_mode(CodexHistoryMode::Paginated);
        assert_eq!(control.delivery_receipt(), None);
        control
            .open_turn(
                &MessageContent::text("first"),
                crate::interface::session::InputAuthor::Operator,
            )
            .unwrap();
        *current_turn_id.lock().unwrap() = None;
        control.send_turn(&MessageContent::text("second")).unwrap();
        *current_turn_id.lock().unwrap() = None;
        assert_eq!(
            control.delivery_receipt(),
            Some(DeliveryReceipt::Codex {
                thread_id: "thread-1".to_string(),
                turn_id: "turn-b".to_string(),
                history_mode: CodexHistoryMode::Paginated,
                pin: None,
            })
        );

        let (untold, _, _) = scripted_stdin(
            None,
            vec![Ok(json!({ "result": { "turn": { "id": "turn-a" } } }))],
        );
        untold.send_turn(&MessageContent::text("only")).unwrap();
        assert!(matches!(
            untold.delivery_receipt(),
            Some(DeliveryReceipt::Codex {
                history_mode: CodexHistoryMode::Unreported,
                ..
            })
        ));
    }

    #[test]
    fn only_the_operators_own_turns_go_out_unlabelled() {
        use crate::interface::session::RELAYED_LABEL;
        let answer = || Ok(json!({ "turn": { "id": "turn" } }));
        let sent = |requests: &Arc<Mutex<Vec<Value>>>, at: usize| {
            requests.lock().unwrap()[at]["params"]["input"][0]["text"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let labelled = format!("{RELAYED_LABEL}\n\nhello");
        for (author, expected) in [
            (InputAuthor::Operator, "hello"),
            (InputAuthor::Cairn, labelled.as_str()),
        ] {
            let (mut control, requests, _) = scripted_stdin(None, vec![answer(), answer()]);
            let content = MessageContent::text("hello");
            control.open_turn(&content, author).unwrap();
            control
                .send(&SessionInput {
                    content: &content,
                    session_id: "s",
                    parent_tool_use_id: None,
                    author,
                })
                .unwrap();
            assert_eq!(sent(&requests, 0), expected);
            assert_eq!(sent(&requests, 1), expected);
        }

        let (control, requests, _) = scripted_stdin(None, vec![answer()]);
        control
            .with_opening(None, Some("a transcript".into()))
            .open_turn(&MessageContent::text("hello"), InputAuthor::Operator)
            .unwrap();
        assert_eq!(
            sent(&requests, 0),
            format!("{RELAYED_LABEL}\n\na transcript"),
            "a transcript fallback is never the operator's own words"
        );
    }

    #[test]
    fn warm_turn_sends_native_image_without_encoded_text() {
        let (stdin, requests, _) =
            scripted_stdin(None, vec![Ok(json!({ "turn": { "id": "turn-image" } }))]);
        let content = MessageContent {
            text: "inspect image".to_string(),
            images: vec![crate::wire::MessageImage {
                mime_type: "image/png".to_string(),
                bytes: b"warm-image-payload".to_vec(),
                stored_uri: None,
            }],
        };
        stdin.send_turn(&content).unwrap();

        let requests = requests.lock().unwrap();
        let input = requests[0].pointer("/params/input").unwrap();
        assert_eq!(input[1]["type"], "image");
        let url = input[1]["url"].as_str().unwrap();
        let encoded = url.split_once(',').unwrap().1;
        assert!(!input[0]["text"].as_str().unwrap().contains(encoded));
    }

    #[test]
    fn exact_interrupt_refuses_to_retarget_a_different_turn() {
        let (stdin, requests, _) = scripted_stdin(Some("turn-other"), vec![]);
        let error = stdin
            .interrupt_exact_and_wait("turn-leased", InterruptCause::WatchdogPostTool)
            .unwrap_err();
        assert!(matches!(error, ExactTurnInterruptError::TargetAdvanced(_)));
        assert!(error
            .to_string()
            .contains("expected turn-leased, found turn-other"));
        assert!(requests.lock().unwrap().is_empty());
    }

    #[test]
    fn exact_interrupt_waits_for_the_leased_turn_to_clear() {
        let (stdin, requests, current_turn_id) =
            scripted_stdin(Some("turn-leased"), vec![Ok(Value::Null)]);
        let clearing_turn = current_turn_id.clone();
        let clearer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            *clearing_turn.lock().unwrap() = None;
        });
        assert!(matches!(
            stdin
                .interrupt_exact_and_wait("turn-leased", InterruptCause::WatchdogPostTool)
                .unwrap(),
            ExactTurnInterrupt::Acknowledged { .. }
        ));
        clearer.join().unwrap();
        assert_eq!(request_turn_ids(&requests), vec!["turn-leased"]);
    }

    #[test]
    fn exact_interrupt_rejects_a_post_delivery_turn_replacement() {
        let (stdin, _, current_turn_id) =
            scripted_stdin(Some("turn-leased"), vec![Ok(Value::Null)]);
        let replacing_turn = current_turn_id.clone();
        let replacer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            *replacing_turn.lock().unwrap() = Some("turn-other".to_string());
        });
        let error = stdin
            .interrupt_exact_and_wait("turn-leased", InterruptCause::WatchdogPostTool)
            .unwrap_err();
        replacer.join().unwrap();
        assert!(error.to_string().contains("mismatch after interrupt"));
    }

    #[test]
    fn interrupting_untracked_goal_turn_does_not_replace_newer_cached_owner() {
        let (stdin, requests, current_turn_id) =
            scripted_stdin(Some("turn-legitimate"), vec![Ok(Value::Null)]);

        stdin
            .interrupt_untracked_turn("turn-premature", InterruptCause::GoalDeferral)
            .expect("premature provider turn is interrupted");

        assert_eq!(
            current_turn_id.lock().unwrap().as_deref(),
            Some("turn-legitimate"),
            "the notification identity must not overwrite the activation owner's cached turn"
        );
        assert_eq!(
            request_turn_ids(&requests),
            vec!["turn-premature".to_string()]
        );
    }

    #[test]
    fn interrupt_retries_once_with_server_reported_active_turn_id() {
        let (stdin, requests, current_turn_id) = scripted_stdin(
            Some("turn-stale"),
            vec![
                Err(json!({
                    "code": -32600,
                    "message": "expected active turn id turn-stale but found turn-active"
                })
                .to_string()),
                Ok(Value::Null),
            ],
        );

        stdin
            .interrupt(InterruptCause::OperatorStop)
            .expect("retry should land");

        assert_eq!(
            request_turn_ids(&requests),
            vec!["turn-stale".to_string(), "turn-active".to_string()]
        );
        assert_eq!(
            current_turn_id.lock().unwrap().as_deref(),
            Some("turn-active")
        );
    }

    #[test]
    fn interrupt_treats_no_active_turn_as_already_stopped() {
        let (stdin, requests, _current_turn_id) = scripted_stdin(
            Some("turn-ending"),
            vec![Err(json!({
                "code": -32600,
                "message": "no active turn to interrupt"
            })
            .to_string())],
        );

        stdin
            .interrupt(InterruptCause::OperatorStop)
            .expect("already-stopped turn is success");

        assert_eq!(request_turn_ids(&requests), vec!["turn-ending".to_string()]);
    }

    #[test]
    fn interrupt_surfaces_unrecoverable_delivery_error() {
        let (stdin, requests, _current_turn_id) = scripted_stdin(
            Some("turn-live"),
            vec![Err(json!({
                "code": -32603,
                "message": "transport unavailable"
            })
            .to_string())],
        );

        let error = stdin
            .interrupt(InterruptCause::OperatorStop)
            .expect_err("unrecoverable error should surface");

        assert!(error.contains("transport unavailable"));
        assert_eq!(request_turn_ids(&requests), vec!["turn-live".to_string()]);
    }

    #[test]
    fn an_interrupt_leaves_its_cause_for_the_turns_terminal_notification() {
        let (stdin, _, _) = scripted_stdin(Some("turn-live"), vec![Ok(Value::Null)]);
        stdin
            .interrupt(InterruptCause::Teardown {
                exit_reason: "provider_silence_recovery".to_string(),
            })
            .unwrap();
        assert_eq!(
            stdin.take_interrupt_cause("turn-live"),
            Some(InterruptCause::Teardown {
                exit_reason: "provider_silence_recovery".to_string()
            })
        );
        assert_eq!(
            stdin.take_interrupt_cause("turn-live"),
            None,
            "a cause is taken once, by the turn's one terminal notification"
        );
    }

    #[test]
    fn the_first_cause_recorded_for_a_turn_stands() {
        let (stdin, _, _) =
            scripted_stdin(Some("turn-live"), vec![Ok(Value::Null), Ok(Value::Null)]);
        stdin
            .interrupt(InterruptCause::Teardown {
                exit_reason: "user_stop".to_string(),
            })
            .unwrap();
        stdin
            .interrupt_untracked_turn("turn-live", InterruptCause::ThreadRelease)
            .unwrap();
        assert_eq!(
            stdin.take_interrupt_cause("turn-live"),
            Some(InterruptCause::Teardown {
                exit_reason: "user_stop".to_string()
            })
        );
    }

    #[test]
    fn an_interrupt_of_an_already_ended_turn_records_nothing() {
        let (stdin, _, _) = scripted_stdin(
            Some("turn-ending"),
            vec![Err(json!({
                "code": -32600,
                "message": "no active turn to interrupt"
            })
            .to_string())],
        );
        assert_eq!(
            stdin
                .interrupt_exact_and_wait("turn-ending", InterruptCause::WatchdogPostTool)
                .map(|outcome| matches!(outcome, ExactTurnInterrupt::AlreadyTerminal { .. })),
            Ok(true)
        );
        assert_eq!(
            stdin.take_interrupt_cause("turn-ending"),
            None,
            "a turn that had already ended was not interrupted by Cairn"
        );
    }

    #[test]
    fn a_stale_target_takes_its_cause_back_and_the_retry_records_its_own() {
        let (stdin, _, _) = scripted_stdin(
            Some("turn-stale"),
            vec![
                Err(json!({
                    "code": -32600,
                    "message": "expected active turn id turn-stale but found turn-active"
                })
                .to_string()),
                Ok(Value::Null),
            ],
        );
        stdin.interrupt(InterruptCause::OperatorStop).unwrap();
        assert_eq!(stdin.take_interrupt_cause("turn-stale"), None);
        assert_eq!(
            stdin.take_interrupt_cause("turn-active"),
            Some(InterruptCause::OperatorStop)
        );
    }

    #[test]
    fn goal_requests_preserve_omitted_and_null_budget_semantics() {
        let goal = json!({ "threadId": "thread-1", "objective": "work", "status": "active",
            "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
            "createdAt": 1, "updatedAt": 1 });
        let (stdin, requests, _) = scripted_stdin(
            None,
            vec![
                Ok(json!({"result": {"goal": null}})),
                Ok(json!({"result": {"goal": goal}})),
                Ok(json!({"result": {"cleared": true}})),
            ],
        );
        assert!(stdin.get_goal().unwrap().is_none());
        stdin
            .set_goal(Some("work"), Some(GoalStatus::Active), Some(None))
            .unwrap();
        assert!(stdin.clear_goal().unwrap());
        let requests = requests.lock().unwrap();
        assert_eq!(requests[0]["method"], "thread/goal/get");
        assert_eq!(requests[1]["params"]["tokenBudget"], Value::Null);
        assert_eq!(requests[2]["method"], "thread/goal/clear");
    }
}
