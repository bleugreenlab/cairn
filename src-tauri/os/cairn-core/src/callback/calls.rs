use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use cairn_common::read::{ReadBatchEnvelope, RunBatchEnvelope, RunItemEnd, SegmentKind};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::tool_calls::{self, CallStatus, Caller, ItemOutcome, NewCall, Verb};

use super::delivery::ItemState;
use super::types::McpCallbackRequest;
use super::write_report::ChangeReport;
use crate::orchestrator::Orchestrator;

tokio::task_local! {
    static CURRENT: Arc<RecordedCall>;
}

#[derive(Debug)]
pub struct RecordedCall {
    pub id: String,
    pub number: i64,
    verb: Verb,
    db: Arc<LocalDb>,
    on_batch: AtomicBool,
}

pub type Settlement = (CallStatus, Vec<ItemOutcome>);

// WHY: `sent` matches only an id a client sent, so a write whose client sent none is named by its
// call. One Cairn could not record has no number, and only its older address reaches its outcome.
pub fn write_path(client_id: Option<&str>, number: Option<i64>, key: &str) -> Option<String> {
    let valid = |id: &&str| cairn_uri::is_valid_write_id(id);
    client_id
        .filter(valid)
        .map(|id| format!("calls?sent={id}"))
        .or_else(|| number.map(|number| format!("calls/{number}")))
        .or_else(|| Some(key).filter(valid).map(|key| format!("writes/{key}")))
}

pub fn current() -> Option<Arc<RecordedCall>> {
    CURRENT.try_with(Arc::clone).ok()
}

pub async fn scope<F: std::future::Future>(call: Option<Arc<RecordedCall>>, work: F) -> F::Output {
    match call {
        Some(call) => CURRENT.scope(call, work).await,
        None => work.await,
    }
}

// WHY: a call that cannot be recorded still runs; it only has no address.
pub async fn open(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: Option<serde_json::Value>,
    source_uri: Option<&str>,
) -> Option<Arc<RecordedCall>> {
    if !request.is_model_facing() {
        return None;
    }
    record(orch, request, payload, source_uri, Caller::Model, None).await
}

// WHY: a run becomes a batch, which needs an address whoever started it. A cell's other calls
// belong to the cell's own.
pub async fn open_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: serde_json::Value,
    caller: Caller,
) -> Option<Arc<RecordedCall>> {
    let home = cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
        .await
        .ok()?;
    // WHY: a service's home has no calls to read, so its runs keep their project request address.
    if !crate::runs::batches::detached::home_has_batches(&home) {
        return None;
    }
    let mut request = request.clone();
    // WHY: a run started inside another call shares neither its id nor its transcript entry.
    if caller != Caller::Script {
        request.callback_id = None;
        request.tool_use_id = None;
    }
    let parent = current().map(|call| call.number);
    record(orch, &request, Some(payload), None, caller, parent).await
}

async fn record(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: Option<serde_json::Value>,
    source_uri: Option<&str>,
    caller: Caller,
    parent_number: Option<i64>,
) -> Option<Arc<RecordedCall>> {
    let verb = Verb::of_tool(&request.tool)?;
    if request.run_id.as_deref().is_none_or(str::is_empty) {
        return None;
    }
    let (run, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|error| log::warn!("a `{}` call is not recorded: {error}", request.tool))
        .ok()?;
    let id = request
        .callback_id
        .clone()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let call = NewCall {
        id: id.clone(),
        job_id: run.job_id,
        run_id: run.run_id,
        tool_use_id: request.tool_use_id.clone(),
        verb,
        payload: payload.map(without_transport_keys),
        source_uri: source_uri.map(str::to_owned),
        caller,
        parent_number,
        received_ms: chrono::Utc::now().timestamp_millis(),
    };
    match tool_calls::open(&db, &call).await {
        Ok(opened) => Some(Arc::new(RecordedCall {
            id,
            number: opened.number(),
            verb,
            db,
            on_batch: AtomicBool::new(false),
        })),
        Err(error) => {
            log::warn!("a `{}` call is not recorded: {error}", request.tool);
            None
        }
    }
}

fn without_transport_keys(mut payload: serde_json::Value) -> serde_json::Value {
    cairn_common::protocol::strip_client_injected_arguments(&mut payload);
    if let Some(fields) = payload.as_object_mut() {
        fields.remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);
    }
    payload
}

impl RecordedCall {
    pub fn address(&self) -> String {
        format!("cairn:~/calls/{}", self.number)
    }

    pub async fn settle(&self, (status, items): Settlement) {
        let now = chrono::Utc::now().timestamp_millis();
        if let Err(error) = tool_calls::settle(&self.db, &self.id, status, &items, now).await {
            log::warn!("call {} keeps no outcome: {error}", self.address());
        }
    }

    pub async fn note_items(&self, content: &str) {
        let (_, items) = write_outcome(content);
        if let Err(error) = tool_calls::note_items(&self.db, &self.id, &items).await {
            log::warn!("call {} does not record its items: {error}", self.address());
        }
    }

    pub async fn settle_from(&self, content: &str) {
        if let Some(settlement) = outcome_of(self.verb, content) {
            self.settle(settlement).await;
        }
    }

    // WHY: a batch settles its call when its own task ends, which can be long after the
    // call was answered with a suspension or a handle.
    pub async fn settle_answer(&self, content: &str) {
        if !self.on_batch.load(Ordering::Acquire) {
            self.settle_from(content).await;
        }
    }

    pub async fn link_batch(&self, request_id: &str) {
        self.on_batch.store(true, Ordering::Release);
        if let Err(error) = tool_calls::link_batch(&self.db, &self.id, request_id).await {
            log::warn!(
                "call {} is not linked to its batch: {error}",
                self.address()
            );
        }
    }

    pub async fn note_change(&self) {
        if let Err(error) = tool_calls::mark_changed_state(&self.db, &self.id).await {
            log::warn!(
                "call {} does not record that it changed state: {error}",
                self.address()
            );
        }
    }
}

pub fn outcome_of(verb: Verb, content: &str) -> Option<Settlement> {
    if matches!(verb, Verb::Read | Verb::Run) {
        if let Ok(cell) = serde_json::from_str::<cairn_common::js_call::CellEnvelope>(content) {
            let status = if cell.js_failed {
                CallStatus::Failed
            } else {
                CallStatus::Succeeded
            };
            return Some((status, Vec::new()));
        }
    }
    match verb {
        Verb::Read | Verb::Search => Some(read_outcome(content)),
        Verb::Write => Some(write_outcome(content)),
        Verb::Run => run_outcome(content),
    }
}

fn read_outcome(content: &str) -> Settlement {
    let Ok(envelope) = serde_json::from_str::<ReadBatchEnvelope>(content) else {
        return (CallStatus::Refused, Vec::new());
    };
    let items: Vec<_> = envelope
        .segments
        .iter()
        .map(|segment| match segment.kind {
            SegmentKind::Error => ItemOutcome::Failed,
            _ => ItemOutcome::Succeeded,
        })
        .collect();
    (tool_calls::status_of(&items), items)
}

fn write_report(content: &str) -> Option<ChangeReport> {
    serde_json::Deserializer::from_str(content)
        .into_iter::<ChangeReport>()
        .next()
        .and_then(Result::ok)
}

pub fn is_suspended_write(content: &str) -> bool {
    use crate::authorization::prompts::{
        PROMPT_SUSPENDED_MARKER, PROMPT_SUSPENDED_OWNED_LOOP_MARKER,
    };
    use crate::execution::delegation::runtime::spawn::{
        DELEGATED_TASKS_SUSPENDED_PARENT_SUFFIX, DELEGATED_TASKS_SUSPENDED_SUFFIX,
    };
    use crate::execution::gates::resume_gate::RESUME_GATE_SUSPENDED_MARKER;
    use crate::operator_requests::wait::REQUEST_WAIT_SUSPENDED_MARKER;
    let Some(blocking) = write_report(content).and_then(|report| report.blocking) else {
        return false;
    };
    let text = blocking.text.trim();
    [
        PROMPT_SUSPENDED_MARKER,
        PROMPT_SUSPENDED_OWNED_LOOP_MARKER,
        REQUEST_WAIT_SUSPENDED_MARKER,
        RESUME_GATE_SUSPENDED_MARKER,
    ]
    .contains(&text)
        || [
            DELEGATED_TASKS_SUSPENDED_SUFFIX,
            DELEGATED_TASKS_SUSPENDED_PARENT_SUFFIX,
        ]
        .iter()
        .filter_map(|suffix| text.strip_suffix(suffix))
        .map(|text| {
            let mut remainder = text;
            while let Some((note, rest)) = remainder.split_once('\n') {
                if !note.starts_with("Adjusted: agent '") || !note.ends_with("'.") {
                    break;
                }
                remainder = rest;
            }
            remainder
        })
        .any(|summary| {
            summary.starts_with("Delegated task '")
                || summary
                    .trim_start_matches(|c: char| c.is_ascii_digit())
                    .starts_with(" delegated tasks")
        })
}

fn write_outcome(content: &str) -> Settlement {
    let Some(report) = write_report(content) else {
        return (CallStatus::Refused, Vec::new());
    };
    let applied = if report.preview {
        ItemOutcome::Succeeded
    } else {
        ItemOutcome::Applied
    };
    let mut items = std::collections::BTreeMap::new();
    for change in &report.unsettled {
        items.insert(change.index, item_outcome(change.state));
    }
    for failure in &report.failures {
        items.insert(failure.index, ItemOutcome::Failed);
    }
    for change in &report.applied {
        items.insert(change.index, applied);
    }
    let count = items.keys().next_back().map_or(0, |last| last + 1);
    let items: Vec<_> = (0..count)
        .map(|index| {
            items
                .get(&index)
                .copied()
                .unwrap_or(ItemOutcome::NotStarted)
        })
        .collect();
    (tool_calls::status_of(&items), items)
}

fn item_outcome(state: ItemState) -> ItemOutcome {
    match state {
        ItemState::Applied => ItemOutcome::Applied,
        ItemState::Failed => ItemOutcome::Failed,
        ItemState::NotStarted | ItemState::NotApplied => ItemOutcome::NotStarted,
        ItemState::Running | ItemState::Unconfirmed => ItemOutcome::Unconfirmed,
    }
}

fn run_outcome(content: &str) -> Option<Settlement> {
    let Ok(envelope) = serde_json::from_str::<RunBatchEnvelope>(content) else {
        return Some((CallStatus::Refused, Vec::new()));
    };
    if envelope.text == crate::runs::batches::settlement::RUN_BATCH_SUSPENDED_MARKER
        || envelope.text == crate::runs::batches::settlement::RUN_ITEM_SUSPENDED_MARKER
    {
        return None;
    }
    if envelope.invalid_input {
        return Some((CallStatus::Refused, Vec::new()));
    }
    if envelope.items.is_empty() {
        let status = if envelope.is_error() {
            CallStatus::Failed
        } else {
            CallStatus::Succeeded
        };
        return Some((status, Vec::new()));
    }
    let items: Vec<_> = envelope
        .items
        .iter()
        .map(|item| match item.ended {
            _ if item.succeeded => ItemOutcome::Succeeded,
            RunItemEnd::NotRun => ItemOutcome::NotStarted,
            RunItemEnd::Lost => ItemOutcome::Unconfirmed,
            _ => ItemOutcome::Failed,
        })
        .collect();
    Some((tool_calls::status_of(&items), items))
}

pub async fn settle_interrupted(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
    text: &str,
    had_no_effect: bool,
) {
    let Ok(Some(call)) = tool_calls::by_tool_use(db, run_id, tool_use_id).await else {
        return;
    };
    let items = if call.verb == Verb::Write.as_str() {
        let report = text.find("{\"").map_or("", |start| &text[start..]);
        let (_, reported) = write_outcome(report);
        if reported.is_empty() {
            let count = match &call.payload {
                tool_calls::StoredPayload::Stored(payload) => payload
                    .get(Verb::Write.items_key())
                    .and_then(serde_json::Value::as_array)
                    .map_or(0, Vec::len),
                _ => 0,
            };
            let each = if had_no_effect {
                ItemOutcome::NotStarted
            } else {
                ItemOutcome::Unconfirmed
            };
            vec![each; count]
        } else {
            reported
        }
    } else {
        Vec::new()
    };
    let now = chrono::Utc::now().timestamp_millis();
    if let Err(error) = tool_calls::settle(db, &call.id, CallStatus::Interrupted, &items, now).await
    {
        log::warn!(
            "interrupted call cairn:~/calls/{} keeps no outcome: {error}",
            call.number
        );
    }
}

pub async fn settle_resumed(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
    text: &str,
    is_error: bool,
) -> Option<String> {
    let call = match tool_calls::by_tool_use(db, run_id, tool_use_id).await {
        Ok(Some(call)) => call,
        Ok(None) => return None,
        Err(error) => {
            log::warn!("a resumed call keeps no outcome: {error}");
            return None;
        }
    };
    let reported = if call.verb == Verb::Write.as_str() {
        write_outcome(text).1
    } else {
        Vec::new()
    };
    let items = if reported.is_empty() {
        call.items
    } else {
        reported
    };
    let status = match tool_calls::status_of(&items) {
        CallStatus::Succeeded if is_error => CallStatus::Failed,
        status => status,
    };
    let now = chrono::Utc::now().timestamp_millis();
    if let Err(error) = tool_calls::settle(db, &call.id, status, &items, now).await {
        log::warn!(
            "resumed call cairn:~/calls/{} keeps no outcome: {error}",
            call.number
        );
    }
    Some(format!("Call cairn:~/calls/{}.", call.number))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use ItemOutcome::*;

    fn write(report: serde_json::Value) -> Settlement {
        outcome_of(Verb::Write, &report.to_string()).unwrap()
    }

    fn change(index: usize) -> serde_json::Value {
        json!({"index": index, "target": "t", "mode": "append", "kind": "resource", "summary": "", "error": ""})
    }

    #[test]
    fn a_write_report_says_what_each_item_did() {
        let mut unconfirmed = change(3);
        unconfirmed["state"] = json!("unconfirmed");
        unconfirmed["note"] = json!("");
        assert_eq!(
            write(json!({
                "applied": [change(0)], "failures": [change(1)], "unsettled": [unconfirmed]
            })),
            (
                CallStatus::Partial,
                vec![Applied, Failed, NotStarted, Unconfirmed]
            )
        );
        assert_eq!(
            write(json!({"applied": [change(0)], "preview": true})),
            (CallStatus::Succeeded, vec![Succeeded]),
            "a preview applies nothing"
        );
        assert_eq!(
            outcome_of(Verb::Write, "Unsupported mode").unwrap(),
            (CallStatus::Refused, vec![])
        );
    }

    #[tokio::test]
    async fn an_interrupted_write_records_what_its_notice_established() {
        let db = cairn_core_base::storage::migrated_test_db("interrupted-calls.db").await;
        let report = format!(
            "Cairn restarted. Items under applied took effect.\n{}\n\nSend the rest.",
            json!({"applied": [change(0)], "failures": [change(1)]})
        );
        for (id, text, had_no_effect, expected) in [
            ("partial", report.as_str(), false, vec![Applied, Failed]),
            (
                "none",
                "None of its items ran.",
                true,
                vec![NotStarted, NotStarted],
            ),
            (
                "unknown",
                "It may have been committed.",
                false,
                vec![Unconfirmed, Unconfirmed],
            ),
        ] {
            tool_calls::open(
                &db,
                &NewCall {
                    id: id.into(),
                    job_id: "j".into(),
                    run_id: "r".into(),
                    tool_use_id: Some(id.into()),
                    verb: Verb::Write,
                    payload: Some(json!({"changes": [{}, {}]})),
                    source_uri: None,
                    caller: Caller::Model,
                    parent_number: None,
                    received_ms: 1,
                },
            )
            .await
            .unwrap();
            settle_interrupted(&db, "r", id, text, had_no_effect).await;
            let call = tool_calls::by_tool_use(&db, "r", id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (call.status, call.items),
                (CallStatus::Interrupted, expected),
                "{id}"
            );
        }
    }

    #[tokio::test]
    async fn a_suspended_write_settles_only_when_its_answer_arrives() {
        let parked = |text: &str| {
            json!({"applied": [change(0)], "failures": [change(1)], "blocking": {"text": text}})
                .to_string()
        };
        for text in [
            crate::authorization::prompts::PROMPT_SUSPENDED_MARKER,
            crate::operator_requests::wait::REQUEST_WAIT_SUSPENDED_MARKER,
            crate::execution::gates::resume_gate::RESUME_GATE_SUSPENDED_MARKER,
            "Delegated task 'a' suspended; the parent run will resume from the real child result(s).",
            "2 delegated tasks suspended; the run will resume from the real child result(s).",
        ] {
            assert!(is_suspended_write(&parked(text)), "{text}");
        }
        for summary in ["Delegated task 'Inspect'", "2 delegated tasks"] {
            let note = "Adjusted: agent 'Build' now runs as 'agent'.";
            let handoff = format!(
                "{note}\n{summary} suspended; the run will resume from the real child result(s)."
            );
            assert!(is_suspended_write(&parked(&handoff)));
        }
        assert!(!is_suspended_write(&parked("Blue")));
        assert!(!is_suspended_write(
            &json!({"applied": [change(0)]}).to_string()
        ));

        let db = cairn_core_base::storage::migrated_test_db("suspended-writes.db").await;
        let both = parked("Blue");
        for (id, noted, answer, is_error, expected) in [
            (
                "denied",
                vec![Applied],
                "declined",
                true,
                CallStatus::Failed,
            ),
            ("done", vec![Applied], "done", false, CallStatus::Succeeded),
            (
                "answered",
                vec![Applied, Failed],
                both.as_str(),
                false,
                CallStatus::Partial,
            ),
        ] {
            let call = NewCall {
                id: id.into(),
                job_id: "j".into(),
                run_id: "r".into(),
                tool_use_id: Some(id.into()),
                verb: Verb::Write,
                payload: Some(json!({"changes": [{}, {}]})),
                source_uri: None,
                caller: Caller::Model,
                parent_number: None,
                received_ms: 1,
            };
            tool_calls::open(&db, &call).await.unwrap();
            tool_calls::note_items(&db, id, &noted).await.unwrap();
            let stored = || async {
                let call = tool_calls::by_tool_use(&db, "r", id)
                    .await
                    .unwrap()
                    .unwrap();
                (call.status, call.items)
            };
            assert_eq!(stored().await, (CallStatus::Open, noted.clone()), "{id}");
            assert!(settle_resumed(&db, "r", id, answer, is_error)
                .await
                .unwrap()
                .starts_with("Call cairn:~/calls/"));
            assert_eq!(stored().await, (expected, noted), "{id}");
        }
    }

    #[test]
    fn a_suspended_run_stays_open_and_a_settled_one_reports_its_items() {
        let run = |envelope: RunBatchEnvelope| {
            outcome_of(Verb::Run, &serde_json::to_string(&envelope).unwrap())
        };
        let suspended = RunBatchEnvelope::text(
            crate::runs::batches::settlement::RUN_BATCH_SUSPENDED_MARKER.to_string(),
        );
        assert_eq!(run(suspended), None);
        let mut settled = RunBatchEnvelope::text("out".into());
        settled.items = vec![
            cairn_common::read::RunItemStatus {
                exit_code: Some(0),
                ended: RunItemEnd::Exited,
                succeeded: true,
            },
            cairn_common::read::RunItemStatus::failed(RunItemEnd::TimedOut),
            cairn_common::read::RunItemStatus::failed(RunItemEnd::NotRun),
        ];
        assert_eq!(
            run(settled),
            Some((CallStatus::Partial, vec![Succeeded, Failed, NotStarted]))
        );
    }
}
