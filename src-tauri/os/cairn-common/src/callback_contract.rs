use std::time::Duration;

use crate::executor_protocol::RunnerCallback;
use crate::protocol::CallbackRequest;
use crate::run_contract::{
    declared_need_of_payload, is_control_flow_batch, RUN_BATCH_CEILING_MS, RUN_GRACE_WINDOW_MS,
};
use crate::write_contract::{WRITE_CHECK_INLINE_WAIT_MS, WRITE_STORE_LOCK_WAIT_MS};

pub const INLINE_DURABLE_WAIT_BUDGET: Duration = Duration::from_secs(45);

pub const CALLBACK_TIMEOUT_MARGIN: Duration = Duration::from_secs(60);

pub const RELAY_HOP_MARGIN: Duration = Duration::from_secs(15);

pub const UNBOUNDED_CALLBACK_TIMEOUT: Duration = Duration::from_secs(6 * 24 * 60 * 60);

pub const BOOKKEEPING_CALLBACK_TIMEOUT: Duration = Duration::from_secs(30);

// WHY: executors built before this contract apply this flat bound to every
// runner callback, and nothing on the wire identifies them.
pub const LEGACY_EXECUTOR_CALLBACK_TIMEOUT: Duration = Duration::from_secs(30);

pub const RELAYED_FENCE_WAIT_BUDGET: Duration = Duration::from_secs(20);

const LEGACY_HANDOFF_MARGIN: Duration = Duration::from_secs(5);

pub const FENCE_CALLBACK_TIMEOUT: Duration =
    add(RELAYED_FENCE_WAIT_BUDGET, CALLBACK_TIMEOUT_MARGIN);

const RUN_GRACE: Duration = Duration::from_millis(RUN_GRACE_WINDOW_MS);

const RUN_CEILING: Duration = Duration::from_millis(RUN_BATCH_CEILING_MS as u64);

pub const ANSWER_RESERVE: Duration = Duration::from_secs(20);

pub const LEGACY_RUN_ANSWER_BOUND: Duration = add(RUN_GRACE, ANSWER_RESERVE);

pub const LONGEST_RUN_ANSWER_BOUND: Duration = add(RUN_CEILING, ANSWER_RESERVE);

pub const AGENT_MCP_TOOL_TIMEOUT: Duration = Duration::from_secs(7 * 24 * 60 * 60);

const DEFAULT_HOST_BOUND: Duration =
    Duration::from_millis(WRITE_STORE_LOCK_WAIT_MS + WRITE_CHECK_INLINE_WAIT_MS);

const fn add(a: Duration, b: Duration) -> Duration {
    match a.checked_add(b) {
        Some(sum) => sum,
        None => panic!("callback bound overflow"),
    }
}

const fn above(outer: Duration, inner: Duration) -> bool {
    outer.as_millis() > inner.as_millis()
}

const _: () = {
    assert!(above(FENCE_CALLBACK_TIMEOUT, RELAYED_FENCE_WAIT_BUDGET));
    assert!(above(
        LEGACY_EXECUTOR_CALLBACK_TIMEOUT,
        add(RELAYED_FENCE_WAIT_BUDGET, LEGACY_HANDOFF_MARGIN)
    ));
    assert!(above(FENCE_CALLBACK_TIMEOUT, BOOKKEEPING_CALLBACK_TIMEOUT));
    assert!(above(
        AGENT_MCP_TOOL_TIMEOUT,
        add(
            add(add(RUN_CEILING, ANSWER_RESERVE), CALLBACK_TIMEOUT_MARGIN),
            RELAY_HOP_MARGIN
        )
    ));
    assert!(above(
        add(RUN_GRACE, CALLBACK_TIMEOUT_MARGIN),
        LEGACY_RUN_ANSWER_BOUND
    ));
    assert!(above(
        add(LEGACY_RUN_ANSWER_BOUND, CALLBACK_TIMEOUT_MARGIN),
        LEGACY_RUN_ANSWER_BOUND
    ));
    assert!(above(
        add(DEFAULT_HOST_BOUND, CALLBACK_TIMEOUT_MARGIN),
        DEFAULT_HOST_BOUND
    ));
    assert!(above(
        UNBOUNDED_CALLBACK_TIMEOUT,
        add(DEFAULT_HOST_BOUND, CALLBACK_TIMEOUT_MARGIN)
    ));
    assert!(above(
        UNBOUNDED_CALLBACK_TIMEOUT,
        add(add(RUN_CEILING, ANSWER_RESERVE), CALLBACK_TIMEOUT_MARGIN)
    ));
    assert!(above(
        AGENT_MCP_TOOL_TIMEOUT,
        add(
            add(UNBOUNDED_CALLBACK_TIMEOUT, CALLBACK_TIMEOUT_MARGIN),
            RELAY_HOP_MARGIN
        )
    ));
    assert!(above(RUN_GRACE, INLINE_DURABLE_WAIT_BUDGET));
    assert!(above(
        DEFAULT_HOST_BOUND,
        add(INLINE_DURABLE_WAIT_BUDGET, ANSWER_RESERVE)
    ));
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostAnswerBound {
    Bounded(Duration),
    Unbounded,
}

pub use crate::blocking_append::change_has_blocking_append;

pub fn run_work_window(payload: &serde_json::Value) -> Duration {
    if is_control_flow_batch(payload) {
        return RUN_GRACE;
    }
    declared_need_of_payload(payload)
        .map_or(RUN_GRACE, |need| need.max(RUN_GRACE))
        .min(RUN_CEILING)
}

// WHY: the caller cannot see inherited replay options or a scoped definition's timeout.
fn run_needs_host_expansion(payload: &serde_json::Value) -> bool {
    payload
        .get("from")
        .is_some_and(serde_json::Value::is_string)
        || payload
            .get("commands")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .any(|item| {
                item.get("timeout").is_none_or(serde_json::Value::is_null)
                    && item
                        .get("target")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(crate::run_admission::is_scoped_tool_target)
            })
}

pub fn host_answer_bound(request: &CallbackRequest) -> HostAnswerBound {
    let payload = crate::call_shape::shaped(&request.tool, &request.payload);
    match request.tool.as_str() {
        "run" => {
            let window = if run_needs_host_expansion(&payload) {
                RUN_CEILING
            } else {
                run_work_window(&payload)
            };
            HostAnswerBound::Bounded(add(window, ANSWER_RESERVE))
        }
        "write" if change_has_blocking_append(&payload) => HostAnswerBound::Unbounded,
        _ => HostAnswerBound::Bounded(DEFAULT_HOST_BOUND),
    }
}

pub fn effective_answer_bound(request: &CallbackRequest) -> HostAnswerBound {
    let own = host_answer_bound(request);
    match (request.answer_bound_ms.map(Duration::from_millis), own) {
        (Some(stated), _) if request.tool == "run" => {
            HostAnswerBound::Bounded(stated.min(LONGEST_RUN_ANSWER_BOUND))
        }
        (Some(stated), HostAnswerBound::Bounded(bound)) => {
            HostAnswerBound::Bounded(bound.min(stated))
        }
        (Some(stated), HostAnswerBound::Unbounded) => {
            HostAnswerBound::Bounded(stated.min(UNBOUNDED_CALLBACK_TIMEOUT))
        }
        (None, _) if request.tool == "run" => HostAnswerBound::Bounded(LEGACY_RUN_ANSWER_BOUND),
        (None, own) => own,
    }
}

pub fn stated_answer_bound_ms(request: &CallbackRequest) -> Option<u64> {
    match host_answer_bound(request) {
        HostAnswerBound::Bounded(bound) => Some(bound.as_millis() as u64),
        HostAnswerBound::Unbounded => None,
    }
}

pub fn relay_timeout(request: &CallbackRequest) -> Duration {
    match (host_answer_bound(request), effective_answer_bound(request)) {
        (HostAnswerBound::Bounded(own), HostAnswerBound::Bounded(effective)) => {
            add(own.max(effective), CALLBACK_TIMEOUT_MARGIN)
        }
        _ => UNBOUNDED_CALLBACK_TIMEOUT,
    }
}

pub fn socket_timeout(request: &CallbackRequest) -> Duration {
    add(relay_timeout(request), RELAY_HOP_MARGIN)
}

pub fn runner_callback_timeout(callback: &RunnerCallback) -> Duration {
    match callback {
        RunnerCallback::SandboxDenied { .. } => FENCE_CALLBACK_TIMEOUT,
        RunnerCallback::CacheCheckpoint { .. }
        | RunnerCallback::ProcessEvent { .. }
        | RunnerCallback::ProcessItemStarted { .. }
        | RunnerCallback::ProcessItemCompleted { .. } => BOOKKEEPING_CALLBACK_TIMEOUT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn callback_request(tool: &str, payload: serde_json::Value) -> CallbackRequest {
        CallbackRequest {
            cwd: "/tmp".to_string(),
            tool: tool.to_string(),
            payload,
            ..Default::default()
        }
    }

    fn blocking_append(collection: &str) -> CallbackRequest {
        callback_request(
            "write",
            serde_json::json!({
                "changes": [{
                    "target": format!("cairn://p/CAIRN/1621/1/builder/{collection}"),
                    "mode": "append",
                    "payload": { "prompt": "do a thing" }
                }]
            }),
        )
    }

    #[test]
    fn a_stringified_call_is_bounded_as_the_call_it_holds() {
        let plain = blocking_append("questions");
        let items = plain.payload["changes"].to_string();
        let stringified = callback_request("write", serde_json::json!({ "changes": items }));
        assert_eq!(host_answer_bound(&plain), HostAnswerBound::Unbounded);
        assert_eq!(host_answer_bound(&stringified), HostAnswerBound::Unbounded);
    }

    fn sample_requests() -> Vec<CallbackRequest> {
        vec![
            callback_request(
                "run",
                serde_json::json!({ "commands": [{ "command": "x" }] }),
            ),
            callback_request(
                "write",
                serde_json::json!({ "changes": [{ "target": "file:a", "mode": "create" }] }),
            ),
            callback_request(
                "run",
                serde_json::json!({ "commands": [{ "command": "x", "timeout": 600_000 }] }),
            ),
            callback_request(
                "run",
                serde_json::json!({ "commands": [{ "command": "x", "timeout": 99_000_000u64 }] }),
            ),
            callback_request(
                "run",
                serde_json::json!({ "commands": [{ "waitFor": { "duration": "3m" } }] }),
            ),
            callback_request("read_batch", serde_json::json!({ "paths": ["file:x"] })),
            callback_request("watch", serde_json::json!({})),
            blocking_append("tasks"),
            blocking_append("questions"),
        ]
    }

    #[test]
    fn every_bound_sits_strictly_above_the_host_budget_it_wraps() {
        for request in sample_requests() {
            let relay = relay_timeout(&request);
            let socket = socket_timeout(&request);
            match host_answer_bound(&request) {
                HostAnswerBound::Bounded(host) => assert!(
                    relay > host,
                    "{}: relay {relay:?} must outlive host {host:?}",
                    request.tool
                ),
                HostAnswerBound::Unbounded => {
                    assert_eq!(relay, UNBOUNDED_CALLBACK_TIMEOUT);
                    assert!(relay > relay_timeout(&sample_requests()[1]));
                }
            }
            assert!(
                socket > relay,
                "{}: socket {socket:?} must outlive relay {relay:?}",
                request.tool
            );
            assert!(relay > INLINE_DURABLE_WAIT_BUDGET);
        }
    }

    #[test]
    fn a_fully_declared_run_holds_the_socket_for_its_need() {
        let ten_minutes = Duration::from_secs(600);
        let bound =
            |payload: serde_json::Value| host_answer_bound(&callback_request("run", payload));
        assert_eq!(
            bound(serde_json::json!({
                "commands": [{ "command": "cargo test", "timeout": 600_000 }]
            })),
            HostAnswerBound::Bounded(ten_minutes + ANSWER_RESERVE)
        );
        assert_eq!(
            bound(serde_json::json!({
                "commands": [
                    { "command": "a", "timeout": 300_000 },
                    { "command": "b", "timeout": 300_000 }
                ],
                "sequential": true
            })),
            HostAnswerBound::Bounded(ten_minutes + ANSWER_RESERVE)
        );
        assert_eq!(
            bound(serde_json::json!({
                "commands": [
                    { "command": "a", "timeout": 600_000 },
                    { "command": "b" }
                ]
            })),
            HostAnswerBound::Bounded(LEGACY_RUN_ANSWER_BOUND)
        );
        assert_eq!(
            bound(serde_json::json!({ "commands": [{ "command": "a", "timeout": 1_000 }] })),
            HostAnswerBound::Bounded(LEGACY_RUN_ANSWER_BOUND)
        );
        assert_eq!(
            bound(serde_json::json!({
                "commands": [{ "target": "cairn://workflows/review", "timeout": 600_000 }]
            })),
            HostAnswerBound::Bounded(LEGACY_RUN_ANSWER_BOUND)
        );
        assert_eq!(
            relay_timeout(&callback_request("run", serde_json::json!({}))),
            LEGACY_RUN_ANSWER_BOUND + CALLBACK_TIMEOUT_MARGIN
        );
    }

    #[test]
    fn the_ceiling_run_socket_stays_below_the_agent_mcp_tool_timeout() {
        let request = callback_request(
            "run",
            serde_json::json!({ "commands": [{ "command": "x", "timeout": 99_000_000u64 }] }),
        );
        assert_eq!(
            host_answer_bound(&request),
            HostAnswerBound::Bounded(RUN_CEILING + ANSWER_RESERVE)
        );
        assert!(socket_timeout(&request) < AGENT_MCP_TOOL_TIMEOUT);
    }

    #[test]
    fn an_unstated_run_bound_falls_back_to_the_legacy_bound() {
        let mut request = callback_request(
            "run",
            serde_json::json!({ "commands": [{ "command": "x", "timeout": 600_000 }] }),
        );

        request.answer_bound_ms = stated_answer_bound_ms(&request);
        assert_eq!(
            effective_answer_bound(&request),
            HostAnswerBound::Bounded(Duration::from_secs(600) + ANSWER_RESERVE)
        );
        let mut read = callback_request("read_batch", serde_json::json!({ "paths": ["file:x"] }));
        assert_eq!(effective_answer_bound(&read), host_answer_bound(&read));
        read.answer_bound_ms = Some(u64::MAX);
        assert_eq!(effective_answer_bound(&read), host_answer_bound(&read));
    }

    #[test]
    fn a_run_sender_that_listens_longer_is_waited_for_up_to_the_ceiling() {
        let mut request = callback_request(
            "run",
            serde_json::json!({ "commands": [{ "command": "x" }] }),
        );
        request.answer_bound_ms = Some(3_600_000);
        assert_eq!(
            effective_answer_bound(&request),
            HostAnswerBound::Bounded(Duration::from_secs(3_600))
        );
        assert_eq!(
            relay_timeout(&request),
            Duration::from_secs(3_600) + CALLBACK_TIMEOUT_MARGIN
        );
        request.answer_bound_ms = Some(u64::MAX);
        assert_eq!(
            effective_answer_bound(&request),
            HostAnswerBound::Bounded(LONGEST_RUN_ANSWER_BOUND)
        );
        request.answer_bound_ms = stated_answer_bound_ms(&request);
        assert_eq!(
            relay_timeout(&request),
            LEGACY_RUN_ANSWER_BOUND + CALLBACK_TIMEOUT_MARGIN
        );
    }

    #[test]
    fn an_older_relay_drops_the_stated_bound_on_the_way_through() {
        #[derive(serde::Serialize, serde::Deserialize)]
        struct OlderCallbackRequest {
            cwd: String,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            run_id: Option<String>,
            tool: String,
            payload: serde_json::Value,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            tool_use_id: Option<String>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            thread_id: Option<String>,
        }
        let mut request = callback_request(
            "run",
            serde_json::json!({ "commands": [{ "command": "x", "timeout": 600_000 }] }),
        );
        request.answer_bound_ms = stated_answer_bound_ms(&request);
        let wire = serde_json::to_string(&request).unwrap();
        assert!(wire.contains("answer_bound_ms"));
        let older: OlderCallbackRequest = serde_json::from_str(&wire).unwrap();
        let forwarded = serde_json::to_string(&older).unwrap();
        let arrived: CallbackRequest = serde_json::from_str(&forwarded).unwrap();
        assert_eq!(arrived.answer_bound_ms, None);
        assert_eq!(
            effective_answer_bound(&arrived),
            HostAnswerBound::Bounded(LEGACY_RUN_ANSWER_BOUND)
        );
    }

    #[test]
    fn a_blocking_tasks_or_questions_append_is_unbounded() {
        for collection in ["tasks", "questions"] {
            assert_eq!(
                host_answer_bound(&blocking_append(collection)),
                HostAnswerBound::Unbounded,
                "{collection} append should not be undercut"
            );
        }
    }

    #[test]
    fn a_plain_write_a_non_append_and_a_read_use_the_write_bound() {
        let requests = [
            callback_request(
                "write",
                serde_json::json!({
                    "changes": [{ "target": "file:src/lib.rs", "mode": "create", "payload": { "content": "x" } }]
                }),
            ),
            callback_request(
                "write",
                serde_json::json!({
                    "changes": [{ "target": "cairn://p/CAIRN/1621/1/builder/tasks", "mode": "patch", "payload": {} }]
                }),
            ),
            callback_request("read_batch", serde_json::json!({ "paths": ["file:x"] })),
        ];
        for request in requests {
            assert_eq!(
                host_answer_bound(&request),
                HostAnswerBound::Bounded(Duration::from_millis(
                    WRITE_STORE_LOCK_WAIT_MS + WRITE_CHECK_INLINE_WAIT_MS
                ))
            );
        }
    }
}
