use super::entry::is_suspension_marker;
use cairn_common::run_contract::{clamp_run_item_timeout_ms, RUN_BATCH_CEILING_MS};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::runs::batches::types::{RunPayload, RunSpec};
use cairn_fleet::placement_record::WaitHorizon;

pub(super) fn batch_execution_budget_ms(
    resolved: &[(String, Result<RunSpec, String>)],
    sequential: bool,
) -> u32 {
    let budgets: Vec<u32> = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) => {
                Some(clamp_run_item_timeout_ms(*timeout))
            }
            _ => None,
        })
        .collect();
    if budgets.is_empty() {
        return RUN_BATCH_CEILING_MS;
    }
    let budget = if sequential {
        budgets
            .into_iter()
            .fold(0u32, |total, ms| total.saturating_add(ms))
    } else {
        budgets.into_iter().max().unwrap_or(RUN_BATCH_CEILING_MS)
    };
    budget.min(RUN_BATCH_CEILING_MS)
}

// WHY: read from the payload, not the resolved items: `apply_run_item_timeouts` fills an
// omitted bound with the clamp, which would read as a declared six hours.
pub(super) fn declared_items(
    payload: &RunPayload,
) -> impl Iterator<Item = cairn_common::run_contract::DeclaredItem> + '_ {
    payload
        .commands
        .iter()
        .map(|item| cairn_common::run_contract::DeclaredItem {
            timeout_ms: item.timeout.map(u64::from),
            host_clamped: cairn_common::run_contract::is_host_clamped_item(
                item.repl.is_some(),
                item.target.as_deref(),
            ),
        })
}

pub(super) fn timeout_summary(payload: &RunPayload) -> String {
    use cairn_common::duration::format_timeout_ms;
    use cairn_common::run_contract::{declared_need, RUN_GRACE_WINDOW_MS};

    let mut lines = Vec::new();
    let mut tree_bound = true;
    let mut short_tree_bound = false;
    let items = declared_items(payload);
    for (index, (item, declared)) in payload.commands.iter().zip(items).enumerate() {
        let is_tree = item.repl.is_none()
            && (item.command.is_some()
                || item.code.is_some()
                || cairn_common::run_contract::is_skill_script(item.target.as_deref()));
        tree_bound &= is_tree;
        let Some(requested) = declared
            .timeout_ms
            .or_else(|| is_tree.then_some(u64::from(RUN_BATCH_CEILING_MS)))
        else {
            continue;
        };
        let cap = if declared.host_clamped {
            RUN_GRACE_WINDOW_MS
        } else {
            u64::from(RUN_BATCH_CEILING_MS)
        };
        let effective = requested.min(cap);
        // WHY: a bound this small is usually seconds sent as milliseconds.
        let short = effective < 10_000;
        short_tree_bound |= is_tree && short;
        if effective == requested && !short {
            continue;
        }
        let label = if payload.commands.len() == 1 {
            "Timeout".into()
        } else {
            format!("Item {} timeout", index + 1)
        };
        let effective_text = format_timeout_ms(effective);
        if effective < requested {
            lines.push(format!(
                "{label}: {effective_text} (capped from {}).",
                format_timeout_ms(requested)
            ));
        } else {
            lines.push(format!("{label}: {effective_text}."));
        }
    }
    if tree_bound && short_tree_bound {
        let queue = declared_need(declared_items(payload), payload.sequential.unwrap_or(false))
            .map_or(u64::from(RUN_BATCH_CEILING_MS), |need| {
                need.as_millis() as u64
            });
        lines.push(format!(
            "Batch queue wait limit: {}.",
            format_timeout_ms(queue)
        ));
    }
    if short_tree_bound {
        lines.push("Cell preparation counts toward the item timeout; the command may time out before it starts.".into());
    }
    lines.join("\n")
}

pub(super) fn append_timeout_summary(reply: String, summary: &str) -> String {
    if summary.is_empty() {
        return reply;
    }
    let Ok(mut envelope) = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply)
    else {
        return reply;
    };
    if is_suspension_marker(&envelope.text) {
        return reply;
    }
    envelope.timeout_summary = Some(summary.to_owned());
    serde_json::to_string(&envelope).expect("run envelope serializes")
}

pub(super) fn batch_ceiling_horizon_unix_ms(now: u64) -> u64 {
    now.saturating_add(RUN_BATCH_CEILING.as_millis() as u64)
}

pub(super) fn room_wait_horizon(
    now: u64,
    budget: Option<std::time::Duration>,
    ceiling_horizon_unix_ms: u64,
) -> (u64, Option<WaitHorizon>) {
    if let Some(ms) = budget.map(|budget| budget.as_millis() as u64) {
        let declared_horizon = now.saturating_add(ms);
        if declared_horizon < ceiling_horizon_unix_ms {
            return (declared_horizon, Some(WaitHorizon::DeclaredTimeout(ms)));
        }
    }
    (ceiling_horizon_unix_ms, None)
}

pub(super) fn apply_run_item_timeouts(resolved: &mut [(String, Result<RunSpec, String>)]) {
    for (_, spec) in resolved {
        if let Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) = spec {
            *timeout = Some(clamp_run_item_timeout_ms(*timeout));
        }
    }
}

pub(super) const RUN_GRACE_WINDOW: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_GRACE_WINDOW_MS);

pub(super) const RUN_BATCH_CEILING: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_BATCH_CEILING_MS as u64);

// WHY: `RUN_BATCH_CEILING` deliberately has no such override: shortening it would cancel every
// concurrent batch in the process.
pub(super) fn run_grace_window() -> std::time::Duration {
    std::env::var("CAIRN_RUN_GRACE_MS")
        .ok()
        .and_then(|raw| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                trimmed.parse::<u64>().ok()
            }
        })
        .map(std::time::Duration::from_millis)
        .unwrap_or(RUN_GRACE_WINDOW)
}

pub(super) fn answer_reserve() -> std::time::Duration {
    std::env::var("CAIRN_RUN_ANSWER_RESERVE_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(std::time::Duration::from_millis)
        .unwrap_or(cairn_common::callback_contract::ANSWER_RESERVE)
}

const INLINE_CHILD_WORK_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);

const INLINE_CHILD_RECORD_ROOM: std::time::Duration = std::time::Duration::from_secs(30);

pub(super) const CANCEL_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Clone, Copy, Debug)]
pub struct CallDeadlines {
    pub(super) arrival: tokio::time::Instant,
    pub(super) grace_window: std::time::Duration,
    pub grace: tokio::time::Instant,
    pub(super) work: tokio::time::Instant,
    pub(super) answer: tokio::time::Instant,
}

impl CallDeadlines {
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn for_request(arrival: tokio::time::Instant, request: &McpCallbackRequest) -> Self {
        Self::for_batch(arrival, request, None)
    }

    pub(super) fn for_batch(
        arrival: tokio::time::Instant,
        request: &McpCallbackRequest,
        expanded: Option<&serde_json::Value>,
    ) -> Self {
        use cairn_common::callback_contract::{
            effective_answer_bound, run_work_window, HostAnswerBound,
        };
        let bound = match effective_answer_bound(request) {
            HostAnswerBound::Bounded(bound) => bound,
            HostAnswerBound::Unbounded => RUN_BATCH_CEILING,
        };
        let need = run_work_window(expanded.unwrap_or(&request.payload));
        let grace = run_grace_window();
        let reserve = answer_reserve();
        let bound = if expanded.is_some() && request.is_model_facing() {
            bound.min(need.max(grace).saturating_add(reserve))
        } else {
            bound
        };
        Self::new(
            arrival,
            grace,
            reserve,
            bound,
            (need > RUN_GRACE_WINDOW).then_some(need),
        )
    }

    pub fn new(
        arrival: tokio::time::Instant,
        grace: std::time::Duration,
        reserve: std::time::Duration,
        bound: std::time::Duration,
        declared_need: Option<std::time::Duration>,
    ) -> Self {
        let room = bound.saturating_sub(reserve);
        let work_window = room.min(declared_need.map_or(grace, |need| need.max(grace)));
        Self {
            arrival,
            grace_window: grace,
            grace: arrival + grace.min(work_window),
            work: arrival + work_window,
            answer: arrival + bound,
        }
    }

    // WHY: the cell drops this call at its deadline and the drop detaches the batch, so no bound
    // here may cancel admitted work.
    pub(super) fn inline_child(
        arrival: tokio::time::Instant,
        deadline: tokio::time::Instant,
    ) -> Self {
        let to_deadline = deadline.saturating_duration_since(arrival);
        let bound = to_deadline + INLINE_CHILD_RECORD_ROOM;
        Self::new(
            arrival,
            bound,
            INLINE_CHILD_RECORD_ROOM + INLINE_CHILD_WORK_RESERVE,
            bound,
            None,
        )
    }

    pub(super) fn holds_past_grace(&self) -> bool {
        self.work > self.grace
    }
}
