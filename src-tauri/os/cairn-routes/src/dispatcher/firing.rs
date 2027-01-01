use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::{ChannelDestination, RouteFact, RouteSink};
use cairn_core_base::storage::NewRouteFiring;
use serde_json::Value;

#[derive(Clone, Copy)]
pub(super) enum FiringSink<'a> {
    Route(&'a RouteSink),
    Decision(&'a str),
}

#[derive(Clone, Copy)]
pub(super) struct Firing<'a> {
    pub(super) route_id: &'a str,
    pub(super) scope_key: &'a str,
    pub(super) project_id: Option<&'a str>,
    pub(super) fact: &'a RouteFact,
    pub(super) sink: FiringSink<'a>,
    pub(super) created_at: i64,
    pub(super) fact_log_id: Option<i64>,
}

pub(super) struct Outcome {
    pub(super) status: &'static str,
    pub(super) drop_reason: Option<&'static str>,
    pub(super) sink_ref: Option<String>,
    pub(super) payload: Option<String>,
    pub(super) error: Option<String>,
}

impl Outcome {
    pub(super) fn delivering(sink_ref: Option<String>, payload: Option<String>) -> Self {
        Self {
            status: "delivering",
            drop_reason: None,
            sink_ref,
            payload,
            error: None,
        }
    }

    pub(super) fn dropped(reason: &'static str) -> Self {
        Self {
            status: "dropped",
            drop_reason: Some(reason),
            sink_ref: None,
            payload: None,
            error: None,
        }
    }

    pub(super) fn sink_drop(drop: SinkDrop, payload: Option<String>) -> Self {
        Self {
            sink_ref: drop.sink_ref,
            payload,
            error: Some(drop.error),
            ..Self::dropped(drop.reason)
        }
    }

    pub(super) fn delivery(result: Result<String, String>, payload: Option<String>) -> Self {
        match result {
            Ok(sink_ref) => Self {
                status: "fired",
                drop_reason: None,
                sink_ref: Some(sink_ref),
                payload,
                error: None,
            },
            Err(error) => Self {
                status: "failed",
                drop_reason: None,
                sink_ref: None,
                payload,
                error: Some(error),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub struct SinkDrop {
    #[doc(hidden)]
    pub reason: &'static str,
    sink_ref: Option<String>,
    error: String,
}

impl SinkDrop {
    pub(super) fn new(reason: &'static str, sink_ref: Option<String>, error: String) -> Self {
        Self {
            reason,
            sink_ref,
            error,
        }
    }

    pub(super) fn preview(&self) -> Value {
        serde_json::json!({"address": self.sink_ref, "dropped": self.reason, "error": self.error})
    }
}

pub(super) async fn begin(
    orch: &Orchestrator,
    firing: Firing<'_>,
    transforms_json: Option<String>,
    delivering: Outcome,
) -> Result<cairn_core_base::storage::RouteFiringRecord, String> {
    record(orch, firing, transforms_json, delivering).await
}

pub(super) async fn settle(
    orch: &Orchestrator,
    begun: &cairn_core_base::storage::RouteFiringRecord,
    outcome: Outcome,
) -> Result<(), String> {
    cairn_core_base::storage::settle_route_firing(
        &orch.db.local,
        &begun.id,
        outcome.status,
        outcome.drop_reason,
        outcome.sink_ref.as_deref(),
        outcome.error.as_deref(),
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

pub(super) async fn record(
    orch: &Orchestrator,
    firing: Firing<'_>,
    transforms_json: Option<String>,
    outcome: Outcome,
) -> Result<cairn_core_base::storage::RouteFiringRecord, String> {
    let (sink_kind, declared_ref) = match firing.sink {
        FiringSink::Route(RouteSink::Channel { destination, .. }) => (
            "channel",
            destination.fixed().map(|destination| match destination {
                ChannelDestination::Subscriptions => "subscriptions".to_string(),
                ChannelDestination::Conversation(address) => address.to_string(),
            }),
        ),
        FiringSink::Route(RouteSink::Message { target, .. }) => {
            ("message", target.fixed().cloned())
        }
        FiringSink::Route(RouteSink::Issue(_)) => ("issue", None),
        FiringSink::Route(RouteSink::Label { .. }) => ("label", None),
        FiringSink::Decision(node_id) => ("decision", Some(node_id.to_string())),
    };
    cairn_core_base::storage::insert_route_firing(
        &orch.db.local,
        NewRouteFiring {
            route_id: firing.route_id.into(),
            scope_key: firing.scope_key.into(),
            project_id: firing.project_id.map(str::to_owned),
            trigger_source: firing.fact.source.clone(),
            fact_identity: firing.fact.identity.clone(),
            fact_summary: firing
                .fact
                .summary
                .as_deref()
                .and_then(cairn_core_base::storage::firing_snapshot),
            status: outcome.status.into(),
            drop_reason: outcome.drop_reason.map(str::to_owned),
            transforms_json,
            sink_kind: sink_kind.into(),
            sink_ref: outcome.sink_ref.or(declared_ref),
            payload_text: outcome.payload,
            error: outcome.error,
            created_at: firing.created_at,
            fact_log_id: firing.fact_log_id,
        },
    )
    .await
    .map_err(|e| e.to_string())
}
