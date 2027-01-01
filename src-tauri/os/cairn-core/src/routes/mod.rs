pub mod decision;
#[doc(hidden)]
pub mod definition;
pub mod file_changes;
#[cfg(any(test, feature = "test-utils"))]
pub mod fixture;
mod graph;
mod held;
mod index;
pub mod log;
mod mentions;
#[doc(hidden)]
pub mod predicate;

pub use definition::{
    parse_definition, ArgumentBinding, Bindable, ChannelDestination, DedupeWindow, IssueSink,
    NodePosition, RouteDefinition, RouteEdge, RouteNode, RouteNodeConfig, RouteSink,
};
pub use graph::{GraphEdge, RouteGraph};
pub use held::{rearm_held_wakes, HELD_HORIZON_MS};
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use index::testing as index_testing;
pub use index::{invalidate_trigger_index, FactLogHandle, RouteSet, ThreadConsumer};
pub use log::{mint, spawn_mint, spawn_mint_deferred, Mint, MintOwned};
#[doc(hidden)]
pub use mentions::structural_mentions;
pub(crate) use predicate::value_matches;
pub use predicate::{
    clause_value_problem, explain_clause, matches, AddressKind, EngagementSignal, Fact,
    FactFieldShape, FactRegistry, FactSourceShape, FactSurface, FieldKind, FieldSpec,
    FieldVocabulary, LogDedupe, Presence, SourceSpec, TriggerClause, ANSWERS_PREFIX,
    COMPARISON_OPERATORS, EVENT_FIELD,
};

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

tokio::task_local! {
    static ROUTE_PROVENANCE: String;
}

pub fn installation_machine_origin(
    orch: &crate::orchestrator::Orchestrator,
) -> Result<cairn_core_base::issues::authorship::IssueAuthorship, String> {
    cairn_core_base::issues::authorship::installation_machine_authorship(
        orch.anon_device_manager.device_id(),
        orch.services.clock.now(),
    )
    .map_err(|error| error.to_string())
}

pub async fn with_provenance<T>(
    route_id: String,
    future: impl std::future::Future<Output = T>,
) -> T {
    ROUTE_PROVENANCE.scope(route_id, future).await
}

pub(crate) fn current_provenance() -> Option<String> {
    ROUTE_PROVENANCE.try_with(Clone::clone).ok()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteFact {
    pub source: String,
    pub identity: String,
    pub fields: BTreeMap<String, serde_json::Value>,
    #[serde(skip)]
    pub origin: Option<cairn_core_base::issues::authorship::IssueAuthorship>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub route_provenance: Option<String>,
}

impl RouteFact {
    pub fn is_route_generated(&self) -> bool {
        self.route_provenance.is_some()
    }
}
