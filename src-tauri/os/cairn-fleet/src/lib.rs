pub mod callback_sink;
pub mod executor_hosts;
pub mod handle;
pub mod host;
pub mod initialization;
pub mod learned_requirements;
pub mod lease_residency;
pub mod link_clock;
pub mod load;
pub mod machine_services;
pub mod management;
pub mod node_provision;
pub mod output_guard;
pub mod placement;
pub mod project_services;
pub mod resident_relay;
pub mod runner_events;
pub mod warm_roots;

pub trait CheckProgress: Send + Sync {
    fn transition(&self, index: usize, state: &str, annotation: Option<String>);
    fn note_output(&self, chunk: &str);
}

use std::time::{SystemTime, UNIX_EPOCH};

pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub mod candidate;
pub mod candidate_survey;
pub mod dispatcher;
pub mod purpose;
pub mod seat;

pub mod placement_facts;
pub mod process_evidence;
#[cfg(test)]
mod process_fit_tests;

pub mod placement_record;
pub mod queue;
pub type RequestIdentity = (String, String);

pub mod service_placement;

pub mod coalescing;
pub mod counters;
pub mod rollout;
pub mod telemetry;

pub mod check_adoptions;
pub mod check_declaration;
pub mod check_recovery;
pub mod profile_reads;
pub mod resource_profiles;

#[cfg(any(test, feature = "internal-api"))]
pub mod placement_sim;

pub mod admission_policy;
pub mod batch_progress;
pub mod drain_projection;
pub mod eligibility;
pub mod host_memory;
pub mod leases;
pub mod occupancy;
pub mod operator_adoptions;
pub mod pools;
pub mod preference_inputs;
pub mod preparation;
pub mod publishers;
pub mod reliability;
pub mod repair;
pub mod reservation_plan;
pub mod residency;
pub mod residency_store;
pub mod unfenced;
pub mod unreturned;

pub mod absence;

pub fn compact_duration(ms: u64) -> String {
    let seconds = ms / 1_000;
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3_599 => format!("{}m{:02}s", seconds / 60, seconds % 60),
        _ => format!("{}h{:02}m", seconds / 3_600, (seconds % 3_600) / 60),
    }
}
pub mod colocated;
pub mod connection;
pub mod containment;
pub mod enrollment;
pub mod execution_lifetime;
pub mod health_snapshot;
pub mod model_room;
pub mod models;
pub mod node_scratch;
pub mod object_link;
pub mod placement_account;
pub mod placement_default;
pub mod placement_dispatch;
pub mod placement_state;
pub mod rollout_evidence;
pub mod rollout_runtime;
pub mod runtime;

pub type Fleet<H = ()> = std::sync::Arc<runtime::FleetRuntime<H>>;
pub mod self_update;
pub mod shared_memory;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
