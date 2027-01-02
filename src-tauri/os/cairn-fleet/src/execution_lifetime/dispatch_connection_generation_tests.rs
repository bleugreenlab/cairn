use super::*;
use crate::connection::SelectedExecutor;
use crate::testing::{fleet_entry, NOW};
use std::collections::HashMap;

#[test]
fn residency_dispatch_fences_the_selected_connection_generation() {
    let (id, entry) = fleet_entry("fedora", "linux", 0, &[]);
    let selected = SelectedExecutor {
        executor_id: id.clone(),
        device_id: entry.identity.device_id.clone(),
        generation: entry.generation,
        capacity_revision: entry.capacity_revision,
        memory_brake: false,
        sender: entry.sender.clone(),
        colocated: false,
        capabilities: entry.advertisement.capabilities.clone(),
        peer_protocol: entry.peer_protocol,
    };
    let mut reconnected = entry;
    reconnected.generation += 1;
    selected_link_dispatch_error(&HashMap::from([(id, reconnected)]), &selected, NOW).unwrap();
}
