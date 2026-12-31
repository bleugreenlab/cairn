use super::*;

#[test]
fn retained_state_round_trips_every_owner_with_its_peaks() {
    let mut retained = ExecutorRetainedState {
        measured_at_unix_ms: 1_700_000_000_000,
        ..ExecutorRetainedState::default()
    };
    for (index, (kind, _)) in retained.owners().into_iter().enumerate() {
        let base = (index as u64 + 1) * 10;
        let owner = RetainedOwner {
            entries: base,
            estimated_bytes: base * 1_000,
            peak_entries: base * 2,
            peak_estimated_bytes: base * 5_000,
        };
        match kind {
            RetainedOwnerKind::QueuedRequests => retained.queued_requests = owner,
            RetainedOwnerKind::ExecutingRequests => retained.executing_requests = owner,
            RetainedOwnerKind::CompletedRequests => retained.completed_requests = owner,
            RetainedOwnerKind::Cancellations => retained.cancellations = owner,
            RetainedOwnerKind::CommandProcesses => retained.command_processes = owner,
            RetainedOwnerKind::ResidentProcesses => retained.resident_processes = owner,
            RetainedOwnerKind::CommandOwnership => retained.command_ownership = owner,
            RetainedOwnerKind::Projects => retained.projects = owner,
            RetainedOwnerKind::Cells => retained.cells = owner,
            RetainedOwnerKind::WaitSamples => retained.wait_samples = owner,
            RetainedOwnerKind::ResidencyOperationLocks => {
                retained.residency_operation_locks = owner
            }
            RetainedOwnerKind::ResidencyAcquisitionLocks => {
                retained.residency_acquisition_locks = owner
            }
            RetainedOwnerKind::ResidencyReclaimContention => {
                retained.residency_reclaim_contention = owner
            }
            RetainedOwnerKind::CallbackWaiters => retained.callback_waiters = owner,
            RetainedOwnerKind::OutgoingCallbackQueue => retained.outgoing_callback_queue = owner,
            RetainedOwnerKind::ActiveProcessAttempts => retained.active_process_attempts = owner,
            RetainedOwnerKind::CapturedProcessOutput => retained.captured_process_output = owner,
            RetainedOwnerKind::QueuedOutputChunks => retained.queued_output_chunks = owner,
            RetainedOwnerKind::ManagedManifests => retained.managed_manifests = owner,
            RetainedOwnerKind::ProcessCensus => retained.process_census = owner,
            RetainedOwnerKind::PendingSnapshot => retained.pending_snapshot = owner,
            RetainedOwnerKind::OutgoingControlQueue => retained.outgoing_control_queue = owner,
        }
    }

    let json = serde_json::to_string(&retained).unwrap();
    let decoded: ExecutorRetainedState = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded, retained);
    assert!(!decoded.is_unreported());
}

#[test]
fn a_peer_that_omits_retained_state_decodes_as_unreported() {
    let mut older_peer = serde_json::to_value(ProcessTelemetry {
        resident_bytes: Measurement::measured(7, 9),
        physical_footprint_bytes: Measurement::measured(7, 9),
        ..ProcessTelemetry::default()
    })
    .unwrap();
    let fields = older_peer.as_object_mut().unwrap();
    assert!(fields.remove("virtualBytes").is_some());
    assert!(fields.remove("allocator").is_some());
    assert!(fields.remove("retained").is_some());

    let telemetry: ProcessTelemetry = serde_json::from_value(older_peer)
        .expect("an older peer's process telemetry still decodes");
    assert!(telemetry.retained.is_unreported());
    assert_eq!(telemetry.virtual_bytes.value(), None);
    assert_eq!(telemetry.allocator.value(), None);
}
