use cairn_common::executor_protocol::ExecutorInspection;

pub(crate) fn render_drain_initialization(error: Option<&str>) -> String {
    match error {
        Some(error) => format!(
            "\n## Admission initialization closed\n\nNew admission remains refused because the authoritative fleet drain state could not be loaded: {error}\n"
        ),
        None => String::new(),
    }
}

pub(super) fn owned_drain_lines(
    state: &cairn_common::executor_protocol::ExecutorDrainState,
) -> String {
    use cairn_common::executor_protocol::{
        ExecutorDrainAdmissionEffect, ExecutorDrainOwner, ExecutorDrainProvenance,
    };
    let mut out = format!(
        "- Effective drain refusal: {}\n",
        match (state.effective_refusal, state.effective_effect) {
            (false, _) => "no drain admission refusal",
            (true, Some(ExecutorDrainAdmissionEffect::RefuseNewEnvironments)) => {
                "new environments refused; a resident job's pinned batches and terminals are admitted"
            }
            (true, _) => "new admission refused",
        }
    );
    out.push_str(&format!(
        "- Drain machine revision: {}\n",
        state.machine_revision
    ));
    if let Some(error) = &state.startup_error {
        out.push_str(&format!("- Admission initialization closed: {error}\n"));
    }
    for record in &state.records {
        let (owner, release) = match &record.owner {
            ExecutorDrainOwner::Operator => (
                "operator".to_string(),
                "accepted lift_drain request required; authenticated issue/thread runs file or join it; operators use the shared request card",
            ),
            ExecutorDrainOwner::Thread { thread_id } => (
                format!("thread {thread_id}"),
                "only the owning thread may clear its record",
            ),
            ExecutorDrainOwner::Runtime { context } => (
                format!(
                    "runtime {}",
                    serde_json::to_string(context).expect("runtime context serializes")
                ),
                "only the owning runtime operation may release its exact generation",
            ),
            ExecutorDrainOwner::Legacy => (
                "legacy".to_string(),
                "authenticated thread/operator may clear only the imported legacy record",
            ),
        };
        let provenance = match &record.provenance {
            ExecutorDrainProvenance::LegacyUnknown => {
                "attribution unknown; imposed time unknown".to_string()
            }
            ExecutorDrainProvenance::Attributed {
                imposed_by,
                imposed_at_unix_ms,
            } => format!(
                "imposed by {}; imposed at {}",
                serde_json::to_string(imposed_by).expect("principal serializes"),
                cairn_core::internal::clock::stamp_millis_with_seconds(*imposed_at_unix_ms)
                    .unwrap_or_else(|| format!("{imposed_at_unix_ms} Unix ms"))
            ),
        };
        let refs = if record.refs.is_empty() {
            String::new()
        } else {
            format!("; refs: {}", record.refs.join(", "))
        };
        out.push_str(&format!(
            "- Drain owner: {owner}; reason: {}{refs}; generation: {}; {provenance}; {release}\n",
            record.reason, record.generation
        ));
    }
    for fence in &state.removal_fences {
        out.push_str(&format!(
            "- Removal fence: {}; reason: {}; generation: {}; incarnation: {}\n",
            fence.owner,
            fence.reason,
            fence.generation,
            fence.incarnation.as_deref().unwrap_or("unknown")
        ));
    }
    out
}

pub(super) fn drain_line(executor: &ExecutorInspection) -> String {
    if !executor.drain_state.effective_refusal {
        return "no".to_string();
    }
    let residents = cairn_fleet::residency_store::DrainResidents::of(&executor.occupancy);
    let holders = match residents.held.is_empty() {
        true => String::new(),
        false => format!(" ({})", residents.holders()),
    };
    let blockers = executor
        .drain_state
        .blockers
        .iter()
        .map(|blocker| blocker.describe())
        .collect::<Vec<_>>()
        .join("; ");
    format!(
        "yes — {}{holders}. Existing work continues; new admission, including pinned batches, is refused while any owned drain or fence stands. {blockers}",
        residents.headline()
    )
}
