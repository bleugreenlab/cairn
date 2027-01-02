use cairn_common::executor_protocol::{ExecutorInspection, PlacementDecision, PlacementOutcome};

use super::text::age;

pub(super) const OOM_KILLS_SHOWN_MS: u64 = 24 * 60 * 60 * 1_000;

pub(super) fn render_oom_kills(
    record: &cairn_common::executor_protocol::MemoryRecord,
    captured_at_unix_ms: u64,
    placements: &[PlacementDecision],
    recorded: Option<&RecordedKills>,
) -> String {
    let recent: Vec<&cairn_common::executor_protocol::OomKillReport> = record
        .oom_kills
        .iter()
        .filter(|kill| {
            captured_at_unix_ms.saturating_sub(kill.killed_at_unix_ms) <= OOM_KILLS_SHOWN_MS
        })
        .collect();
    let any = !recent.is_empty()
        || record.unattributed_kills > 0
        || record.cgroup_oom_kills.is_some_and(|count| count > 0)
        || record.machine_oom_kills.is_some_and(|count| count > 0)
        || recorded.is_some_and(|recorded| recorded.as_ref().map_or(true, |s| !s.is_empty()));
    if !any {
        return String::new();
    }
    let mut summary: Vec<String> = Vec::new();
    if let Some(machine) = record.machine_oom_kills {
        summary.push(format!("the kernel killed {machine} processes since boot"));
    }
    if let Some(cgroup) = record.cgroup_oom_kills {
        summary.push(format!(
            "{cgroup} in Cairn's cgroup since the executor service started"
        ));
    }
    summary.push(format!("{} attributed in the last 24 h", recent.len()));
    if record.unattributed_kills > 0 {
        summary.push(format!(
            "{} counted but not attributed since the executor started",
            record.unattributed_kills
        ));
    }
    if let Some(method) = &record.attribution {
        summary.push(format!("victims chosen by {method}"));
    }
    let mut out = String::from("## Out-of-memory kills\n");
    out.push_str(&format!("- {}\n", summary.join("; ")));
    if let Some(recorded) = recorded {
        out.push_str(&render_recorded_kills(recorded, captured_at_unix_ms));
    }
    for kill in recent.iter().rev() {
        out.push_str(&format!(
            "- {}: {}{}\n",
            age(captured_at_unix_ms.saturating_sub(kill.killed_at_unix_ms)),
            kill.describe(),
            placed_blind(kill, placements).unwrap_or_default()
        ));
    }
    out.push('\n');
    out
}

pub(crate) const RECORDED_KILLS_WINDOW_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SuiteKillTally {
    pub suite: String,
    pub records: u64,
    pub causes: std::collections::BTreeMap<String, u64>,
    pub latest_unix_ms: u64,
}

pub(crate) type RecordedKills = Result<Vec<SuiteKillTally>, String>;

pub(crate) async fn recorded_suite_kills(
    db: &cairn_core_base::storage::LocalDb,
    executor: &ExecutorInspection,
    now_unix_ms: u64,
) -> RecordedKills {
    use cairn_core_base::storage::RowExt;

    let [executor_class, os, arch, toolchain_fingerprint] =
        cairn_fleet::health_snapshot::evidence_context(executor);
    let since = now_unix_ms.saturating_sub(RECORDED_KILLS_WINDOW_MS);
    let rows = db
        .query_all(
            "SELECT scope_key, killed_at_unix_ms, event_json
             FROM memory_kill_events
             WHERE scope_kind = 'suite' AND executor_class = ?1 AND os = ?2 AND arch = ?3
               AND toolchain_fingerprint = ?4
               AND killed_at_unix_ms >= ?5 AND killed_at_unix_ms <= ?6",
            (
                executor_class,
                os,
                arch,
                toolchain_fingerprint,
                i64::try_from(since).unwrap_or(i64::MAX),
                i64::try_from(now_unix_ms).unwrap_or(i64::MAX),
            ),
            |row| Ok((row.text(0)?, row.i64(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut suites: std::collections::BTreeMap<String, SuiteKillTally> = Default::default();
    for (suite, killed_at, json) in rows {
        let cause = serde_json::from_str::<serde_json::Value>(&json)
            .ok()
            .and_then(|event| event.get("cause")?.as_str().map(str::to_owned))
            .unwrap_or_else(|| "unreadable".into());
        let tally = suites
            .entry(suite.clone())
            .or_insert_with(|| SuiteKillTally {
                suite,
                ..Default::default()
            });
        tally.records += 1;
        *tally.causes.entry(cause).or_default() += 1;
        tally.latest_unix_ms = tally
            .latest_unix_ms
            .max(u64::try_from(killed_at).unwrap_or(0));
    }
    let mut tallies: Vec<SuiteKillTally> = suites.into_values().collect();
    tallies.sort_by(|a, b| {
        b.records
            .cmp(&a.records)
            .then_with(|| a.suite.cmp(&b.suite))
    });
    Ok(tallies)
}

fn recorded_cause(cause: &str) -> String {
    match cause {
        "executorCgroup" => "executor cgroup memory.max".into(),
        "unknown" => "cause unknown".into(),
        "unreadable" => "unreadable record".into(),
        other => format!("recorded as `{other}`"),
    }
}

fn render_recorded_kills(recorded: &RecordedKills, captured_at_unix_ms: u64) -> String {
    const LEAD: &str = "- Kill records the runner holds for this machine in the last 7 days";
    const RECORDS: &str = "one per completion or resident kill report; a completion is recorded at its finish time and a resident's report at the kernel's, and nothing joins them, so these count records, not distinct kernel kills";
    match recorded {
        Err(error) => format!("{LEAD}: unreadable ({error})\n"),
        Ok(tallies) if tallies.is_empty() => format!("{LEAD}: none\n"),
        Ok(tallies) => {
            let mut out = format!("{LEAD}, by suite ({RECORDS}):\n");
            for tally in tallies {
                let causes = tally
                    .causes
                    .iter()
                    .map(|(cause, count)| format!("{count} {}", recorded_cause(cause)))
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push_str(&format!(
                    "  - `{}`: {} record{} ({causes}); latest {}\n",
                    tally.suite,
                    tally.records,
                    if tally.records == 1 { "" } else { "s" },
                    age(captured_at_unix_ms.saturating_sub(tally.latest_unix_ms)),
                ));
            }
            out
        }
    }
}

fn placed_blind(
    kill: &cairn_common::executor_protocol::OomKillReport,
    placements: &[PlacementDecision],
) -> Option<String> {
    use cairn_common::executor_protocol::{LiveUsageSubject, ProcessDemandRecord};
    let Some(LiveUsageSubject::Command { request_id, .. }) = &kill.owner else {
        return None;
    };
    let demand = placements.iter().find_map(|decision| {
        match (&decision.outcome, decision.request_id == *request_id) {
            (PlacementOutcome::Selected(selection), true) => selection.process_demand.as_ref(),
            _ => None,
        }
    })?;
    let placed = match demand {
        _ if demand.measured_on_this_platform() => return None,
        ProcessDemandRecord::Unmeasured { .. } => "placed unmeasured".to_string(),
        ProcessDemandRecord::Estimated(_) => format!("placed on {}", demand.describe()),
    };
    Some(format!(
        "; {placed}; the first measurement on this platform was this kill"
    ))
}
