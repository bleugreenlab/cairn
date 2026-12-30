use cairn_checks::lane_snapshot::{
    short_head, CarryCredit, EarlierReading, ExecutionAtResolution, JobAtResolution,
    LaneAtResolution, LaneHead, LaneObservation, LaneSnapshot, ObservedFailure,
    LANE_SNAPSHOT_BOUND,
};
use cairn_checks::platform_gaps::PlatformGap;
use cairn_core::execution::checks_status::{NodeCheckState, NodeCheckStatus};
use cairn_core::execution::lane_classification::{classify_lane, incidents_for_reds};
use cairn_core::execution::main_incidents_store::OpenTestIncidents;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

pub(crate) fn lane_from_status(status: &NodeCheckStatus) -> Option<LaneAtResolution> {
    serde_json::to_value(status)
        .ok()
        .and_then(|value| serde_json::from_value(value).ok())
}

pub async fn credit_from_identical_heads<Fut: std::future::Future<Output = LaneObservation>>(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    source: (&str, &str, &str),
    lanes: &mut [LaneAtResolution],
    mut observe: impl FnMut(Option<String>, String) -> Fut,
) -> Result<(), String> {
    let (project_id, branch, head) = source;
    use cairn_core::execution::{
        checks_status::node_check_statuses_at_head, review_verdicts::proven_unchanged_predecessors,
    };
    let steps = proven_unchanged_predecessors(db, project_id, branch, head).await?;
    let Some(first) = steps.first() else {
        return Ok(());
    };
    for (index, step) in steps.iter().enumerate() {
        let statuses = node_check_statuses_at_head(orch, job_id, &step.head)
            .await
            .ok_or_else(|| {
                format!(
                    "the check projection for `{}` could not be read",
                    short_head(&step.head)
                )
            })?;
        let coordinate = CarryCoordinate {
            head: &step.head,
            carries: index + 1,
            earlier_base: steps
                .get(index + 1)
                .map(|older| older.carried_onto.as_str()),
            carried_onto: &first.carried_onto,
        };
        let incidents = snapshot_incidents(db, Some(project_id), &statuses).await;
        apply_carry_credit(lanes, &coordinate, &statuses, &incidents);
        for credit in lanes
            .iter_mut()
            .filter_map(|lane| lane.credited_from.as_mut())
            .filter(|credit| credit.head == step.head)
        {
            let id = match &credit.observation {
                Some(LaneObservation::Cited { id, .. }) => Some(id.clone()),
                _ => None,
            };
            credit.observation = Some(observe(id, credit.state.clone()).await);
        }
        if !lanes.iter().any(LaneAtResolution::unverified) {
            break;
        }
    }
    Ok(())
}

pub struct CarryCoordinate<'a> {
    pub head: &'a str,
    pub carries: usize,
    pub earlier_base: Option<&'a str>,
    pub carried_onto: &'a str,
}

pub fn apply_carry_credit(
    lanes: &mut [LaneAtResolution],
    coordinate: &CarryCoordinate<'_>,
    statuses: &[NodeCheckStatus],
    incidents: &OpenTestIncidents,
) {
    for lane in lanes.iter_mut().filter(|lane| lane.unverified()) {
        let Some(status) = statuses.iter().find(|status| status.name == lane.name) else {
            continue;
        };
        let held = status.is_compile_held();
        if !held
            && matches!(
                status.state,
                NodeCheckState::Pending | NodeCheckState::Running
            )
        {
            continue;
        }
        let infrastructure = status.failure_kind.as_deref()
            == Some(cairn_core::execution::checks::CheckFailureKind::Infrastructure.as_str());
        let verdict = match status.state {
            NodeCheckState::Passed => Some("passed"),
            NodeCheckState::Failed if !infrastructure => Some("failed"),
            _ => None,
        }
        .filter(|_| !held);
        let Some(state) = verdict else {
            if lane.earlier_reading.is_none() {
                lane.earlier_reading = Some(EarlierReading {
                    head: coordinate.head.to_string(),
                    state: if held {
                        "held by a main compile break".to_string()
                    } else {
                        status.state.settled_label().to_string()
                    },
                });
            }
            continue;
        };
        let main_own = (state == "failed")
            .then(|| classify_lane(status, false, incidents).1)
            .flatten();
        lane.earlier_reading = None;
        lane.credited_from = Some(CarryCredit {
            head: coordinate.head.to_string(),
            state: state.to_string(),
            passed: status.passed,
            failed: status.failed,
            skipped: status.skipped,
            observation: status
                .observation_id
                .as_ref()
                .map(|id| LaneObservation::Cited {
                    id: id.clone(),
                    uri: None,
                }),
            carries: coordinate.carries,
            earlier_base: coordinate.earlier_base.map(str::to_string),
            carried_onto: coordinate.carried_onto.to_string(),
            main_own,
        });
    }
}

async fn snapshot_incidents(
    db: &LocalDb,
    project_id: Option<&str>,
    statuses: &[NodeCheckStatus],
) -> OpenTestIncidents {
    let Some(project_id) = project_id else {
        return OpenTestIncidents::new();
    };
    incidents_for_reds(db, project_id, statuses)
        .await
        .unwrap_or_else(|error| {
            log::warn!("lane snapshot leaves reds unattributed to incidents: {error}");
            OpenTestIncidents::new()
        })
}

fn absent_observation_reason(state: &str) -> &'static str {
    match state {
        "pending" | "running" => "no verdict at resolution",
        "notApplicable" => "the check does not apply",
        "unsupported" => "this build cannot run the check",
        _ => "its verdict row cites no observation",
    }
}

pub async fn lane_observation(
    db: &LocalDb,
    observation_id: Option<&str>,
    state: &str,
) -> LaneObservation {
    let Some(id) = observation_id else {
        return LaneObservation::Absent {
            reason: absent_observation_reason(state).to_string(),
        };
    };
    LaneObservation::Cited {
        id: id.to_string(),
        uri: observation_facts(db, id).await.and_then(|facts| facts.uri),
    }
}

struct ObservationFacts {
    uri: Option<String>,
    failed: bool,
    failure_kind: Option<String>,
}

async fn observation_facts(db: &LocalDb, id: &str) -> Option<ObservationFacts> {
    db.query_opt(
        "SELECT p.key, CAST(o.number AS TEXT), o.verdict, o.failure_kind
           FROM check_result_observations o
           JOIN projects p ON p.id = o.project_id
          WHERE o.id = ?1",
        (id.to_string(),),
        |row| {
            let key = row.text(0)?;
            Ok(ObservationFacts {
                uri: row
                    .opt_text(1)?
                    .map(|handle| format!("cairn://p/{key}/check-observations/{handle}")),
                failed: row.text(2)? == "failed",
                failure_kind: row.opt_text(3)?,
            })
        },
    )
    .await
    .ok()
    .flatten()
}

pub async fn hydrate_lane_failures(
    db: &LocalDb,
    snapshot: &mut LaneSnapshot,
    max_rows: usize,
    max_names: usize,
) {
    let mut names_left = max_names;
    for lane in snapshot.systematic_checks.iter_mut().take(max_rows) {
        let red = lane.state == "failed";
        let counted = lane.failed;
        let Some(LaneObservation::Cited { id, uri }) = &mut lane.observation else {
            continue;
        };
        if !red && uri.is_some() {
            continue;
        }
        let Some(facts) = observation_facts(db, id).await else {
            continue;
        };
        if uri.is_none() {
            *uri = facts.uri;
        }
        if !red || !facts.failed {
            continue;
        }
        let id = id.clone();
        let names = if names_left == 0 {
            Vec::new()
        } else {
            db.query_all(
                "SELECT test_id FROM check_test_results
                  WHERE observation_id = ?1 AND status = 'failed'
                  ORDER BY test_id LIMIT ?2",
                params![id.as_str(), names_left as i64],
                |row| row.text(0),
            )
            .await
            .unwrap_or_default()
        };
        names_left -= names.len().min(names_left);
        let total = counted.unwrap_or(0).max(names.len());
        lane.failure = Some(ObservedFailure {
            kind: facts.failure_kind,
            names,
            total,
        });
    }
}

pub async fn execution_id_for_owner(db: &LocalDb, owner_id: &str) -> Option<String> {
    db.query_opt(
        "SELECT COALESCE((SELECT execution_id FROM jobs WHERE id = ?1),
                         (SELECT execution_id FROM action_runs WHERE id = ?1))",
        (owner_id.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .ok()
    .flatten()
    .flatten()
}

async fn execution_at_resolution(db: &LocalDb, owner_id: &str) -> Option<ExecutionAtResolution> {
    let id = execution_id_for_owner(db, owner_id).await?;
    let execution_status = db
        .query_opt(
            "SELECT status FROM executions WHERE id = ?1",
            (id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .ok()
        .flatten()
        .flatten();
    let jobs = db
        .query_all(
            "SELECT uri_segment, status FROM jobs WHERE execution_id = ?1 ORDER BY created_at, id",
            (id.clone(),),
            |row| {
                Ok(JobAtResolution {
                    node: row.opt_text(0)?,
                    status: row.opt_text(1)?,
                })
            },
        )
        .await
        .unwrap_or_default();
    Some(ExecutionAtResolution {
        id: Some(id),
        execution_status,
        jobs,
    })
}

pub struct LaneSnapshotContext<'a> {
    pub wave: Option<&'a ReviewWaveAtResolution>,
    pub agent_merge: bool,
}

pub async fn lane_snapshot_for_job(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    mr_id: &str,
    landed_source: Option<&str>,
    judged_source: Option<&str>,
    context: LaneSnapshotContext<'_>,
) -> LaneSnapshot {
    let LaneSnapshotContext { wave, agent_merge } = context;
    let recorded = db
        .query_opt(
            "SELECT head_sha, project_id, source_branch FROM merge_requests WHERE id = ?1",
            (mr_id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string());
    let recorded_head = recorded
        .as_ref()
        .ok()
        .and_then(|row| row.as_ref())
        .and_then(|(head, _, _)| head.clone());
    let head = judged_source
        .or(landed_source)
        .map(str::to_string)
        .or(recorded_head);
    let landed_head = landed_source
        .filter(|landed| Some(*landed) != head.as_deref())
        .map(str::to_string);
    let lanes = bounded_lane_read(
        LANE_SNAPSHOT_BOUND,
        head.as_deref(),
        lanes_at_head(
            orch,
            db,
            job_id,
            recorded
                .as_ref()
                .ok()
                .and_then(|row| row.as_ref())
                .map(|(_, project, _)| project.as_str()),
            head.as_deref(),
            wave,
        ),
    )
    .await;
    let mut snapshot = match lanes {
        Ok(systematic_checks) => LaneSnapshot {
            head,
            systematic_checks,
            ..LaneSnapshot::default()
        },
        Err(reason) => {
            log::warn!("PR owner {job_id}: the resolution's lane snapshot is unread: {reason}");
            LaneSnapshot::unread(head, reason)
        }
    };
    if snapshot.unread.is_none() {
        if agent_merge {
            if snapshot
                .systematic_checks
                .iter()
                .any(LaneAtResolution::unverified)
            {
                let read = match (recorded, snapshot.head.as_deref()) {
                    (Ok(Some((_, project, branch))), Some(head)) => {
                        bounded_credit_read(
                            CARRY_CREDIT_BOUND,
                            credit_from_identical_heads(
                                orch,
                                db,
                                job_id,
                                (&project, &branch, head),
                                &mut snapshot.systematic_checks,
                                |id, state| async move {
                                    lane_observation(db, id.as_deref(), &state).await
                                },
                            ),
                        )
                        .await
                    }
                    (Err(reason), _) => Err(reason),
                    _ => Err("the branch or its merged head was not recorded".to_string()),
                };
                snapshot.credit_unread = read.err();
            }
            snapshot.credited = Some(snapshot.credited_lanes());
            let gaps = tokio::time::timeout(
                PLATFORM_GAP_BOUND,
                cairn_core::execution::checks_status::platform_gaps_for_job(
                    orch,
                    job_id,
                    snapshot.head.as_deref(),
                ),
            )
            .await
            .unwrap_or_else(|_| {
                log::debug!(
                    "PR owner {job_id}: platform gaps unread within {PLATFORM_GAP_BOUND:?}"
                );
                Vec::new()
            });
            snapshot.platform_gaps = Some(answered_gaps(gaps, &snapshot.systematic_checks));
        }
        snapshot.unverified = Some(snapshot.unverified_lanes());
    }
    snapshot.landed_head = landed_head;
    snapshot.execution = execution_at_resolution(db, job_id).await;
    snapshot
}

const PLATFORM_GAP_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

fn answered_gaps(gaps: Vec<PlatformGap>, lanes: &[LaneAtResolution]) -> Vec<PlatformGap> {
    let has_verdict = |name: &str| {
        lanes.iter().any(|lane| {
            lane.name == name
                && lane.no_verdict.is_none()
                && matches!(lane.state.as_str(), "passed" | "failed")
        })
    };
    gaps.into_iter()
        .map(|mut gap| {
            gap.answer(&has_verdict);
            gap
        })
        .collect()
}

const CARRY_CREDIT_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

pub async fn bounded_credit_read(
    bound: std::time::Duration,
    read: impl std::future::Future<Output = Result<(), String>>,
) -> Result<(), String> {
    tokio::time::timeout(bound, read)
        .await
        .unwrap_or_else(|_| Err(format!("carry credit read exceeded {bound:?}")))
}

fn head_label(head: Option<&str>) -> String {
    head.map(|head| format!("`{}`", short_head(head)))
        .unwrap_or_else(|| "the pull request's head".to_string())
}

pub async fn bounded_lane_read(
    bound: std::time::Duration,
    head: Option<&str>,
    read: impl std::future::Future<Output = Result<Vec<LaneAtResolution>, String>>,
) -> Result<Vec<LaneAtResolution>, String> {
    tokio::time::timeout(bound, read).await.unwrap_or_else(|_| {
        Err(format!(
            "the lanes on {} could not be read within {bound:?}",
            head_label(head)
        ))
    })
}

async fn lanes_at_head(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    project_id: Option<&str>,
    head: Option<&str>,
    wave: Option<&ReviewWaveAtResolution>,
) -> Result<Vec<LaneAtResolution>, String> {
    let statuses = match head {
        Some(head) => {
            cairn_core::execution::checks_status::node_check_statuses_at_head(orch, job_id, head)
                .await
        }
        None => cairn_core::execution::checks_status::node_check_statuses(orch, job_id).await,
    }
    .ok_or_else(|| {
        format!(
            "the check projection for {} could not be read",
            head_label(head)
        )
    })?;
    let head = head.map(str::to_string);
    let wave_head = wave
        .and_then(|wave| wave.head.clone())
        .filter(|wave_head| Some(wave_head) != head.as_ref());
    let wave_statuses = match wave_head.as_deref() {
        Some(wave_head) => cairn_core::execution::checks_status::node_check_statuses_at_head(
            orch, job_id, wave_head,
        )
        .await
        .unwrap_or_default(),
        None => Vec::new(),
    };
    let incidents = snapshot_incidents(db, project_id, &statuses).await;
    let mut systematic_checks = Vec::with_capacity(statuses.len());
    for status in &statuses {
        let Some((mut lane, observed)) = lane_on_merged_head(
            status,
            wave,
            wave_head.as_deref(),
            &wave_statuses,
            &incidents,
        ) else {
            continue;
        };
        lane.observation =
            Some(lane_observation(db, observed.observation_id.as_deref(), &lane.state).await);
        systematic_checks.push(lane);
    }
    Ok(systematic_checks)
}

pub fn lane_on_merged_head<'a>(
    status: &'a NodeCheckStatus,
    wave: Option<&ReviewWaveAtResolution>,
    wave_head: Option<&str>,
    wave_statuses: &'a [NodeCheckStatus],
    incidents: &OpenTestIncidents,
) -> Option<(LaneAtResolution, &'a NodeCheckStatus)> {
    let mut lane = lane_from_status(status)?;
    let review = lane.when.as_deref() == Some("review");
    let in_wave = |named_only: bool| {
        review
            && wave.is_some_and(|wave| match wave.lanes.as_ref() {
                Some(names) => names.contains(&lane.name),
                None => !named_only,
            })
    };
    let (no_verdict, main_own) =
        classify_lane(status, wave_head.is_none() && in_wave(false), incidents);
    let mut observed = status;
    if !lane.has_verdict() && in_wave(true) {
        if let Some(earlier) = wave_statuses
            .iter()
            .find(|earlier| earlier.name == status.name)
        {
            if let Some(mut earlier_lane) = lane_from_status(earlier) {
                earlier_lane.when = lane.when.take();
                earlier_lane.policy = lane.policy.take();
                lane = earlier_lane;
                lane.verified_on = wave_head.map(|head| LaneHead {
                    head: head.to_string(),
                });
                observed = earlier;
            }
        }
    }
    lane.no_verdict = no_verdict;
    lane.main_own = main_own;
    Some((lane, observed))
}

pub struct ReviewWaveAtResolution {
    pub attempt: String,
    pub head: Option<String>,
    pub lanes: Option<std::collections::HashSet<String>>,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn lane_snapshot_for_test(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    head: &str,
    landed: &str,
) -> serde_json::Value {
    serde_json::to_value(
        lane_snapshot_for_job(
            orch,
            db,
            job_id,
            "mr-a",
            Some(landed),
            Some(head),
            LaneSnapshotContext {
                wave: None,
                agent_merge: false,
            },
        )
        .await,
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_checks::lane_snapshot::MainOwn;
    use cairn_core::execution::checks_status::test_status;

    #[test]
    fn a_merged_lane_keeps_its_verdict_and_records_mains_own_red() {
        use cairn_checks::cadence_rows::BaseMatch;
        use cairn_core::execution::checks_base::{partition, tests::main_row};
        let mut row = main_row("base0123456789", &[]);
        row.reference = "cairn://p/cairn/check-observations/7".to_string();
        row.platform = "macos".to_string();
        let found = Ok(Some((&row, BaseMatch::Commit)));
        let mut attribution = partition("base0123456789", "macos", "rust-tests", &[], found);
        attribution.red_at_base.push("a::test".to_string());
        attribution.green_at_base.push("b::test".to_string());
        let mut red = test_status("rust-tests", "advisory", "review", NodeCheckState::Failed);
        red.failures_account_for_red = true;
        red.failure_names = vec!["a::test".to_string(), "b::test".to_string()];
        red.base_attribution = Some(attribution);

        let incident = "cairn://p/cairn/11130".to_string();
        let incidents = OpenTestIncidents::from([("b::test".to_string(), vec![incident.clone()])]);
        let mixed = MainOwn::OpenIncidents {
            incidents: vec![incident.clone()],
            base_observation: Some("cairn://p/cairn/check-observations/7".to_string()),
        };
        let (lane, _) = lane_on_merged_head(&red, None, None, &[], &incidents).unwrap();
        assert_eq!(lane.state, "failed", "the recorded verdict stands");
        let stored = serde_json::to_value(&lane).unwrap();
        assert_eq!(
            stored["mainOwn"],
            serde_json::json!({
                "kind": "openIncidents",
                "incidents": [incident],
                "baseObservation": "cairn://p/cairn/check-observations/7",
            })
        );
        assert_eq!(
            serde_json::from_value::<LaneAtResolution>(stored)
                .unwrap()
                .main_own,
            Some(mixed)
        );
    }
}
