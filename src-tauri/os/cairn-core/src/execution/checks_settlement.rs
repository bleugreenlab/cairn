use crate::execution::checks_status::{
    node_check_statuses, node_retirement, platform_gaps_for_job, RetiredNode,
};
use cairn_checks::status::lane::NodeCheckStatus;

const PLATFORM_GAP_BOUND: std::time::Duration = std::time::Duration::from_secs(3);
use crate::orchestrator::Orchestrator;
use cairn_checks::status::settlement::*;
use cairn_core_base::storage::RowExt;

impl From<&RetiredNode> for Retirement {
    fn from(retired: &RetiredNode) -> Self {
        Self {
            outcome: retired.outcome.clone(),
            head: retired.head().map(ToString::to_string),
        }
    }
}

pub async fn node_checks_settlement(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
) -> Result<ChecksSnapshot, String> {
    node_checks_settlement_reading(orch, job_id, suite, TurnReading::Live).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnReading {
    Live,
    OwnWaiter,
    SealedHead,
}

const DELEGATION_DEPTH_BOUND: usize = 32;

pub(crate) async fn parked_on_waiter(orch: &Orchestrator, target: &str, waiter: &str) -> bool {
    if waiter == target {
        return false;
    }
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, target).await else {
        return false;
    };
    let mut child = waiter.to_string();
    for _ in 0..DELEGATION_DEPTH_BOUND {
        let parent = db
            .query_opt(
                "SELECT parent_job_id FROM jobs WHERE id=?1",
                (child.clone(),),
                |row| row.opt_text(0),
            )
            .await
            .ok()
            .flatten()
            .flatten();
        let Some(parent) = parent else {
            return false;
        };
        if !blocked_on(&db, &parent, &child).await {
            return false;
        }
        if parent == target {
            return true;
        }
        child = parent;
    }
    false
}

async fn blocked_on(db: &cairn_core_base::storage::LocalDb, parent: &str, child: &str) -> bool {
    let parked = db
        .query_opt(
            "SELECT j.execution_id, t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
              WHERE j.id = ?1 AND t.state = 'yielded' AND t.yield_reason = 'dependency_wait'",
            (parent.to_string(),),
            |row| Ok((row.opt_text(0)?, row.text(1)?)),
        )
        .await
        .ok()
        .flatten();
    let Some((Some(execution_id), anchor)) = parked else {
        return false;
    };
    cairn_workflow::delegated_packets::list_db(db, &execution_id)
        .await
        .is_ok_and(|packets| {
            packets.iter().any(|packet| {
                packet.parent_job_id == parent
                    && packet.parent_turn_id.as_deref() == Some(anchor.as_str())
                    && !packet.background
                    && packet.result_artifact_job_id.as_deref() == Some(child)
            })
        })
}

pub async fn node_checks_settlement_for_waiter(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    waiter: &str,
) -> Result<(ChecksSnapshot, bool), String> {
    settlement_snapshot(orch, job_id, suite, TurnReading::Live, Some(waiter), None).await
}

pub(crate) async fn node_checks_settlement_at_head(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Result<ChecksSnapshot, String> {
    settlement_snapshot(
        orch,
        job_id,
        None,
        TurnReading::SealedHead,
        None,
        Some(head),
    )
    .await
    .map(|(snapshot, _)| snapshot)
}

pub async fn node_checks_settlement_reading(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    reading: TurnReading,
) -> Result<ChecksSnapshot, String> {
    settlement_snapshot(orch, job_id, suite, reading, None, None)
        .await
        .map(|(snapshot, _)| snapshot)
}

async fn settlement_snapshot(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    reading: TurnReading,
    waiter: Option<&str>,
    head: Option<&str>,
) -> Result<(ChecksSnapshot, bool), String> {
    let retired = node_retirement(orch, job_id).await;
    let lanes_on_record = retired
        .as_ref()
        .is_none_or(|retired| retired.plan.is_some());
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let attempt = crate::execution::checks_turn_end::current_turn_end_attempt(&db, job_id).await?;
    let durable_moving = attempt
        .as_ref()
        .is_some_and(|attempt| durable_moving_state(&attempt.state));
    let recorded = match head {
        Some(head) => {
            crate::execution::checks_status::node_check_statuses_at_head(orch, job_id, head).await
        }
        None => node_check_statuses(orch, job_id).await,
    };
    let statuses = match recorded {
        Some(statuses) => statuses,
        None if !lanes_on_record => Vec::new(),
        None => {
            return Err(
                "this node has no resolvable check contract (no worktree, recipe \
                 node, or .cairn/config.yaml at its head)"
                    .to_string(),
            )
        }
    };
    let statuses = match suite {
        None => statuses,
        Some(_) if !lanes_on_record => statuses,
        Some(suite) => {
            let matched: Vec<NodeCheckStatus> = statuses
                .iter()
                .filter(|status| {
                    status.name == suite || status.pin_bump_suite.as_deref() == Some(suite)
                })
                .cloned()
                .collect();
            if matched.is_empty() {
                if retired
                    .as_ref()
                    .and_then(|retired| retired.plan.as_ref())
                    .is_some_and(|plan| plan.checks.contains_key(suite))
                {
                    return Err(format!(
                        "'{suite}' was configured at this node's last head, but its last review \
                         wave did not plan it, so nothing was recorded for it"
                    ));
                }
                let configured = statuses
                    .iter()
                    .map(|status| status.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let configured = if configured.is_empty() {
                    "this node configures no checks".to_string()
                } else {
                    format!("configured suites: {configured}")
                };
                return Err(format!("unknown check suite '{suite}'; {configured}"));
            }
            matched
        }
    };
    let mut parked_on = false;
    let turn = if retired.is_some() || reading != TurnReading::Live {
        HeadTurn::Idle
    } else {
        let stored = crate::messages::delivery::head_turn_for_job_async(orch, job_id).await;
        match waiter {
            Some(waiter) if stored.is_self_suspended() => {
                parked_on = parked_on_waiter(orch, job_id, waiter).await;
                if parked_on {
                    HeadTurn::Idle
                } else {
                    stored
                }
            }
            _ => stored,
        }
    };
    let wave_state = attempt
        .as_ref()
        .filter(|attempt| !durable_moving_state(&attempt.state))
        .map(|attempt| attempt.state.clone());
    let terminal_reason = attempt.as_ref().and_then(|attempt| {
        (!durable_moving_state(&attempt.state)).then(|| {
            attempt
                .reason
                .clone()
                .unwrap_or_else(|| attempt.state.clone())
        })
    });
    let wave_in_flight = retired.is_none() && (durable_moving || wave_running_here(orch, job_id));
    let mut settlement = classify(&statuses, turn, wave_in_flight);
    if suite.is_none()
        && retired.is_none()
        && settlement.is_settled()
        && durable_moving
        && attempt.as_ref().is_some_and(|attempt| {
            matches!(
                attempt.state.as_str(),
                "requested" | "claimed" | "runtime_started"
            )
        })
    {
        settlement = Settlement::Moving(Moving {
            running: Vec::new(),
            awaiting: Vec::new(),
            reason: "the review wave is determining which lanes to run".into(),
            waiting_on_turn: false,
        });
    }
    let platform_gaps = if suite.is_none() && settlement.is_settled() {
        tokio::time::timeout(
            PLATFORM_GAP_BOUND,
            platform_gaps_for_job(orch, job_id, head),
        )
        .await
        .unwrap_or_else(|_| {
            log::debug!("node {job_id}: platform gaps unread within {PLATFORM_GAP_BOUND:?}");
            Vec::new()
        })
    } else {
        Vec::new()
    };
    Ok((
        ChecksSnapshot {
            statuses,
            settlement,
            terminal_reason,
            wave_state,
            retired: retired.as_ref().map(Retirement::from),
            platform_gaps,
        },
        parked_on,
    ))
}

fn wave_running_here(orch: &Orchestrator, job_id: &str) -> bool {
    orch.turn_end_checks_in_flight(job_id) || orch.write_checks_in_flight(job_id)
}

pub async fn wave_in_flight(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    if wave_running_here(orch, job_id) {
        return Ok(true);
    }
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let attempt = crate::execution::checks_turn_end::current_turn_end_attempt(&db, job_id).await?;
    Ok(attempt.is_some_and(|attempt| durable_moving_state(&attempt.state)))
}

pub fn arm_wave_for_waiter(orch: &Orchestrator, job_id: &str, snapshot: &ChecksSnapshot) -> bool {
    if !owes_a_review_wave(snapshot) {
        return false;
    }
    log::info!(
        "checks waiter on job {}: review lanes hold no verdict for this head and no wave is \
         in flight; arming one",
        &job_id[..job_id.len().min(8)]
    );
    crate::orchestrator::lifecycle::spawn_review_wave_unless_in_flight(orch, job_id)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChecksTarget {
    pub uri: String,
    pub job_id: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChecksCoords {
    pub(crate) canonical: String,
    pub(crate) project: String,
    pub(crate) number: i32,
    pub(crate) exec_seq: i32,
    pub(crate) node_id: String,
    pub(crate) task_name: Option<String>,
}

pub(crate) fn checks_coords(reference: &str, home: Option<&str>) -> Result<ChecksCoords, String> {
    use cairn_uri::{parse_uri, CairnResource};

    let reference = reference.trim();
    let expanded = if cairn_core_base::resource_support::home::is_home_relative_target(reference) {
        let home = home.ok_or("a cairn:~ or cairn:@ checks ref needs a resolvable home node")?;
        cairn_core_base::resource_support::home::resolve_home_relative_against(home, reference)
            .ok_or_else(|| {
                format!("checks ref '{reference}' cannot be resolved against home '{home}'")
            })?
    } else {
        reference.to_string()
    };
    let canonical = expanded.trim_end_matches('/');
    let canonical = match parse_uri(canonical) {
        Some(CairnResource::Node { .. }) | Some(CairnResource::Task { .. }) => {
            format!("{canonical}/checks")
        }
        _ => canonical.to_string(),
    };
    let resolved = parse_uri(&canonical)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok());
    let (project, number, exec_seq, node_id, task_name) = match resolved {
        Some(CairnResource::NodeChecks {
            project,
            number,
            exec_seq,
            node_id,
        }) => (project, number, exec_seq, node_id, None),
        Some(CairnResource::TaskChecks {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }) => (project, number, exec_seq, node_id, Some(task_name)),
        _ => {
            return Err(format!(
                "checks ref must be a node or task checks URI \
                 (e.g. cairn://p/CAIRN/3427/1/builder/checks or cairn:~/checks); got '{reference}'"
            ))
        }
    };
    Ok(ChecksCoords {
        canonical,
        project,
        number,
        exec_seq,
        node_id,
        task_name,
    })
}

pub async fn resolve_checks_target(
    orch: &Orchestrator,
    reference: &str,
    home: Option<&str>,
) -> Result<ChecksTarget, String> {
    let coords = checks_coords(reference, home)?;
    let ChecksCoords {
        canonical,
        project,
        number,
        exec_seq,
        node_id,
        task_name,
    } = coords;
    let db = orch.db.for_project(&project).await;
    let job_id = crate::resource_support::node_owner::resolve_node_or_task_job_id(
        &db,
        &project,
        number,
        exec_seq,
        &node_id,
        task_name.as_deref(),
    )
    .await?;
    let label = match &task_name {
        None => node_id,
        Some(task_name) => format!("{node_id}/{task_name}"),
    };
    Ok(ChecksTarget {
        uri: canonical,
        job_id,
        label,
    })
}

#[cfg(test)]
mod tests {
    use super::checks_coords;

    #[test]
    fn a_checks_ref_accepts_the_shapes_an_agent_actually_holds() {
        let home = "cairn://p/cairn/3437/1/builder";
        for reference in [
            "cairn://p/cairn/3427/1/builder/checks",
            "cairn://p/cairn/3427/1/builder",
            "cairn://p/cairn/3427/1/builder/checks/",
        ] {
            let coords = checks_coords(reference, Some(home)).expect(reference);
            assert_eq!(coords.canonical, "cairn://p/cairn/3427/1/builder/checks");
            assert_eq!(coords.number, 3427);
            assert_eq!(coords.node_id, "builder");
            assert_eq!(coords.task_name, None);
        }

        let own = checks_coords("cairn:~/checks", Some(home)).unwrap();
        assert_eq!(own.canonical, format!("{home}/checks"));

        for reference in ["cairn:@/3427/1/builder/checks", "cairn:@3427/1/builder"] {
            let coords = checks_coords(reference, Some(home)).expect(reference);
            assert_eq!(coords.canonical, "cairn://p/cairn/3427/1/builder/checks");
        }

        let task =
            checks_coords("cairn://p/cairn/3427/1/builder/task/review/checks", None).unwrap();
        assert_eq!(task.task_name.as_deref(), Some("review"));
    }

    #[test]
    fn a_ref_that_is_not_a_node_is_refused_with_the_shape_it_needed() {
        for reference in [
            "cairn://p/cairn/3427",
            "cairn:~/terminal/dev",
            "cairn:@",
            "cairn:@/terminal/dev",
            "rust-tests",
            "",
        ] {
            checks_coords(reference, Some("cairn://p/cairn/1/1/builder")).expect_err(reference);
        }
        for reference in ["cairn:~/checks", "cairn:@/3427/1/builder/checks"] {
            assert!(checks_coords(reference, None)
                .unwrap_err()
                .contains("home node"));
        }
    }
}
