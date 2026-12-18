use crate::orchestrator::Orchestrator;
use crate::runs::batches::detached;
use cairn_core_base::storage::RowExt;
use cairn_fleet::absence::{events, lane_in_db, load, save, Fact, LinkIdentity};
use std::collections::HashMap;

async fn last_lane(orch: &Orchestrator, id: &str) -> Result<Option<Fact>, String> {
    let mut latest: Option<Fact> = None;
    for db in orch.db.all_dbs().await {
        if let Some(fact) = lane_in_db(&db, id).await? {
            if latest.as_ref().is_none_or(|old| fact.at_ms > old.at_ms) {
                latest = Some(fact);
            }
        }
    }
    Ok(latest)
}

async fn blocked(orch: &Orchestrator) -> Result<HashMap<String, Vec<String>>, String> {
    let mut by_name: HashMap<String, Vec<String>> = HashMap::new();
    for db in orch.db.all_dbs().await {
        for batch in detached::all_running(&db).await? {
            if batch.state != detached::DetachedState::Running
                || detached::has_live_resolver(&batch.request_id)
                || detached::batch_is_live(orch, &batch.request_id)
            {
                continue;
            }
            if detached::placed_here(&batch.request_id)
                || crate::runs::batches::adopted::has_open_adoption(&db, &batch.request_id)
                    .await
                    .map_err(|e| e.to_string())?
            {
                continue;
            }
            let placed = batch.settlement.as_ref().and_then(|s| s.placed_on.as_ref());
            let holder = detached::holder_of(orch, &batch.request_id, placed).await?;
            // A closed runner's never-claimed entry cannot be on any machine.
            if matches!(holder, detached::Holder::NeverClaimed { .. }) {
                continue;
            }
            if let cairn_fleet::execution_lifetime::RequestReport::Unknown { awaiting } = orch
                .fleet
                .request_report(&batch.request_id, holder.executor_id())
            {
                for name in awaiting {
                    by_name
                        .entry(name)
                        .or_default()
                        .push(format!("{} (job {})", batch.request_id, batch.job_id));
                }
            }
        }
    }
    for requests in by_name.values_mut() {
        requests.sort();
        requests.dedup();
    }
    Ok(by_name)
}

async fn deliver(orch: &Orchestrator) -> Result<(), String> {
    let local = &orch.db.local;
    let pending = local.query_all(
        "SELECT idempotency_key,content FROM executor_absence_notices WHERE delivered_at_ms IS NULL ORDER BY rowid",
        (), |row| Ok((row.text(0)?, row.text(1)?)),
    ).await.map_err(|e| e.to_string())?;
    if pending.is_empty() {
        return Ok(());
    }
    let db = orch.db.for_project("cairn").await;
    let thread = crate::threads::active_thread_by_home(
        &db,
        "cairn",
        &cairn_uri::ThreadHome::top("execution"),
    )
    .await
    .map_err(|e| e.to_string())?
    .ok_or("active cairn execution thread not found; notices remain pending")?
    .thread_id;
    let job = crate::threads::ensure_thread_session(&db, &thread).await?;
    for (key, content) in pending {
        crate::messages::delivery::queue_system_direct_once_to_job(
            orch,
            &job,
            &content,
            crate::messages::queued::DeliveryUrgency::Steer,
            &key,
        )?;
        local.execute(
            "UPDATE executor_absence_notices SET delivered_at_ms=?2 WHERE idempotency_key=?1 AND delivered_at_ms IS NULL",
            (key, cairn_fleet::unix_time_ms() as i64),
        ).await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Called serially by the runner's monitor. All notice transitions are committed
/// with their outbox row before delivery; retries use the same system-direct key.
pub(crate) async fn sweep(orch: &Orchestrator) -> Result<(), String> {
    let now = cairn_fleet::unix_time_ms();
    let local = &orch.db.local;
    let mut states = load(local).await?;
    let away = orch.fleet.unattached_enrolled_remotes();
    let attached = orch.fleet.inspect_executors(now);
    let blocked = blocked(orch).await?;
    let mut machines: HashMap<String, (String, bool)> = away
        .iter()
        .map(|remote| (remote.executor_id.clone(), (remote.name.clone(), true)))
        .collect();
    for machine in &attached {
        let id = &machine.health.identity.executor_id;
        if orch.fleet.is_enrolled_remote(id) {
            machines.insert(id.clone(), (machine.name.clone(), false));
        }
    }
    for (id, (name, _)) in machines {
        let state = states.entry(id.clone()).or_default();
        state.name = name.clone();
        let mut notices = Vec::new();
        for event in events(local, &id, &state.cursor).await? {
            state.event(&id, event, &mut notices);
        }
        if let Some(lane) = last_lane(orch, &id).await? {
            if state
                .lane
                .as_ref()
                .is_none_or(|old| lane.at_ms >= old.at_ms)
            {
                state.lane = Some(lane);
            }
        }
        state.credential_expiry_ms = local
            .query_opt(
                "SELECT expires_at FROM executor_enrollments WHERE device_kind='executor'
             AND enrolled_endpoint_id=?1 AND revoked_at IS NULL",
                (id.clone(),),
                |row| row.i64(0),
            )
            .await
            .map_err(|e| e.to_string())?
            .map(|seconds| (seconds.max(0) as u64).saturating_mul(1000));
        state.blocked = blocked.get(&name).cloned().unwrap_or_default();
        // No I/O between this atomic connection observation and the transition.
        // The early fleet snapshots enumerate identities only.
        let (observed_ms, absent) = {
            let connections = orch.fleet.lock_connections();
            let observed_ms = cairn_fleet::unix_time_ms();
            let present = connections.get(&id);
            if let Some(machine) = present {
                let fact = |value| Fact {
                    at_ms: observed_ms,
                    source: "current executor inspection".into(),
                    value,
                };
                state.build = machine.executor_build_id.clone().map(fact);
                state.link_path = machine.link_path.as_ref().map(|path| {
                    fact(format!(
                        "{} -> {} ({})",
                        path.executor,
                        path.runner,
                        if path.through_tunnel() {
                            "tunnel"
                        } else {
                            "direct; no tunnel"
                        },
                    ))
                });
                if let Some(update) = &machine.last_update {
                    if state
                        .update
                        .as_ref()
                        .is_none_or(|old| update.at_unix_ms >= old.at_ms)
                    {
                        state.update = Some(Fact {
                            at_ms: update.at_unix_ms,
                            source: "executor UpdateReport (current inspection)".into(),
                            value: serde_json::to_string(update).map_err(|e| e.to_string())?,
                        });
                    }
                }
            }
            let link = present.and_then(|machine| {
                orch.fleet
                    .runner_incarnation()
                    .map(|incarnation| LinkIdentity {
                        incarnation: incarnation.to_string(),
                        generation: machine.generation,
                    })
            });
            let detached_generation_still_tearing_down = state.link_has_detached(link.as_ref());
            if present.is_some() {
                state.attached_link = link;
            }
            (
                observed_ms,
                present.is_none() || detached_generation_still_tearing_down,
            )
        };
        state.observe(&id, absent, observed_ms, &mut notices);
        save(local, &id, state, &notices).await?;
    }
    deliver(orch).await
}

/// Read-only projection: resource reads neither advance the clock nor deliver.
pub async fn incident_lines(orch: &Orchestrator) -> Result<HashMap<String, String>, String> {
    let states = load(&orch.db.local).await?;
    let (now, current) = {
        let connections = orch.fleet.lock_connections();
        let now = cairn_fleet::unix_time_ms();
        let current: HashMap<String, LinkIdentity> = connections
            .iter()
            .filter_map(|(id, machine)| {
                orch.fleet.runner_incarnation().map(|incarnation| {
                    (
                        id.clone(),
                        LinkIdentity {
                            incarnation: incarnation.to_string(),
                            generation: machine.generation,
                        },
                    )
                })
            })
            .collect();
        (now, current)
    };
    Ok(states
        .into_iter()
        .filter_map(|(id, state)| {
            state
                .incident_line(now, current.get(&id))
                .map(|line| (id, line))
        })
        .collect())
}
