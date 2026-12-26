use cairn_common::executor_protocol::{ResidencyHolder, ScratchSyncEstimate};

use super::owner;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

const MAX_TASK_DEPTH: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScratchHolder {
    pub process: String,
    pub executor_id: String,
    pub job_id: String,
}

pub async fn sharing_jobs(db: &LocalDb, owner_job_id: &str) -> Vec<String> {
    let mut jobs = vec![owner_job_id.to_owned()];
    let mut frontier = vec![owner_job_id.to_owned()];
    for _ in 0..MAX_TASK_DEPTH {
        let mut next = Vec::new();
        for parent in &frontier {
            let children = db
                .query_all(
                    "SELECT id FROM jobs WHERE parent_job_id = ?1",
                    (parent.clone(),),
                    |row| row.text(0),
                )
                .await
                .unwrap_or_default();
            for child in children {
                let is_task = cairn_core_base::jobs::queries::home_uri_for_job(db, &child)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|uri| uri.contains("/task/"));
                if is_task && !jobs.contains(&child) {
                    jobs.push(child.clone());
                    next.push(child);
                }
            }
        }
        if next.is_empty() {
            break;
        }
        frontier = next;
    }
    jobs
}

pub async fn holders(orch: &Orchestrator, db: &LocalDb, owner_job_id: &str) -> Vec<ScratchHolder> {
    let mut holders = Vec::new();
    for job_id in sharing_jobs(db, owner_job_id).await {
        let terminals = db
            .query_all(
                "SELECT slug FROM job_terminals WHERE job_id = ?1 AND status = 'running'
                 ORDER BY slug",
                (job_id.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap_or_default();
        let processes: Vec<String> = terminals
            .into_iter()
            .map(|slug| format!("terminal `{slug}`"))
            .chain(
                orch.repl_state
                    .resident_slugs(&job_id)
                    .into_iter()
                    .map(|slug| format!("REPL `{slug}`")),
            )
            .collect();
        if processes.is_empty() {
            continue;
        }
        let Some(home) = orch.fleet.predicted_job_home(&ResidencyHolder::Job {
            job_id: job_id.clone(),
        }) else {
            continue;
        };
        holders.extend(processes.into_iter().map(|process| ScratchHolder {
            process,
            executor_id: home.executor_id.clone(),
            job_id: job_id.clone(),
        }));
    }
    holders
}

pub fn named(holders: &[ScratchHolder]) -> String {
    match holders {
        [only] => only.process.clone(),
        many => many
            .iter()
            .map(|holder| holder.process.as_str())
            .collect::<Vec<_>>()
            .join(", "),
    }
}

fn by_machine(holders: Vec<ScratchHolder>) -> Vec<(String, Vec<ScratchHolder>)> {
    let mut machines: Vec<(String, Vec<ScratchHolder>)> = Vec::new();
    for holder in holders {
        match machines
            .iter_mut()
            .find(|(executor_id, _)| *executor_id == holder.executor_id)
        {
            Some((_, on_machine)) => on_machine.push(holder),
            None => machines.push((holder.executor_id.clone(), vec![holder])),
        }
    }
    machines
}

fn preferred<'a>(
    machines: &'a [(String, Vec<ScratchHolder>)],
    can_take: impl Fn(&str) -> bool,
    price_ms: impl Fn(&str) -> u64,
    own_home: Option<&str>,
) -> Option<&'a (String, Vec<ScratchHolder>)> {
    machines
        .iter()
        .enumerate()
        .filter(|(_, (executor_id, _))| can_take(executor_id))
        .min_by_key(|(order, (executor_id, _))| {
            (
                price_ms(executor_id),
                Some(executor_id.as_str()) != own_home,
                *order,
            )
        })
        .map(|(_, machine)| machine)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Affinity {
    pub executor_id: Option<String>,
    pub note: String,
}

#[doc(hidden)]
pub fn affinity_among(
    machines: &[(String, Vec<ScratchHolder>)],
    can_take: impl Fn(&str) -> bool,
    price_ms: impl Fn(&str) -> u64,
    own_home: Option<&str>,
    machine_name: impl Fn(&str) -> String,
) -> Option<Affinity> {
    if machines.is_empty() {
        return None;
    }
    if let Some((executor_id, on_machine)) = preferred(machines, can_take, price_ms, own_home) {
        let machine = machine_name(executor_id);
        let holding = named(on_machine);
        return Some(Affinity {
            executor_id: Some(executor_id.clone()),
            note: format!(
                "This batch named no machine. Placement preferred {machine} beside {holding}, which holds this node's scratch there. That is affinity, not a pin: if another machine was chosen, it ran against the scratch as last written back."
            ),
        });
    }
    let holding = machines
        .iter()
        .map(|(executor_id, on_machine)| {
            format!("{} on {}", named(on_machine), machine_name(executor_id))
        })
        .collect::<Vec<_>>()
        .join("; ");
    Some(Affinity {
        executor_id: None,
        note: format!(
            "This node's scratch is held by {holding}, and no machine holding it can take this batch now, so the batch was placed without that affinity and ran against the scratch as last written back."
        ),
    })
}

pub async fn affinity(
    orch: &Orchestrator,
    db: &LocalDb,
    scratch: &owner::ResolvedScratch,
    job_id: &str,
) -> Option<Affinity> {
    let machines = by_machine(holders(orch, db, &scratch.owner_job_id).await);
    if machines.is_empty() {
        return None;
    }
    let job_holder = ResidencyHolder::Job {
        job_id: job_id.to_owned(),
    };
    let estimate = match machines.len() {
        1 => ScratchSyncEstimate::default(),
        _ => super::placement::estimate(orch, scratch).await,
    };
    let own_home = orch
        .fleet
        .predicted_job_home(&job_holder)
        .map(|home| home.executor_id);
    affinity_among(
        &machines,
        |executor_id| orch.fleet.scratch_holder_can_take(executor_id, &job_holder),
        |executor_id| estimate.ms_for(executor_id),
        own_home.as_deref(),
        |executor_id| orch.fleet.executor_name_for_text(executor_id),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn holder(process: &str, executor_id: &str) -> ScratchHolder {
        ScratchHolder {
            process: process.into(),
            executor_id: executor_id.into(),
            job_id: "job".into(),
        }
    }

    fn name(id: &str) -> String {
        format!("**{id}**")
    }

    fn machines() -> Vec<(String, Vec<ScratchHolder>)> {
        by_machine(vec![
            holder("terminal `dev`", "a"),
            holder("terminal `test`", "b"),
            holder("REPL `py`", "a"),
        ])
    }

    #[test]
    fn the_warmer_holder_wins_when_both_can_take_the_batch() {
        let machines = machines();
        let price = |id: &str| if id == "a" { 900 } else { 0 };
        let chosen = affinity_among(&machines, |_| true, price, None, name).unwrap();
        assert_eq!(chosen.executor_id.as_deref(), Some("b"));
    }

    #[test]
    fn equally_warm_holders_prefer_the_batchs_own_environment_then_the_first_found() {
        let machines = machines();
        let own = affinity_among(&machines, |_| true, |_| 0, Some("b"), name).unwrap();
        assert_eq!(own.executor_id.as_deref(), Some("b"));
        let first = affinity_among(&machines, |_| true, |_| 0, None, name).unwrap();
        assert_eq!(first.executor_id.as_deref(), Some("a"));
    }
}
