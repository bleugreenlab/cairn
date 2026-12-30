use crate::attention_host::StoreContainment;
use crate::orchestrator::Orchestrator;
use cairn_attention::wakes::measures::{issue_deployment, IssueDeployment};
use cairn_attention::wakes::rebuild::{
    boot_containment, issue_exists, resolve_rebuild_clause, BootContainment, Containment,
    RebuildClause, RebuildTarget, RunnerBoot,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub async fn resolve_target(
    orch: &Orchestrator,
    raw: &str,
    project: &str,
) -> Result<RebuildClause, String> {
    let (clause, _) = resolve_rebuild_clause(&StoreContainment::new(orch), raw, project).await?;
    if let RebuildTarget::Issue { project, number } = &clause.target {
        if !issue_exists(&crate::attention_host::measurements(orch), project, *number).await? {
            return Err(format!("{} does not exist", clause.target));
        }
    }
    Ok(clause)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveStart {
    Waiting,
    Live(i64),
    Closed(String),
}

pub async fn resolve_start(
    orch: &Orchestrator,
    target: &RebuildClause,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<LiveStart, String> {
    match &target.target {
        RebuildTarget::Issue { .. } => {
            match issue_deployment(
                &crate::attention_host::measurements(orch),
                &target.target.canonical(),
                boot,
                containment,
            )
            .await?
            {
                IssueDeployment::Closed(reason) => Ok(LiveStart::Closed(reason)),
                IssueDeployment::Deployed => Ok(boot
                    .map(|boot| LiveStart::Live(boot.booted_at))
                    .unwrap_or(LiveStart::Waiting)),
                _ => Ok(LiveStart::Waiting),
            }
        }
        RebuildTarget::Commit(commit) => {
            let Some(boot) = boot else {
                return Ok(LiveStart::Waiting);
            };
            match boot_containment(boot, containment, &target.project, commit).await {
                BootContainment::Contains { .. } => Ok(LiveStart::Live(boot.booted_at)),
                BootContainment::Unanswered(error) => Err(error),
                _ => Ok(LiveStart::Waiting),
            }
        }
    }
}

#[derive(Default)]
struct PendingWakes {
    measures: Vec<cairn_attention::wakes::measures::WakeMeasure>,
    schedules: Vec<super::schedules::WakeSchedule>,
}

type TargetKey = (String, String);

async fn pending_wakes(orch: &Orchestrator) -> Result<BTreeMap<TargetKey, PendingWakes>, String> {
    use super::schedules;
    use cairn_attention::wakes::measures;
    let db = &orch.db.local;
    let mut targets = BTreeMap::<_, PendingWakes>::new();
    for measure in measures::pending_live_measures(db).await? {
        if let (Some(target), Some(project)) = (&measure.live_target, &measure.live_project) {
            targets
                .entry((target.clone(), project.clone()))
                .or_default()
                .measures
                .push(measure);
        }
    }
    for schedule in schedules::load_pending_live_wake_schedules(db).await? {
        if let (Some(target), Some(project)) = (&schedule.live_target, &schedule.live_project) {
            targets
                .entry((target.clone(), project.clone()))
                .or_default()
                .schedules
                .push(schedule);
        }
    }
    Ok(targets)
}

impl PendingWakes {
    async fn apply(self, orch: &Orchestrator, start: LiveStart) -> bool {
        use super::schedules;
        use cairn_attention::wakes::measures;
        let db = &orch.db.local;
        let mut changed = false;
        for measure in self.measures {
            let result = match &start {
                LiveStart::Live(at) => measures::latch_live_measure(db, &measure.id, *at).await,
                LiveStart::Closed(reason) => {
                    measures::cancel_live_measure(
                        &crate::attention_host::measurements(orch),
                        &measure,
                        reason,
                    )
                    .await
                }
                LiveStart::Waiting => continue,
            };
            match result {
                Ok(settled) => changed |= settled,
                Err(error) => {
                    log::warn!("Could not settle live measurement {}: {error}", measure.id)
                }
            }
        }
        for schedule in self.schedules {
            let result = match &start {
                LiveStart::Live(at) => {
                    schedules::latch_live_wake_schedule(db, &schedule.id, *at).await
                }
                LiveStart::Closed(reason) => {
                    schedules::cancel_live_wake_schedule(orch, &schedule, reason).await
                }
                LiveStart::Waiting => continue,
            };
            match result {
                Ok(settled) => changed |= settled,
                Err(error) => log::warn!("Could not settle live schedule {}: {error}", schedule.id),
            }
        }
        changed
    }
}

#[cfg(feature = "test-utils")]
pub async fn settle_pending(
    orch: &Orchestrator,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<(), String> {
    for ((target, project), wakes) in pending_wakes(orch).await? {
        let target = RebuildClause::new(RebuildTarget::from_stored(&target)?, &project);
        wakes
            .apply(orch, resolve_start(orch, &target, boot, containment).await?)
            .await;
    }
    Ok(())
}

const MAX_PROBES: usize = 4;
const RETRY_AFTER: Duration = Duration::from_secs(60);

enum Probe {
    InFlight,
    RetryAt(Instant),
}

#[derive(Clone, Default)]
pub struct LiveWakeResolver {
    scanning: Arc<AtomicBool>,
    probes: Arc<Mutex<BTreeMap<TargetKey, Probe>>>,
}

struct ScanSlot(Arc<AtomicBool>);

impl Drop for ScanSlot {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct ProbeSlot {
    probes: Arc<Mutex<BTreeMap<TargetKey, Probe>>>,
    key: TargetKey,
    settled: bool,
}

impl Drop for ProbeSlot {
    fn drop(&mut self) {
        let mut probes = self
            .probes
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if self.settled {
            probes.remove(&self.key);
        } else {
            probes.insert(
                self.key.clone(),
                Probe::RetryAt(Instant::now() + RETRY_AFTER),
            );
        }
    }
}

impl LiveWakeResolver {
    pub fn kick(
        &self,
        orch: &Orchestrator,
        boot: Option<&RunnerBoot>,
        containment: Arc<dyn Containment>,
    ) -> bool {
        if self.scanning.swap(true, Ordering::AcqRel) {
            return false;
        }
        let scan = ScanSlot(self.scanning.clone());
        let resolver = self.clone();
        let orch = orch.clone();
        let boot = boot.cloned();
        cairn_common::task::spawn(async move {
            let _scan = scan;
            if let Err(error) = resolver.scan(&orch, boot, containment).await {
                log::warn!("Could not scan waiting live wakes: {error}");
            }
        });
        true
    }

    fn claim(&self, key: TargetKey) -> Option<ProbeSlot> {
        let mut probes = self
            .probes
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if probes.get(&key).is_some_and(|probe| match probe {
            Probe::InFlight => true,
            Probe::RetryAt(retry_at) => *retry_at > Instant::now(),
        }) || probes
            .values()
            .filter(|probe| matches!(probe, Probe::InFlight))
            .count()
            >= MAX_PROBES
        {
            return None;
        }
        probes.insert(key.clone(), Probe::InFlight);
        Some(ProbeSlot {
            probes: self.probes.clone(),
            key,
            settled: false,
        })
    }

    async fn scan(
        &self,
        orch: &Orchestrator,
        boot: Option<RunnerBoot>,
        containment: Arc<dyn Containment>,
    ) -> Result<(), String> {
        let targets = pending_wakes(orch).await?;
        let targets = {
            let mut probes = self
                .probes
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            probes
                .retain(|key, probe| matches!(probe, Probe::InFlight) || targets.contains_key(key));
            let mut ordered: Vec<_> = targets.into_iter().collect();
            ordered.sort_by_key(|(key, _)| match probes.get(key) {
                Some(Probe::RetryAt(retry_at)) => Some(*retry_at),
                _ => None,
            });
            ordered
        };
        let boot = boot
            .filter(|boot| boot.source_commit.is_some())
            .map(Arc::new);
        let mut cancelled = false;
        for (key, wakes) in targets {
            let target = match RebuildTarget::from_stored(&key.0) {
                Ok(target) => RebuildClause::new(target, &key.1),
                Err(error) => {
                    log::warn!("Could not read live wake target: {error}");
                    continue;
                }
            };
            if matches!(&target.target, RebuildTarget::Issue { .. }) {
                match resolve_start(orch, &target, None, &*containment).await {
                    Ok(start @ LiveStart::Closed(_)) => {
                        cancelled |= wakes.apply(orch, start).await;
                        continue;
                    }
                    Err(error) => log::warn!(
                        "Could not read issue for live wake {}: {error}",
                        target.target
                    ),
                    _ => {}
                }
            }
            let Some(boot) = boot.clone() else { continue };
            let Some(mut slot) = self.claim(key) else {
                continue;
            };
            let orch = orch.clone();
            let containment = containment.clone();
            cairn_common::task::spawn(async move {
                match resolve_start(&orch, &target, Some(&boot), &*containment).await {
                    Ok(start) => slot.settled = wakes.apply(&orch, start).await,
                    Err(error) => log::warn!(
                        "Could not resolve live wake target {}: {error}",
                        target.target
                    ),
                }
                let changed = slot.settled;
                drop(slot);
                if changed {
                    cairn_attention::wakes::metrics::scheduler_wake().notify_one();
                }
            });
        }
        if cancelled {
            cairn_attention::wakes::metrics::scheduler_wake().notify_one();
        }
        Ok(())
    }
}
