use super::*;

const COOLDOWN_RECHECK: Duration = Duration::from_secs(5 * 60);
const HOST_RECOVERY_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;

pub(super) struct Cooldown {
    until_unix_ms: i64,
    reason: Reason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum CooldownWait {
    Ended(Reason),
    Remaining(Duration),
}

impl CadenceSlots {
    #[doc(hidden)]
    pub fn cool(
        &mut self,
        project_id: &str,
        lane: &CadenceLane,
        until_unix_ms: i64,
        reason: Reason,
    ) -> bool {
        let key = (project_id.to_string(), lane.key());
        match self.cooldowns.get_mut(&key) {
            Some(cooldown) => {
                cooldown.until_unix_ms = until_unix_ms;
                cooldown.reason = cooldown.reason.join(reason);
                false
            }
            None => {
                self.cooldowns.insert(
                    key,
                    Cooldown {
                        until_unix_ms,
                        reason,
                    },
                );
                true
            }
        }
    }

    #[doc(hidden)]
    pub fn cooldown_wait(
        &mut self,
        project_id: &str,
        lane: &CadenceLane,
        now: i64,
    ) -> Option<CooldownWait> {
        let key = (project_id.to_string(), lane.key());
        let cooldown = self.cooldowns.get(&key)?;
        let remaining = cooldown.until_unix_ms.saturating_sub(now);
        if remaining > 0 {
            return Some(CooldownWait::Remaining(Duration::from_millis(
                remaining as u64,
            )));
        }
        self.cooldowns
            .remove(&key)
            .map(|cooldown| CooldownWait::Ended(cooldown.reason))
    }

    #[doc(hidden)]
    pub fn owe_run(&mut self, project_id: &str, lane: &CadenceLane) {
        self.owed_runs.insert((project_id.to_string(), lane.key()));
    }

    #[doc(hidden)]
    pub fn owes_run(&self, project_id: &str, lane: &CadenceLane) -> bool {
        self.owed_runs
            .contains(&(project_id.to_string(), lane.key()))
    }

    pub(super) fn run_answered(&mut self, project_id: &str, lane: &CadenceLane) {
        self.owed_runs.remove(&(project_id.to_string(), lane.key()));
    }
}

pub(super) fn rearm_after_cooldown(
    host: &Host,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    until_unix_ms: i64,
) {
    let reason = Reason {
        trigger: context.trigger,
        independent: context.independent,
    };
    let project_id = context.project_id.to_string();
    let (owed, started) = {
        let mut slots = host.slots().lock().unwrap();
        let owed = slots.owes_run(&project_id, lane);
        (
            owed,
            !owed && slots.cool(&project_id, lane, until_unix_ms, reason),
        )
    };
    if owed {
        arm(
            host,
            project_id,
            context.repo_path.to_string(),
            context.default_branch.to_string(),
            reason,
            LaneScope::lane(lane),
        );
        return;
    }
    if !started {
        return;
    }
    let host = host.clone();
    let lane = lane.clone();
    let repo_path = context.repo_path.to_string();
    let default_branch = context.default_branch.to_string();
    cairn_common::task::spawn(async move {
        loop {
            let wait = host
                .slots()
                .lock()
                .unwrap()
                .cooldown_wait(&project_id, &lane, now_ms());
            match wait {
                Some(CooldownWait::Remaining(remaining)) => tokio::select! {
                    () = host.fleet().runner_stopped() => return,
                    () = tokio::time::sleep(remaining.min(COOLDOWN_RECHECK)) => {}
                },
                Some(CooldownWait::Ended(reason)) => {
                    arm(
                        &host,
                        project_id,
                        repo_path,
                        default_branch,
                        reason,
                        LaneScope::lane(&lane),
                    );
                    return;
                }
                None => return,
            }
        }
    });
}

#[doc(hidden)]
pub async fn lane_cooling_down(
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    chain: &MainChain,
    now: i64,
    interval: i64,
) -> cairn_core_base::storage::DbResult<Option<i64>> {
    let (whole_suite, recovery_passes) = match lane.verdict {
        LaneVerdict::PerTest => (PER_TEST_WHOLE_SUITE, 2i64),
        LaneVerdict::Exit => (EXIT_WHOLE_SUITE, 1),
    };
    let open = crate::incident_evidence::OPEN_INCIDENT_ISSUE_SQL;
    let arch = cairn_db::sql::verdict_arch_clause("", &lane.platform, &lane.counts);
    let healthy = format!(
        "(verdict = 'passed' AND complete = 1 AND failure_kind IS NULL AND COALESCE(({whole_suite}), 0))"
    );
    let pass = db
        .query_opt(
            format!(
                "WITH latest AS (
                     SELECT commit_sha, ran_at, verdict, COALESCE(({whole_suite}), 0) AS whole_suite
                     FROM check_result_observations INDEXED BY idx_check_observations_main_candidates
                     WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                       AND cadence = 'main' AND complete = 1 AND failure_kind IS NULL
                       AND ran_at > ?4 AND ran_at <= ?5{arch}
                     ORDER BY ran_at DESC, (verdict = 'passed') ASC, id DESC LIMIT 1
                 )
                 SELECT commit_sha, ran_at FROM latest WHERE verdict = 'passed' AND whole_suite
                   AND NOT EXISTS (
                     SELECT 1 FROM main_incident_sources s INDEXED BY idx_main_incident_sources_lane_pending
                     LEFT JOIN check_result_observations o ON o.id = s.observation_id
                     WHERE s.project_id = ?1 AND s.check_name = ?2 AND s.platform = ?3
                       AND s.processed_at IS NULL
                       AND (o.verdict IS NOT 'passed' OR o.complete IS NOT 1)
                   ) AND CASE WHEN EXISTS (
                     SELECT 1 FROM main_incidents m
                     JOIN issues i ON i.id = m.issue_id AND +i.project_id = m.project_id
                     WHERE m.project_id = ?1 AND m.class != 'infrastructure' AND {open}
                       AND (m.identity = (?2 || ':' || ?3) OR EXISTS (
                           SELECT 1 FROM main_incident_evidence e
                           CROSS JOIN main_incident_sources s
                             ON s.project_id = e.project_id
                            AND s.event_key = CASE WHEN e.observation_id IS NULL THEN e.event_key
                                                   ELSE 'observation:' || e.observation_id END
                           WHERE e.project_id = m.project_id AND e.fingerprint = m.fingerprint
                             AND (e.issue_id = m.issue_id OR e.filed_at IS NULL)
                             AND s.check_name = ?2 AND s.platform = ?3
                       ))
                   ) THEN (
                     SELECT COUNT(*) FROM (
                         SELECT ran_at, {healthy} AS healthy
                         FROM check_result_observations INDEXED BY idx_check_observations_main_recovery
                         WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                           AND cadence = 'main' AND ran_at <= ?5{arch}
                         ORDER BY ran_at DESC, (verdict = 'passed') ASC, id DESC LIMIT ?6
                     ) recent
                     WHERE healthy AND ran_at / 1000 > COALESCE((
                         SELECT created_at
                         FROM main_incident_sources INDEXED BY idx_main_incident_sources_rowless_failure
                         WHERE project_id = ?1 AND check_name = ?2 AND platform = ?3
                           AND observation_id IS NULL AND cause_class = 'no-verdict'
                         ORDER BY created_at DESC LIMIT 1
                     ), -1)
                   ) = ?6 AND NOT EXISTS (
                     SELECT 1 FROM check_result_observations red INDEXED BY idx_check_observations_main_recovery
                     WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                       AND cadence = 'main' AND ran_at > ?7 AND ran_at <= ?5{arch}
                       AND executor_id IS NOT NULL AND NOT {healthy}
                       AND NOT EXISTS (
                         SELECT 1 FROM check_result_observations INDEXED BY idx_check_observations_main_recovery
                         WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                           AND cadence = 'main' AND ran_at > red.ran_at AND ran_at <= ?5{arch}
                           AND executor_id = red.executor_id AND {healthy}
                       )
                   ) ELSE 1 END"
            ),
            (
                context.project_id.to_string(),
                lane.check.clone(),
                lane.platform.clone(),
                now.saturating_sub(interval),
                now,
                recovery_passes,
                now.saturating_sub(HOST_RECOVERY_WINDOW_MS),
            ),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await?;
    Ok(pass
        .filter(|(commit, _)| chain.depth(commit).is_some_and(|depth| depth > 0))
        .map(|(_, ran_at)| ran_at.saturating_add(interval)))
}
