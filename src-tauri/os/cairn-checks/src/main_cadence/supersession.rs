use super::*;

const SUPERSEDE_RETRY: Duration = Duration::from_secs(15);

impl LaneRun {
    pub(super) fn superseded(&self) -> bool {
        self.queued.as_ref().is_some_and(|(_, tip)| {
            self.commit != tip.commit
                || self.governing_revision.as_ref() != Some(&tip.governing_revision)
        })
    }
}

impl CadenceSlots {
    #[doc(hidden)]
    pub fn superseded(&self, project_id: &str, lane: &CadenceLane) -> bool {
        self.lanes
            .get(&(project_id.to_string(), lane.key()))
            .is_some_and(LaneRun::superseded)
    }

    fn newer_tip(&self, project_id: &str, lane: &CadenceLane) -> Option<Arc<tokio::sync::Notify>> {
        self.lanes
            .get(&(project_id.to_string(), lane.key()))
            .map(|run| run.newer_tip.clone())
    }

    #[doc(hidden)]
    pub fn carry_superseded_reason(&mut self, project_id: &str, lane: &CadenceLane) {
        if let Some(run) = self.lanes.get_mut(&(project_id.to_string(), lane.key())) {
            if let Some((queued, _)) = run.queued.as_mut() {
                *queued = queued.join(run.reason);
            }
        }
    }
}

pub(super) async fn execute_unless_superseded(
    host: &Host,
    project_id: &str,
    lane: &CadenceLane,
    contract: Box<dyn SealedLane>,
    dispatch: LaneDispatch,
) -> Result<LaneResult, String> {
    let purpose = dispatch.purpose.clone();
    let newer_tip = host.slots().lock().unwrap().newer_tip(project_id, lane);
    let mut execution = contract.execute(dispatch);
    let Some(newer_tip) = newer_tip else {
        return execution.await;
    };
    let withdrawal = async {
        loop {
            if !host.slots().lock().unwrap().superseded(project_id, lane) {
                newer_tip.notified().await;
                continue;
            }
            match host
                .fleet()
                .withdraw_queued_main_cadence(&purpose, &lane.check)
                .await
            {
                Ok(true) => {
                    log::info!(
                        "main cadence {} on {}: withdrew a queued run for a newer tip",
                        lane.check,
                        lane.platform
                    );
                    return;
                }
                Ok(false) => {}
                Err(error) => log::warn!(
                    "main cadence {} on {}: could not withdraw a queued run for a newer tip: {error}",
                    lane.check,
                    lane.platform
                ),
            }
            tokio::time::sleep(SUPERSEDE_RETRY).await;
        }
    };
    tokio::select! {
        biased;
        result = &mut execution => return result,
        () = withdrawal => {}
    }
    execution.await
}

pub(super) fn withdrawn_for_newer_tip(
    host: &Host,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    attempted: Attempted,
) -> LaneAttempt {
    host.slots()
        .lock()
        .unwrap()
        .carry_superseded_reason(context.project_id, lane);
    LaneAttempt::Verdict(
        CadenceVerdict::Withdrawn {
            cause: CancelCause::Superseded.sentence(),
        },
        attempted,
    )
}
