use super::budget::{CallDeadlines, CANCEL_MARGIN};
use super::durable::{
    cannot_resume_in_place, detach_dropped_call, establish_durable_record, park_dropped_hold,
    record_detached, release_steered_hold, retry_held_delivery, spawn_detached_resolver,
    spawn_parked_resolver, Arming, DetachedRecord, Durable, DurableRecord, HeldCall, ParkedAnswer,
    RUNNER_STOPPED_WHILE_RUNNING, TURN_SUSPENDED,
};
use super::entry::{background_reason, unresumable_reason};
use super::host_batch::UNDECLARED_PAST_WINDOW;
use cairn_core::internal::callback::answer_timeline;
use cairn_core::internal::callback::answer_timeline::AnswerOutcome;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{
    Background, NestedAnswer, CALL_ABANDONED_REASON, INLINE_CHILD_DETACHED, UNSTEERED_FOR_NOTICE,
};
use cairn_core::internal::runs::batches::open_calls::SetAside;
use cairn_core::internal::runs::batches::output::run_envelope;
use cairn_core::internal::runs::batches::settlement::{
    BatchAnswer, RunFailure, RUN_BATCH_SUSPENDED_MARKER,
};
use cairn_core::internal::runs::batches::{detached, ledger, BatchControl};
use cairn_core::responses::Interruption;

pub(crate) const UNPARKED_HOST_BATCH_WHY: &str = "This call had no `run` tool call of its own to suspend on, so it had to answer inside the window its transport waits for. A `cairn.run` from @cairn/sdk inside a shell or script item is the usual case; two byte-identical `run` calls issued together are the other. Make the call as a top-level `run` item to let it run to its declared timeout.";

pub struct CallAnswer {
    pub orch: Orchestrator,
    pub request: McpCallbackRequest,
    pub control: std::sync::Arc<BatchControl>,
    pub deadlines: CallDeadlines,
    pub rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
    pub held: Option<HeldCall>,
    pub arming: Option<Arming>,
    pub detached: Option<DetachedRecord>,
    pub never_parks: bool,
    pub turn_id: Option<String>,
    pub answered: bool,
}

fn received(
    outcome: Result<
        Result<BatchAnswer, tokio::sync::oneshot::error::RecvError>,
        tokio::time::error::Elapsed,
    >,
) -> Option<BatchAnswer> {
    match outcome {
        Ok(Ok(answer)) => Some(answer),
        Ok(Err(_)) => Some(BatchAnswer::task_failed()),
        Err(_) => None,
    }
}

impl CallAnswer {
    pub(super) async fn wait_until(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Option<BatchAnswer> {
        let rx = self.rx.as_mut()?;
        received(tokio::time::timeout_at(deadline, rx).await)
    }

    fn take_hold(
        &mut self,
        armed: Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>,
    ) {
        match armed {
            Ok(Ok((record, db, _))) => self.held = Some(HeldCall { record, db }),
            Ok(Err(reason)) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: {reason}",
                self.control.request_id
            ),
            Err(error) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: arming failed ({error})",
                self.control.request_id
            ),
        }
    }

    pub(super) async fn wait_steerable(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<BatchAnswer>, String> {
        let control = self.control.clone();
        loop {
            let waited = tokio::select! {
                biased;
                answer = self.wait_until(deadline) => Some(answer),
                () = control.steered.notified() => None,
            };
            match waited {
                Some(answer) => return Ok(answer),
                None => {
                    if let Some(reply) = self.detach_for_message().await {
                        return Err(reply);
                    }
                }
            }
        }
    }

    pub(super) async fn race_arming(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<BatchAnswer>, String> {
        #[allow(clippy::large_enum_variant)]
        enum Race {
            Armed(Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>),
            Answered(Option<BatchAnswer>),
            Steered,
        }
        let control = self.control.clone();
        let race = {
            let task = &mut self
                .arming
                .as_mut()
                .expect("a hold being raced is being armed")
                .task;
            let rx = self
                .rx
                .as_mut()
                .expect("an unanswered call holds its receiver");
            tokio::select! {
                biased;
                outcome = tokio::time::timeout_at(deadline, rx) => Race::Answered(received(outcome)),
                armed = task => Race::Armed(armed),
                () = control.steered.notified() => Race::Steered,
            }
        };
        match race {
            Race::Armed(armed) => {
                self.arming = None;
                self.take_hold(armed);
                self.wait_steerable(deadline).await
            }
            Race::Answered(answer) => {
                if let Some(arming) = self.arming.take() {
                    if let Some(armed) = arming.settle().await {
                        self.take_hold(armed);
                    }
                }
                Ok(answer)
            }
            Race::Steered => {
                if let Some(arming) = self.arming.take() {
                    if let Some(armed) = arming.settle().await {
                        self.take_hold(armed);
                    }
                }
                if let Some(reply) = self.detach_for_message().await {
                    return Err(reply);
                }
                self.wait_steerable(deadline).await
            }
        }
    }

    fn finish(&mut self, outcome: AnswerOutcome, envelope: String) -> String {
        if matches!(outcome, AnswerOutcome::Cancelled) {
            // WHY: a cancelled reply can precede preparation's cancellation boundary, so its real result
            // is drained for a later capture row.
            if let Some(rx) = self.rx.take() {
                let (orch, control) = (self.orch.clone(), self.control.clone());
                let live = detached::LiveResolver::claim(&control.request_id);
                cairn_common::task::spawn(async move {
                    let _live = live;
                    let answer = rx.await.unwrap_or_else(|_| BatchAnswer::task_failed());
                    if let Some(db) = control.recorded_db() {
                        control.persist_snapshot(&db).await;
                        detached::settle_answered_inline(
                            &orch,
                            &db,
                            &control.request_id,
                            &control.verdict_for(&answer.resume_text),
                            &answer.resume_text,
                        )
                        .await;
                    }
                });
            }
        }
        self.answered = true;
        if matches!(outcome, AnswerOutcome::Detached) {
            self.control
                .answered_detached
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        self.orch.steerable_calls().close(&self.control.request_id);
        self.control.record_phases();
        self.control.record_end(outcome, envelope.len());
        answer_timeline::set_outcome(outcome);
        envelope
    }

    async fn reply_has_no_reader(&self) -> bool {
        if (self.control.nested.get().is_none() && !self.request.is_model_facing())
            || !cannot_resume_in_place(&self.orch, &self.request).await
        {
            return false;
        }
        let Some(run_id) = self.request.run_id.as_deref() else {
            return false;
        };
        let Ok((_, db)) =
            cairn_core_base::run_context::lookup_run_routed(&self.orch.db, &self.request).await
        else {
            return false;
        };
        let turn_id = match self.turn_id.clone() {
            Some(turn_id) => turn_id,
            None => {
                match cairn_core::internal::runs::durable_suspend::suspending_turn_id(
                    &self.orch, &db, run_id,
                )
                .await
                {
                    Some(turn_id) => turn_id,
                    None => return false,
                }
            }
        };
        match db
            .query_opt_text("SELECT state FROM turns WHERE id=?1", (turn_id,))
            .await
        {
            Ok(Some(state)) => state != "running",
            _ => false,
        }
    }

    async fn deliver_to_job(&mut self, answer: BatchAnswer) -> Result<String, Box<BatchAnswer>> {
        let _live = detached::LiveResolver::claim(&self.control.request_id);
        let record = match self.detached.take() {
            Some(record) => Ok(record),
            None => record_detached(&self.orch, &self.request, &self.control, TURN_SUSPENDED).await,
        };
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                log::warn!(
                    "run batch {} answered after its turn was suspended, but could not be recorded as detached ({error}); its answer goes to a call nobody reads",
                    self.control.request_id
                );
                return Err(Box::new(answer));
            }
        };
        if let Err(error) = detached::detach_inline(
            &self.orch,
            &record.db,
            &self.control.request_id,
            TURN_SUSPENDED,
        )
        .await
        {
            log::warn!("could not record run batch turn suspension: {error}");
        }
        log::info!(
            "run batch {} answered after its turn was suspended; its result goes to the job as a notice",
            self.control.request_id
        );
        let (verdict, output) = self.control.detached_settlement(&answer.resume_text);
        self.control.persist_snapshot(&record.db).await;
        detached::settle_and_deliver(
            &self.orch,
            &record.db,
            &self.control.request_id,
            &verdict,
            &output,
        )
        .await;
        let text = detached::turn_suspended_answer_text(&self.control.handle());
        Ok(self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new())))
    }

    pub(super) async fn answer(&mut self, answer: BatchAnswer) -> String {
        use cairn_core::internal::runs::durable_suspend::{self, HeldDelivery};

        let handed_off = answer.item_suspended;
        let ended = |outcome: AnswerOutcome| {
            if handed_off {
                AnswerOutcome::Parked
            } else {
                outcome
            }
        };

        let answer = if self.held.is_some() || self.detached.is_some() {
            let Some(answer) = self.control.left_for_next_runner(&self.orch, answer) else {
                let (outcome, text) = if self.held.take().is_some() {
                    (
                        AnswerOutcome::Parked,
                        RUN_BATCH_SUSPENDED_MARKER.to_string(),
                    )
                } else {
                    let handle = self.control.handle();
                    let text = detached::detach_answer_text(&handle, RUNNER_STOPPED_WHILE_RUNNING);
                    (AnswerOutcome::Detached, text)
                };
                return self.finish(outcome, run_envelope(text, Vec::new()));
            };
            answer
        } else {
            answer
        };

        let answer = if self.held.is_none()
            && !answer.item_suspended
            && self.control.cancelled_detail().is_none()
            && self.reply_has_no_reader().await
        {
            match self.deliver_to_job(answer).await {
                Ok(reply) => return reply,
                Err(answer) => *answer,
            }
        } else {
            answer
        };

        if self.control.cancelled_detail().is_some() && self.detached.is_none() {
            match record_detached(
                &self.orch,
                &self.request,
                &self.control,
                "its batch was explicitly cancelled",
            )
            .await
            {
                Ok(record) => self.detached = Some(record),
                Err(error) => log::warn!("could not retain cancelled batch page: {error}"),
            }
        }
        let detached_db = self
            .detached
            .take()
            .map(|record| record.db)
            .or_else(|| self.held.as_ref().map(|held| held.db.clone()))
            .or_else(|| self.control.stage().row.clone());
        if let Some(db) = detached_db {
            self.control.persist_snapshot(&db).await;
            detached::settle_answered_inline(
                &self.orch,
                &db,
                &self.control.request_id,
                &self.control.verdict_for(&answer.resume_text),
                &answer.resume_text,
            )
            .await;
        }
        let Some(held) = self.held.take() else {
            return self.finish(ended(AnswerOutcome::Answered), answer.envelope);
        };
        // WHY: delivery runs on its own task, so a delivery still writing at the deadline is not
        // dropped mid-write.
        let delivery = cairn_common::task::spawn({
            let (orch, db, record) = (self.orch.clone(), held.db.clone(), held.record.clone());
            async move { durable_suspend::deliver_held_inline(&orch, &db, &record).await }
        });
        let delivered = tokio::time::timeout_at(self.deadlines.answer, delivery).await;
        match delivered {
            Ok(Ok(Ok(HeldDelivery::Delivered))) => {
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Ok(Ok(Ok(HeldDelivery::TurnYielded))) => {
                match durable_suspend::convert_hold_to_park(&self.orch, &held.db, &held.record)
                    .await
                {
                    Ok(handoff) => {
                        spawn_parked_resolver(
                            &self.orch,
                            self.control.clone(),
                            held.record,
                            held.db,
                            handoff,
                            ParkedAnswer::Ready(Box::new(answer)),
                        );
                        self.finish(
                            AnswerOutcome::Parked,
                            run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_string(), Vec::new()),
                        )
                    }
                    Err(error) => {
                        log::warn!(
                            "held run batch {} could not park its answer: {error}",
                            held.record.id
                        );
                        if held.record.condition.holds_branch() {
                            cairn_core::internal::orchestrator::base_advance::on_branch_hold_released(
                                &self.orch,
                                &held.record.job_id,
                            );
                        }
                        self.finish(ended(AnswerOutcome::Held), answer.envelope)
                    }
                }
            }
            Ok(Ok(Ok(HeldDelivery::Gone))) if handed_off => {
                // WHY: the item's own wait owns the record; settling it here would claim the marker answered
                // the call.
                self.finish(AnswerOutcome::Parked, answer.envelope)
            }
            Ok(Ok(Ok(HeldDelivery::Gone))) => {
                // WHY: a withdrawn permission hands the record back, so it is settled once released;
                // otherwise a restart finds it pending.
                let orch = self.orch.clone();
                cairn_common::task::spawn(async move {
                    durable_suspend::await_inner_wait_release(&held.db, &held.record).await;
                    let _ =
                        durable_suspend::deliver_held_inline(&orch, &held.db, &held.record).await;
                });
                self.finish(AnswerOutcome::Held, answer.envelope)
            }
            Ok(Ok(Err(error))) => {
                log::warn!(
                    "held run batch {} could not record its inline answer: {error}",
                    held.record.id
                );
                retry_held_delivery(&self.orch, held);
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Ok(Err(error)) => {
                log::warn!(
                    "held run batch {} could not record its inline answer: its task failed ({error})",
                    held.record.id
                );
                retry_held_delivery(&self.orch, held);
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Err(_) => {
                log::warn!(
                    "held run batch {} was still recording its inline answer at its answer deadline; it lands when the write does",
                    held.record.id
                );
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
        }
    }

    pub(super) async fn park(&mut self, request: &McpCallbackRequest) -> String {
        let started = std::time::Instant::now();
        match self.control.facts().background {
            Background::Never => {}
            Background::PastWindow => return self.detach(UNDECLARED_PAST_WINDOW).await,
            Background::Now => {
                let reason = background_reason(&self.control);
                return self.detach(reason).await;
            }
        }
        if self.control.nested.get() == Some(&NestedAnswer::InlineChild) {
            return self.detach(INLINE_CHILD_DETACHED).await;
        }
        if !self.control.facts().may_park {
            return self
                .cannot_park("its batch runs on the host and cannot suspend")
                .await;
        }
        if self.never_parks {
            let reason = unresumable_reason(&self.control, &self.request);
            return self.cannot_park(reason).await;
        }
        let admit_by = self.give_up();
        let parked = match self.held.take() {
            Some(held) => match tokio::time::timeout_at(
                admit_by,
                cairn_core::internal::runs::durable_suspend::convert_hold_to_park(
                    &self.orch,
                    &held.db,
                    &held.record,
                ),
            )
            .await
            {
                Ok(Ok(handoff)) => Ok((held.record, held.db, handoff)),
                _ => Err("its held record was settled by something else first"),
            },
            None => match tokio::time::timeout_at(
                admit_by,
                establish_durable_record(
                    &self.orch,
                    request,
                    &self.control,
                    Durable::Park,
                    admit_by,
                    None,
                ),
            )
            .await
            {
                Ok(Ok((record, db, Some(handoff)))) => Ok((record, db, handoff)),
                Ok(Ok((_, _, None))) => Err("its durable record could not be written"),
                Ok(Err(reason)) => Err(reason),
                Err(_) => Err("the project store was busy past its answer deadline"),
            },
        };
        answer_timeline::record_phase("suspend", started.elapsed());
        match parked {
            Ok((record, db, handoff)) => {
                let rx = self
                    .rx
                    .take()
                    .expect("an unanswered call holds its receiver");
                spawn_parked_resolver(
                    &self.orch,
                    self.control.clone(),
                    record,
                    db,
                    handoff,
                    ParkedAnswer::Pending(rx),
                );
                self.finish(
                    AnswerOutcome::Parked,
                    run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_string(), Vec::new()),
                )
            }
            Err(reason) => self.cannot_park(reason).await,
        }
    }

    fn give_up(&self) -> tokio::time::Instant {
        (self.deadlines.answer - CANCEL_MARGIN).max(tokio::time::Instant::now())
    }

    async fn cannot_park(&mut self, reason: &str) -> String {
        let facts = self.control.facts();
        if !facts.may_park || facts.host {
            return self.answer_capped(reason).await;
        }
        let give_up = self.give_up();
        match self.wait_steerable(give_up).await {
            Ok(Some(answer)) => return self.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
        self.detach(reason).await
    }

    pub(super) async fn detach_for_message(&mut self) -> Option<String> {
        use cairn_core::internal::runs::durable_suspend::{
            STEERED_WHILE_RUNNING, TURN_ENDED_WHILE_RUNNING,
        };
        let cause = self.control.steered_by()?;
        self.rx.as_ref()?;
        let reason = match &cause {
            SetAside::Message(_) => STEERED_WHILE_RUNNING,
            SetAside::TurnEnded => TURN_ENDED_WHILE_RUNNING,
            SetAside::Notice => unreachable!("{UNSTEERED_FOR_NOTICE}"),
        };
        let record = match self.detached.take() {
            Some(record) => record,
            None => {
                let by = self
                    .deadlines
                    .answer
                    .checked_sub(DETACH_RECORD_RESERVE)
                    .unwrap_or(self.deadlines.answer);
                match tokio::time::timeout_at(
                    by,
                    record_detached(&self.orch, &self.request, &self.control, reason),
                )
                .await
                {
                    Ok(Ok(record)) => record,
                    Ok(Err(error)) => {
                        log::warn!(
                            "run batch {} keeps its call for {}: it could not be recorded as detached ({error})",
                            self.control.request_id,
                            cause.describe()
                        );
                        return None;
                    }
                    Err(_) => {
                        log::warn!(
                            "run batch {} keeps its call for {}: its detached record could not be written in time",
                            self.control.request_id,
                            cause.describe()
                        );
                        return None;
                    }
                }
            }
        };
        if let Err(error) =
            detached::detach_inline(&self.orch, &record.db, &self.control.request_id, reason).await
        {
            log::warn!("could not record run batch steering: {error}");
        }
        if let Some(held) = self.held.take() {
            release_steered_hold(&self.orch, held).await;
        }
        log::info!(
            "run batch {} answered its call early for {}; it keeps running detached",
            self.control.request_id,
            cause.describe()
        );
        let handle = self.control.handle();
        let text = match (&cause, self.control.unplaced()) {
            (SetAside::Message(message), Some(waiting)) => {
                detached::steered_unplaced_answer_text(&handle, &message.from, &waiting)
            }
            (SetAside::Message(message), None) => {
                detached::steered_answer_text(&handle, &message.from)
            }
            (SetAside::TurnEnded, _) => detached::turn_ended_answer_text(&handle),
            (SetAside::Notice, _) => unreachable!("{UNSTEERED_FOR_NOTICE}"),
        };
        let rx = self
            .rx
            .take()
            .expect("an unanswered call holds its receiver");
        let reply = self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new()));
        // WHY: a turn end may already have answered this call, so the result wakes the job only after
        // `settle_late_set_aside`.
        if let (SetAside::TurnEnded, Some(run_id), Some(turn_id)) =
            (&cause, self.request.run_id.clone(), self.turn_id.clone())
        {
            cairn_core::internal::orchestrator::lifecycle::settle_late_set_aside(
                &self.orch,
                &run_id,
                &turn_id,
                self.request
                    .tool_use_id
                    .clone()
                    .map(|id| (id, self.control.request_id.clone())),
            )
            .await;
        }
        spawn_detached_resolver(&self.orch, self.control.clone(), record, rx);
        Some(reply)
    }

    pub(super) async fn detach(&mut self, reason: &str) -> String {
        let record = match self.detached.take() {
            Some(record) => Ok(record),
            None => {
                let by = self
                    .deadlines
                    .answer
                    .checked_sub(DETACH_RECORD_RESERVE)
                    .unwrap_or(self.deadlines.answer);
                match tokio::time::timeout_at(
                    by,
                    record_detached(&self.orch, &self.request, &self.control, reason),
                )
                .await
                {
                    Ok(recorded) => recorded,
                    Err(_) => Err("its record could not be written in time".into()),
                }
            }
        };
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                log::warn!(
                    "run batch {} cannot be parked ({reason}) or detached ({error}); cancelling it so its call answers in time",
                    self.control.request_id
                );
                return self.cancel_in_time(reason).await;
            }
        };
        if let Err(error) =
            detached::detach_inline(&self.orch, &record.db, &self.control.request_id, reason).await
        {
            log::warn!("could not record run batch transport handoff: {error}");
        }
        let backgrounded = self.control.facts().background != Background::Never;
        let text = match self.control.unplaced() {
            _ if backgrounded => {
                log::info!(
                    "run batch {} goes to the background ({reason})",
                    self.control.request_id
                );
                detached::background_answer_text(&self.control.handle(), reason)
            }
            Some(waiting) => {
                log::info!(
                    "run batch {} cannot be parked ({reason}); it is detached unplaced, {waiting}",
                    self.control.request_id
                );
                detached::detach_answer_parked_text(&self.control.handle(), reason, &waiting)
            }
            None => {
                log::info!(
                    "run batch {} cannot be parked ({reason}); it keeps running detached",
                    self.control.request_id
                );
                detached::detach_answer_text(&self.control.handle(), reason)
            }
        };
        let rx = self
            .rx
            .take()
            .expect("an unanswered call holds its receiver");
        spawn_detached_resolver(&self.orch, self.control.clone(), record, rx);
        self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new()))
    }

    async fn answer_capped(&mut self, reason: &str) -> String {
        if self.control.facts().host {
            self.control.interrupt(Interruption::Capped {
                limit: self.deadlines.grace_window,
                name: "host-item cap",
                why: UNPARKED_HOST_BATCH_WHY,
            });
        }
        let give_up = self.give_up();
        match self.wait_steerable(give_up).await {
            Ok(Some(answer)) => return self.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
        self.cancel_in_time(reason).await
    }

    pub async fn cancel_in_time(&mut self, reason: &str) -> String {
        if self.control.abandon(&self.orch) {
            let failure = RunFailure::Cancelled(Some(format!(
                "Cairn could not park this call ({reason}) or record it to finish on its own, so it cancelled the batch; nothing from it was committed. Lifecycle: `{}`.",
                self.control.handle(),
            )));
            return self.finish(AnswerOutcome::Cancelled, failure.envelope());
        }
        if let Some(answer) = self.wait_until(self.deadlines.answer).await {
            return self.answer(answer).await;
        }
        let left = if self.control.commits {
            "so it may have committed; read `cairn:@/vcs/log?limit=5` before re-running"
        } else {
            "but it had no commit_msg, so it committed nothing"
        };
        let failure = RunFailure::Cancelled(Some(format!(
            "Cairn could not park this call ({reason}), and the batch was already publishing its result when the call had to answer, {left}. Lifecycle: `{}`.",
            self.control.handle(),
        )));
        self.finish(AnswerOutcome::Cancelled, failure.envelope())
    }
}

const DETACH_RECORD_RESERVE: std::time::Duration = std::time::Duration::from_millis(500);

impl Drop for CallAnswer {
    fn drop(&mut self) {
        self.orch.steerable_calls().close(&self.control.request_id);
        if self.answered || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let stage = self.control.progress(&self.orch.fleet).stage();
        self.control
            .ledger
            .end(ledger::End::Dropped, Some(stage), None);
        let (held, arming) = (self.held.take(), self.arming.take());
        if held.is_some() || arming.is_some() {
            let (orch, control, rx, request) = (
                self.orch.clone(),
                self.control.clone(),
                self.rx.take(),
                self.request.clone(),
            );
            cairn_common::task::spawn(async move {
                let held = match (held, arming) {
                    (Some(held), _) => Some(held),
                    (None, Some(arming)) => match arming.settle().await {
                        Some(Ok(Ok((record, db, _)))) => Some(HeldCall { record, db }),
                        _ => None,
                    },
                    (None, None) => None,
                };
                match held {
                    Some(held) => park_dropped_hold(&orch, control, held, rx).await,
                    None if control.facts().host => {
                        control.interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()))
                    }
                    None => detach_dropped_call(orch, control, request, None, rx).await,
                }
            });
        } else if self.control.facts().host
            && self.control.nested.get() != Some(&NestedAnswer::InlineChild)
        {
            self.control
                .interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()));
        } else {
            cairn_common::task::spawn(detach_dropped_call(
                self.orch.clone(),
                self.control.clone(),
                self.request.clone(),
                self.detached.take(),
                self.rx.take(),
            ));
        }
    }
}
