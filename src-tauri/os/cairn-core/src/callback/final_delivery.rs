use super::delivery::{current_delivery, ReplyOwner};
use super::dispatch_types::ReminderBudget;
use super::pictures::Pictures;
use super::reminders::{augment_with_poll_nudge, augment_with_queued_dms};
use super::types::McpCallbackRequest;

pub struct FinalDelivery {
    limit: usize,
    reserved: usize,
    request: McpCallbackRequest,
    reminders: tokio::sync::Mutex<Option<Vec<String>>>,
    // WHY: never take `reminders` while holding this; a claim locks them in the opposite order.
    pictures: tokio::sync::Mutex<Pictures>,
    framing: std::sync::atomic::AtomicUsize,
}

tokio::task_local! {
    static FINAL_DELIVERY: std::sync::Arc<FinalDelivery>;
}

impl FinalDelivery {
    pub fn limit(&self) -> usize {
        self.limit
    }

    pub async fn scope<T>(
        self: &std::sync::Arc<Self>,
        work: impl std::future::Future<Output = T>,
    ) -> T {
        FINAL_DELIVERY
            .scope(std::sync::Arc::clone(self), work)
            .await
    }

    pub fn new(limit: usize, request: McpCallbackRequest) -> Self {
        Self {
            limit,
            reserved: 0,
            request,
            reminders: tokio::sync::Mutex::new(None),
            pictures: tokio::sync::Mutex::new(Pictures::default()),
            framing: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub fn reserving(mut self, bytes: usize) -> Self {
        self.reserved = bytes;
        self
    }

    pub async fn claim(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        structure_bytes: usize,
        beside_tool_images: bool,
    ) -> usize {
        use std::sync::atomic::Ordering;
        let mut slot = self.reminders.lock().await;
        let answered_elsewhere = current_delivery()
            .is_some_and(|delivery| delivery.reply_owner() != ReplyOwner::Pending);
        if slot.is_none() && answered_elsewhere {
            *slot = Some(Vec::new());
        }
        if slot.is_none() {
            let mut budget = ReminderBudget {
                available: self
                    .limit
                    .saturating_sub(self.reserved)
                    .saturating_sub(structure_bytes),
                limit: self.limit,
                inline_ceiling: self.limit,
            };
            let mut reminders = Vec::new();
            augment_with_queued_dms(
                orch,
                &self.request,
                &mut reminders,
                &mut budget,
                &mut *self.pictures.lock().await,
                beside_tool_images,
            )
            .await;
            let mut nudges = Vec::new();
            augment_with_poll_nudge(orch, &self.request, &mut nudges).await;
            for nudge in nudges {
                let bytes = cairn_common::delivery::framed_reminder_bytes(&nudge);
                if bytes > budget.available {
                    break;
                }
                budget.available -= bytes;
                reminders.push(nudge);
            }
            self.framing.store(
                self.reserved + cairn_common::delivery::reminder_framing_bytes(&reminders),
                Ordering::Release,
            );
            *slot = Some(reminders);
        }
        self.framing.load(Ordering::Acquire)
    }

    pub async fn take_reminders(&self) -> (Vec<String>, Vec<cairn_common::read::ImageBlock>) {
        let reminders = self.reminders.lock().await.take().unwrap_or_default();
        (reminders, self.pictures.lock().await.take_delivered())
    }

    async fn tool_image_room(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        run_id: &str,
    ) -> Option<cairn_image_shape::Limits> {
        let claimed = self.reminders.lock().await;
        let mut pictures = self.pictures.lock().await;
        pictures.room(orch, run_id)?;
        if claimed.is_none() {
            if let Some(job_id) =
                crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
            {
                pictures.prepare(orch, run_id, &job_id, true).await;
            }
        }
        pictures.room(orch, run_id)
    }
}

pub async fn tool_image_room(
    orch: &crate::orchestrator::Orchestrator,
    request: &McpCallbackRequest,
) -> Option<cairn_image_shape::Limits> {
    let run_id = request
        .run_id
        .as_deref()
        .filter(|_| request.is_model_facing())?;
    match FINAL_DELIVERY.try_with(std::sync::Arc::clone) {
        Ok(slot) => slot.tool_image_room(orch, run_id).await,
        Err(_) => crate::backends::tool_result_image_limits_for_run(orch, Some(run_id)),
    }
}

pub async fn spend_tool_images(bytes: usize, images: usize) {
    if let Ok(slot) = FINAL_DELIVERY.try_with(std::sync::Arc::clone) {
        slot.pictures.lock().await.spend(bytes, images);
    }
}

pub async fn claim_final_reminders(
    orch: &crate::orchestrator::Orchestrator,
    structure_bytes: usize,
    beside_tool_images: bool,
) -> usize {
    let Ok(slot) = FINAL_DELIVERY.try_with(std::sync::Arc::clone) else {
        return 0;
    };
    slot.claim(orch, structure_bytes, beside_tool_images).await
}

pub(crate) fn claimed_final_framing() -> usize {
    FINAL_DELIVERY
        .try_with(|slot| slot.framing.load(std::sync::atomic::Ordering::Acquire))
        .unwrap_or(0)
}
