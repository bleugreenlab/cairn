use cairn_attention::push::Wake;
use cairn_attention::runtime::{DeliveryOutcome, DeliveryRequest};
use cairn_attention::wakes::rebuild::REBUILD_WAKE_KEY_PREFIX;
use cairn_attention::wakes::{
    receipt_state, Admission, Coverage, DeferUntil, Reason, Receipt, StableRecipient,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::DeliveryUrgency;
use cairn_core::routes::HELD_HORIZON_MS;
use cairn_core_base::storage::FactWake;

use super::render::wake_message;

fn is_project_notice_receipt(receipt: &Receipt) -> bool {
    receipt
        .fact_key
        .strip_prefix("fact_log:")
        .and_then(|rest| rest.strip_prefix(cairn_attention::message_render::PROJECT_NOTICE))
        .is_some_and(|rest| rest.starts_with(':'))
}

pub async fn flush_due_wakes(orch: &Orchestrator, due_by_ms: i64) -> Result<usize, String> {
    flush_due_wakes_with(orch, due_by_ms, &|recipient, project_id| {
        wake_deferral(orch, recipient, project_id)
    })
    .await
}

pub(crate) type DeferralFn<'a> =
    dyn Fn(&StableRecipient, Option<&str>) -> Option<DeferUntil> + Send + Sync + 'a;

pub async fn flush_due_wakes_with(
    orch: &Orchestrator,
    due_by_ms: i64,
    deferral: &DeferralFn<'_>,
) -> Result<usize, String> {
    let mut flushed = 0;
    let mut seen = std::collections::HashSet::new();
    while let Some(wake) = cairn_core_base::storage::claim_due_fact_wake(
        &orch.db.local,
        due_by_ms,
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?
    {
        if !seen.insert(wake.id) {
            cairn_core_base::storage::requeue_fact_wake(
                &orch.db.local,
                wake.id,
                chrono::Utc::now()
                    .timestamp_millis()
                    .saturating_add(WAKE_RETRY_MS),
            )
            .await
            .map_err(|error| error.to_string())?;
            break;
        }
        flushed += 1;
        match deliver_wake(orch, &wake, deferral).await {
            WakeSettlement::Finished { action, job_id } => {
                cairn_core_base::storage::finish_fact_wake(
                    &orch.db.local,
                    wake.id,
                    &action,
                    job_id.as_deref(),
                )
                .await
                .map_err(|error| error.to_string())?
            }
            WakeSettlement::Requeued { at_ms } => cairn_core_base::storage::requeue_fact_wake(
                &orch.db.local,
                wake.id,
                at_ms.max(due_by_ms.saturating_add(1)),
            )
            .await
            .map_err(|error| error.to_string())?,
        }
    }
    Ok(flushed)
}

const WAKE_RETRY_MS: i64 = 30_000;

fn waits_out_refusal(receipt: &Receipt) -> bool {
    receipt.fact_key.starts_with(REBUILD_WAKE_KEY_PREFIX)
}

async fn refuse(
    db: &cairn_core_base::storage::LocalDb,
    receipts: &[Receipt],
    why: &str,
    reversible: bool,
    job_id: Option<String>,
) -> WakeSettlement {
    let now = chrono::Utc::now().timestamp_millis();
    let (held, dropped): (Vec<&Receipt>, Vec<&Receipt>) = receipts
        .iter()
        .partition(|receipt| reversible && waits_out_refusal(receipt));
    let (held, expired): (Vec<&Receipt>, Vec<&Receipt>) = held
        .into_iter()
        .partition(|receipt| now.saturating_sub(receipt.created_at) < HELD_HORIZON_MS);
    let ids = |receipts: &[&Receipt]| -> Vec<String> {
        receipts.iter().map(|receipt| receipt.id.clone()).collect()
    };
    let _ = cairn_attention::wakes::close_receipts(db, &ids(&dropped), receipt_state::DROPPED, why)
        .await;
    if !expired.is_empty() {
        let expired = ids(&expired);
        let _ = cairn_attention::wakes::unbind_receipts(db, &expired).await;
        let reason = format!(
            "held {} days and never deliverable ({why}); dropped",
            HELD_HORIZON_MS / (24 * 60 * 60_000)
        );
        let _ =
            cairn_attention::wakes::close_receipts(db, &expired, receipt_state::DROPPED, &reason)
                .await;
    }
    if held.is_empty() {
        return finished("dropped", job_id);
    }
    let horizon = held
        .iter()
        .map(|receipt| receipt.created_at.saturating_add(HELD_HORIZON_MS))
        .min()
        .unwrap_or(now);
    let held = ids(&held);
    let _ = cairn_attention::wakes::unbind_receipts(db, &held).await;
    let _ = cairn_attention::wakes::note_receipt_refusal(db, &held, why).await;
    WakeSettlement::Requeued { at_ms: horizon }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum WakeSettlement {
    Finished {
        action: String,
        job_id: Option<String>,
    },
    Requeued {
        at_ms: i64,
    },
}

fn finished(action: &str, job_id: Option<String>) -> WakeSettlement {
    WakeSettlement::Finished {
        action: action.to_string(),
        job_id,
    }
}

fn urgency_for(level: Wake) -> DeliveryUrgency {
    match level {
        Wake::Passive => DeliveryUrgency::Passive,
        Wake::Wake => DeliveryUrgency::Queue,
        Wake::Interrupt => DeliveryUrgency::Interrupt,
    }
}

async fn deliver_wake(
    orch: &Orchestrator,
    wake: &FactWake,
    deferral: &DeferralFn<'_>,
) -> WakeSettlement {
    let now = chrono::Utc::now().timestamp_millis();
    let retry = WakeSettlement::Requeued {
        at_ms: now.saturating_add(WAKE_RETRY_MS),
    };
    let db = &orch.db.local;
    let Some(recipient) = StableRecipient::parse(&wake.recipient_key) else {
        return finished("failed: unknown recipient", None);
    };
    let receipts = match cairn_attention::wakes::receipts_for_wake(db, wake.id).await {
        Ok(receipts) => receipts,
        Err(error) => {
            log::warn!("wake {}: could not read its receipts: {error}", wake.id);
            return retry;
        }
    };
    if receipts.is_empty() {
        return finished("delivered", wake.job_id.clone());
    }

    if let Some(message_id) = receipts
        .iter()
        .find(|receipt| receipt.state == receipt_state::DELIVERING)
        .and_then(|receipt| receipt.message_id.clone())
    {
        let bound: Vec<_> = receipts
            .iter()
            .filter(|receipt| receipt.message_id.as_deref() == Some(message_id.as_str()))
            .cloned()
            .collect();
        let level = bound
            .iter()
            .map(|receipt| receipt.level)
            .max()
            .unwrap_or(Wake::Passive);
        return send_wake(orch, wake, &recipient, &bound, level, &message_id, false).await;
    }

    let mut owed = Vec::new();
    for receipt in receipts {
        let reasons = {
            let (recipient, reasons) = (recipient.clone(), receipt.reasons.clone());
            db.read(move |conn| {
                let (recipient, reasons) = (recipient.clone(), reasons.clone());
                Box::pin(async move {
                    cairn_attention::wakes::revalidate_reasons_conn(conn, &recipient, reasons).await
                })
            })
            .await
        };
        let reasons = match reasons {
            Ok(reasons) => reasons,
            Err(error) => {
                log::warn!("wake {}: could not re-validate a receipt: {error}", wake.id);
                return retry;
            }
        };
        let reasons = if is_project_notice_receipt(&receipt) {
            reasons
                .into_iter()
                .filter(|reached| reached.reason == Reason::Project)
                .collect()
        } else {
            reasons
        };
        if reasons.is_empty() {
            let _ = cairn_attention::wakes::close_receipts(
                db,
                std::slice::from_ref(&receipt.id),
                receipt_state::WITHDRAWN,
                "every reason it was owed for is gone",
            )
            .await;
            continue;
        }
        let level = reasons
            .iter()
            .map(|reached| reached.level)
            .max()
            .unwrap_or(Wake::Passive);
        if level != receipt.level || reasons != receipt.reasons {
            let _ = cairn_attention::wakes::relevel_receipt(db, &receipt.id, level, &reasons).await;
        }
        owed.push(cairn_attention::wakes::Receipt {
            level,
            reasons,
            ..receipt
        });
    }
    if owed.is_empty() {
        return finished("withdrawn", None);
    }
    let mut uncovered = Vec::with_capacity(owed.len());
    for receipt in owed {
        match cairn_attention::wakes::receipt_coverage(db, &receipt).await {
            Ok(Coverage::Owed) => uncovered.push(receipt),
            Ok(Coverage::Covered(by)) => {
                let _ = cairn_attention::wakes::settle_covered_receipt(db, &receipt.id, &by).await;
            }
            Ok(Coverage::InFlight) => return retry,
            Err(error) => {
                log::warn!(
                    "wake {}: could not judge a receipt's coverage: {error}",
                    wake.id
                );
                return retry;
            }
        }
    }
    let owed = uncovered;
    if owed.is_empty() {
        return finished("delivered", wake.job_id.clone());
    }
    let ids: Vec<String> = owed.iter().map(|receipt| receipt.id.clone()).collect();
    let level = owed
        .iter()
        .map(|receipt| receipt.level)
        .max()
        .unwrap_or(Wake::Passive);

    let job_id = match deliverable_job(orch, &recipient, level.wakes_idle()).await {
        Ok(Ok(job_id)) => job_id,
        Ok(Err(why)) => return refuse(db, &owed, why.describe(), why.is_reversible(), None).await,
        Err(error) => {
            let _ = cairn_attention::wakes::note_receipt_refusal(db, &ids, &error).await;
            return retry;
        }
    };
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .unwrap_or_else(|_| db.clone());
    match cairn_core::messages::delivery::delivery_refusal(&owning, &job_id).await {
        Ok(Some(refusal)) => {
            use cairn_core::messages::delivery::DeliveryRefusal;
            let reversible = !matches!(
                refusal,
                DeliveryRefusal::Superseded
                    | DeliveryRefusal::WorkflowRuntime
                    | DeliveryRefusal::BranchCarrier
            );
            return refuse(db, &owed, refusal.describe(), reversible, Some(job_id)).await;
        }
        Ok(None) => {}
        Err(error) => {
            let _ = cairn_attention::wakes::note_receipt_refusal(db, &ids, &error).await;
            return retry;
        }
    }
    if job_issue_is_resolved(&owning, &job_id).await {
        return refuse(db, &owed, "its issue is resolved", true, Some(job_id)).await;
    }

    let mut passive_now = false;
    if level.wakes_idle() {
        let decision = cairn_attention::wakes::admit_wake(
            now,
            [deferral(&recipient, wake.project_id.as_deref())],
        );
        if let Admission::Defer(defer) = decision {
            let busy = cairn_core::messages::delivery::head_turn_active(&owning, &job_id)
                .await
                .unwrap_or(false);
            if !busy {
                let _ = cairn_attention::wakes::note_receipt_refusal(
                    db,
                    &ids,
                    &format!("deferred: {}", defer.reason),
                )
                .await;
                return WakeSettlement::Requeued {
                    at_ms: cairn_attention::wakes::deferral_recheck_at(now, &defer),
                };
            }
            passive_now = true;
        }
    }
    let mut keys: Vec<&str> = owed
        .iter()
        .map(|receipt| receipt.fact_key.as_str())
        .collect();
    keys.sort_unstable();
    let message_id = cairn_attention::wakes::delivery_message_id(&recipient, &keys);
    if let Err(error) = cairn_attention::wakes::bind_receipts(db, &ids, &message_id).await {
        log::warn!("wake {}: could not bind its receipts: {error}", wake.id);
        return retry;
    }
    let bound: Vec<_> = owed
        .into_iter()
        .map(|receipt| cairn_attention::wakes::Receipt {
            state: receipt_state::DELIVERING.to_string(),
            message_id: Some(message_id.clone()),
            ..receipt
        })
        .collect();
    send_wake(
        orch,
        wake,
        &recipient,
        &bound,
        level,
        &message_id,
        passive_now,
    )
    .await
}

async fn send_wake(
    orch: &Orchestrator,
    wake: &FactWake,
    recipient: &StableRecipient,
    bound: &[cairn_attention::wakes::Receipt],
    level: Wake,
    message_id: &str,
    passive_now: bool,
) -> WakeSettlement {
    let db = &orch.db.local;
    let now = chrono::Utc::now().timestamp_millis();
    let ids: Vec<String> = bound.iter().map(|receipt| receipt.id.clone()).collect();
    let job_id = match deliverable_job(orch, recipient, level.wakes_idle()).await {
        Ok(Ok(job_id)) => job_id,
        Ok(Err(why)) => return refuse(db, bound, why.describe(), why.is_reversible(), None).await,
        Err(_) => {
            return WakeSettlement::Requeued {
                at_ms: now.saturating_add(WAKE_RETRY_MS),
            }
        }
    };
    let text = wake_message(orch, wake, bound).await;
    let urgency = if passive_now {
        DeliveryUrgency::Passive
    } else {
        urgency_for(level)
    };
    let mut request = DeliveryRequest::new(
        &job_id,
        &text.message,
        urgency,
        cairn_core::execution::jobs::WakeCause::System,
    );
    request.sender = text.sender.as_deref();
    request.message_id = Some(message_id);
    request.receipts = &ids;
    match cairn_core::internal::orchestrator::parent_wake::deliver_direct(orch, request).await {
        DeliveryOutcome::Persisted { job_id, .. } | DeliveryOutcome::Launched { job_id } => {
            let left = cairn_attention::wakes::receipts_for_wake(db, wake.id)
                .await
                .map(|receipts| !receipts.is_empty())
                .unwrap_or(false);
            if left {
                return WakeSettlement::Requeued { at_ms: now };
            }
            let action = if urgency == DeliveryUrgency::Passive {
                "suppressed"
            } else {
                "delivered"
            };
            finished(action, Some(job_id))
        }
        DeliveryOutcome::Refused(why) => refuse(db, bound, &why, false, Some(job_id)).await,
        DeliveryOutcome::Failed(why) => {
            log::warn!("wake {} to {}: {why}", wake.id, recipient.key());
            WakeSettlement::Requeued {
                at_ms: now.saturating_add(WAKE_RETRY_MS),
            }
        }
    }
}

async fn deliverable_job(
    orch: &Orchestrator,
    recipient: &StableRecipient,
    establish: bool,
) -> Result<Result<String, cairn_attention::wakes::Undeliverable>, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, recipient.id())
        .await
        .map_err(|error| error.to_string())?;
    let recipient = recipient.clone();
    db.write(move |conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            cairn_attention::wakes::deliverable_job_conn(
                std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
                conn,
                &recipient,
                establish,
            )
            .await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn job_issue_is_resolved(db: &cairn_core_base::storage::LocalDb, job_id: &str) -> bool {
    use cairn_attention::runtime::RecipientHost;
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            cairn_core::attention_host::CoreRecipients
                .job_issue_is_resolved(conn, &job_id)
                .await
        })
    })
    .await
    .unwrap_or(true)
}

pub(crate) fn wake_deferral(
    orch: &Orchestrator,
    _recipient: &StableRecipient,
    _project_id: Option<&str>,
) -> Option<DeferUntil> {
    let deadline_ms = orch
        .boot_at
        .saturating_mul(1000)
        .saturating_add(cairn_core::execution::jobs::BOOT_RAMP_HORIZON.as_millis() as i64);
    if !orch.startup_readiness.is_ready() {
        return Some(DeferUntil {
            deadline_ms,
            reason: "startup recovery has not finished".to_string(),
        });
    }
    if cairn_core::execution::jobs::boot_ramp_active(orch)
        && orch.private_lanes.spawn_window().is_full()
    {
        return Some(DeferUntil {
            deadline_ms,
            reason: "the boot ramp's spawn window is full".to_string(),
        });
    }
    None
}
