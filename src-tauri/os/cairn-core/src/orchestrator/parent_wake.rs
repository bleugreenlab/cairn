use cairn_attention::runtime::{DeliveryOutcome, DeliveryRequest};

use crate::orchestrator::{attention_push, Orchestrator};
use cairn_core_base::storage::{run_db_blocking, LocalDb};

pub fn load_parent_job(db: &LocalDb, child_issue_id: &str) -> Result<Option<String>, String> {
    let child_issue_id = child_issue_id.to_string();
    run_db_blocking(move || async move {
        db.write(|conn| {
            let child_issue_id = child_issue_id.clone();
            Box::pin(async move {
                crate::orchestrator::wakes::coordinating_job_for_child(conn, &child_issue_id).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

#[doc(hidden)]
pub async fn queue_passive_parent_push(
    db: &LocalDb,
    child_issue_id: &str,
    content_ref: &str,
    key: &str,
    fingerprint: &str,
) -> Result<bool, String> {
    let Some(parent_job_id) = load_parent_job(db, child_issue_id)? else {
        return Ok(false);
    };
    if crate::threads::is_dormant_thread_session(db, &parent_job_id).await {
        return Ok(false);
    }
    let latest = attention_push::latest_push_fingerprint(db, &parent_job_id, key)
        .await
        .map_err(|error| error.to_string())?;
    if latest.as_ref().and_then(|value| value.as_deref()) == Some(fingerprint) {
        return Ok(false);
    }
    attention_push::push_with_fingerprint(
        db,
        &parent_job_id,
        content_ref,
        attention_push::Wake::Passive,
        attention_push::Boundary::Event,
        key,
        Some(fingerprint),
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(true)
}

#[doc(hidden)]
pub async fn deliver_direct(orch: &Orchestrator, request: DeliveryRequest<'_>) -> DeliveryOutcome {
    let job_id = request.job_id;
    let short = &job_id[..job_id.len().min(8)];
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    if crate::threads::is_dormant_thread_session(&owning, job_id).await {
        log::debug!("skipped attention for job {short}: its thread is closed");
        return DeliveryOutcome::Refused("its thread is closed".to_string());
    }
    let mut run = match crate::messages::delivery::latest_run_for_job_async(&owning, job_id).await {
        Ok(run) => run,
        Err(error) => return DeliveryOutcome::Failed(error),
    };
    let mut nudges = true;
    let mut carrier = request.message_id;
    let receipts = request.receipts.to_vec();
    if run.is_none() && !request.request_settlement {
        if request.urgency == crate::messages::queued::DeliveryUrgency::Passive {
            return DeliveryOutcome::Refused(
                "it has never run, so no next run exists for a passive line to ride along with"
                    .to_string(),
            );
        }
        let carried = request.operator_message_id.or(request.input_message_id);
        let custody = crate::execution::jobs::MessageCustody::default();
        let resume = crate::execution::jobs::ResumeContext {
            goal_reactivation: request
                .operator_message_id
                .map(crate::execution::jobs::GoalReactivation::operator_message),
            carried_thread_message_id: carried.map(str::to_owned),
            reporter_uri: request.reporter_uri.map(str::to_owned),
            message_custody: custody.clone(),
            ..Default::default()
        };
        let verified = match request.operator_message_id {
            Some(id) => cairn_db::operator_deliveries::message_names_operator(&owning, id)
                .await
                .unwrap_or_else(|error| {
                    log::warn!("could not read who wrote message {id}: {error}");
                    false
                }),
            None => false,
        };
        let message = if verified {
            crate::execution::jobs::ResumeMessage::operator(request.message)
        } else if request.sender.is_some() || carried.is_some() {
            crate::execution::jobs::ResumeMessage::peer(request.message)
        } else {
            crate::execution::jobs::ResumeMessage::cairn(request.message)
        };
        let address = crate::messages::delivery::node_uri_for_job(&owning, job_id).await;
        let message = match request.sender.and_then(|sender| {
            cairn_attention::message_render::operator_transport_hint(sender, address.as_deref())
        }) {
            Some(hint) => message.framed(format!("({hint})")),
            None => message,
        };
        match crate::execution::jobs::continue_job_impl(
            request.cause,
            orch,
            job_id,
            Some(message),
            None,
            Some(resume),
        ) {
            Ok(_) => {
                log::info!("launched job {short} for an attention delivery");
                if !receipts.is_empty() {
                    if let Err(error) = cairn_attention::wakes::settle_receipts(
                        &orch.db.local,
                        &receipts,
                        job_id,
                        None,
                        None,
                    )
                    .await
                    {
                        log::warn!("settling receipts for launched job {short}: {error}");
                    }
                }
                return DeliveryOutcome::Launched {
                    job_id: job_id.to_string(),
                };
            }
            Err(error) => {
                let failure = format!("could not launch job {short}: {error}");
                // WHY: a sender with receipts retries a failed delivery itself, and a hold or the
                // transcript already keeps these words; storing them again would deliver them twice.
                if !receipts.is_empty() || custody.is_taken() {
                    return DeliveryOutcome::Failed(failure);
                }
                run = match crate::messages::delivery::latest_run_for_job_async(&owning, job_id)
                    .await
                {
                    Ok(run) => run,
                    Err(error) => return DeliveryOutcome::Failed(format!("{failure}; {error}")),
                };
                nudges = run.is_some();
                carrier = carrier.or(request.stored_message_id).or(carried);
                log::warn!("{failure}; its message waits for the next turn");
            }
        }
    }
    let message_id = carrier
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let settle_here = !receipts.is_empty() && std::sync::Arc::ptr_eq(&owning, &orch.db.local);
    let written = owning
        .write(|conn| {
            let (job, run, message_id, receipts) = (
                job_id.to_string(),
                run.clone(),
                message_id.clone(),
                receipts.clone(),
            );
            let sender = request.sender.unwrap_or("system").to_string();
            let content = request.message.to_string();
            let operator = request.operator_message_id.map(str::to_owned);
            let input = request.input_message_id.map(str::to_owned);
            let urgency = request.urgency;
            let reporter = request.reporter_uri.map(str::to_owned);
            Box::pin(async move {
                let (push_id, _) = cairn_attention::direct::settle_direct_for_job_conn(
                    conn,
                    &job,
                    run.as_deref(),
                    &sender,
                    &content,
                    urgency,
                    &message_id,
                    operator
                        .as_deref()
                        .map(cairn_attention::push::DirectTrigger::Operator)
                        .or(input
                            .as_deref()
                            .map(cairn_attention::push::DirectTrigger::Input))
                        .or(reporter
                            .as_deref()
                            .map(cairn_attention::push::DirectTrigger::Reporter)),
                    request.cause,
                )
                .await?;
                if settle_here {
                    cairn_attention::wakes::settle_receipts_conn(
                        conn,
                        &receipts,
                        &job,
                        Some(&message_id),
                        Some(&push_id),
                    )
                    .await?;
                }
                Ok(push_id)
            })
        })
        .await;
    let push_id = match written {
        Ok(push_id) => push_id,
        Err(error) => {
            return DeliveryOutcome::Failed(format!(
                "could not persist the direct for job {short}: {error}"
            ))
        }
    };
    if !settle_here && !receipts.is_empty() {
        if let Err(error) = cairn_attention::wakes::settle_receipts(
            &orch.db.local,
            &receipts,
            job_id,
            Some(&message_id),
            Some(&push_id),
        )
        .await
        {
            log::warn!("settling receipts of direct {message_id} for job {short}: {error}");
        }
    }
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "messages", "action": "insert"}),
    );
    orch.notifier.emit_change("attention_pushes");
    if nudges {
        match crate::messages::delivery::nudge_job_for_urgency(orch, job_id, request.urgency) {
            Ok(_) => log::info!(
                "queued attention direct {message_id} for job {short} with {} urgency",
                request.urgency.as_str()
            ),
            Err(error) => log::warn!("failed to nudge job {short} for attention: {error}"),
        }
    }
    DeliveryOutcome::Persisted {
        message_id,
        job_id: job_id.to_string(),
    }
}

#[doc(hidden)]
pub async fn deliver_system_notice(
    orch: &Orchestrator,
    job_id: &str,
    message_id: &str,
    message: &str,
) -> Result<(), String> {
    use crate::models::DeliveryUrgency;

    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    db.write(|conn| {
        let (job, id, message) = (job_id.to_owned(), message_id.to_owned(), message.to_owned());
        Box::pin(async move {
            cairn_attention::direct::settle_direct_for_job_conn(
                conn,
                &job,
                None,
                "system",
                &message,
                DeliveryUrgency::Queue,
                &id,
                None,
                cairn_domain::WakeCause::System,
            )
            .await
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    orch.notifier.emit_change("messages");
    orch.notifier.emit_change("attention_pushes");
    let orch = orch.clone();
    let job_id = job_id.to_owned();
    tokio::task::spawn_blocking(move || {
        if let Err(error) =
            crate::messages::delivery::nudge_job_for_urgency(&orch, &job_id, DeliveryUrgency::Queue)
        {
            log::warn!("System notice for {job_id} could not nudge its recipient: {error}");
        }
    });
    Ok(())
}
