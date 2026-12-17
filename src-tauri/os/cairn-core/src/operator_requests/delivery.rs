//! Retry install-local intents into their owning database. Sink receipts use
//! the intent's stable ID, so commit-before-ack is safe across runner restarts.
use std::sync::Arc;

use cairn_common::requests::RequestOutbox;
use cairn_db::storage::requests;
use cairn_db::turso::params;
use cairn_uri::{parse_uri, CairnResource};
use serde_json::json;

use crate::agent_process::stream::{TranscriptEvent, TranscriptJson};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use crate::transcripts::stream_store::{insert_event_conn, EventInsert};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

static KICK: std::sync::LazyLock<tokio::sync::Notify> =
    std::sync::LazyLock::new(tokio::sync::Notify::new);

/// Deliver committed intents now instead of at the next interval tick. Called
/// after a commit that enqueued one, so a card's change event reaches it
/// within milliseconds of the write. A kick with no pass waiting is kept for
/// the next one.
pub(crate) fn kick() {
    KICK.notify_one();
}

/// Hosts call this once with the other process-lifetime workers. The immediate
/// first tick recovers committed intents even when no new request is filed;
/// the interval is the backstop for a commit nobody kicked.
pub(crate) fn spawn(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let mut passes = 0_u32;
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = KICK.notified() => {}
            }
            passes = (passes + 1) % 720;
            if passes == 1 {
                if let Err(error) =
                    requests::prune(&orch.db.local, chrono::Utc::now().timestamp()).await
                {
                    let error = super::scrub_text(error.to_string());
                    tracing::warn!(%error, "operator request bounded retention failed");
                }
            }
            if let Err(error) = drain_once(&orch).await {
                let error = super::scrub_text(error);
                tracing::warn!(%error, "operator request outbox sweep failed");
            }
        }
    });
}

pub(crate) async fn drain_once(orch: &Orchestrator) -> Result<usize, String> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    requests::wake_expired_chains(&orch.db.local, now_ms, now_ms / 1000)
        .await
        .map_err(|e| e.to_string())?;
    let intents = requests::pending_outbox(&orch.db.local, 256)
        .await
        .map_err(|e| e.to_string())?;
    let mut delivered = 0;
    for intent in intents {
        let now = chrono::Utc::now().timestamp();
        match deliver(orch, &intent).await {
            Ok(()) => {
                requests::acknowledge_outbox(&orch.db.local, &intent.id, now)
                    .await
                    .map_err(|e| e.to_string())?;
                delivered += 1;
            }
            Err(error) => {
                let error = super::scrub_text(error);
                requests::record_outbox_failure(&orch.db.local, &intent.id, &error, now)
                    .await
                    .map_err(|e| e.to_string())?;
                tracing::warn!(intent_id = %intent.id, %error, "operator request delivery retained for retry");
            }
        }
    }
    Ok(delivered)
}

async fn deliver(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
    match intent.kind.as_str() {
        "changed" => {
            // Every transition enqueues this per member in its own transaction,
            // so it is the one post-commit signal a waiting filer needs.
            super::wait::request_changed(&intent.request_id);
            // Requests belong to the install, not to one project's replica. An
            // unscoped frame invalidates every project's private-request badge.
            orch.services.emitter.emit(
                "db-change",
                json!({
                    "table": "requests", "action": "update", "requestId": intent.request_id,
                }),
            )?;
            orch.services.emitter.emit(
                "operator-request-changed",
                json!({
                    "requestId": intent.request_id,
                }),
            )?;
            crate::execution::gates::sweep::notify_gate_evidence_changed();
            Ok(())
        }
        requests::FACT_KIND_REQUEST_SETTLED => {
            let settlement: requests::RequestSettlement =
                serde_json::from_value(intent.payload.clone())
                    .map_err(|error| error.to_string())?;
            crate::orchestrator::wakes::route_request_settlement(orch, settlement).await
        }
        "wake" => deliver_wake(orch, intent).await,
        "reference" => match intent
            .payload
            .get("phase")
            .and_then(serde_json::Value::as_str)
        {
            Some("settled") => deliver_settled(orch, intent).await,
            Some("withdrawn") => deliver_withdrawal(orch, intent).await,
            Some("run_retained") => deliver_retained(orch, intent).await,
            _ => deliver_reference(orch, intent).await,
        },
        "dispatch" => {
            let event_id = payload_str(intent, "authorization_event_id")?;
            match requests::dispatch_disposition(&orch.db.local, event_id)
                .await
                .map_err(|e| e.to_string())?
            {
                requests::DispatchDisposition::Dispatch => {
                    super::dispatch_accepted(orch, event_id).await
                }
                requests::DispatchDisposition::Complete => Ok(()),
                requests::DispatchDisposition::Unresolved => Err(format!(
                    "request dispatch {event_id} remains claimed or unsettled; no physical retry"
                )),
            }
        }
        "chain" => {
            // A wake written before `then` became a list names no ordinal:
            // its parent's only chain.
            let ordinal = match intent.payload.get("ordinal") {
                None => 0,
                Some(ordinal) => ordinal
                    .as_u64()
                    .and_then(|ordinal| u32::try_from(ordinal).ok())
                    .ok_or("request outbox chain intent has a malformed ordinal")?,
            };
            super::chain::process(orch, payload_str(intent, "parent_attempt_id")?, ordinal).await
        }
        "thread_birth" => {
            // Delivered until acknowledged; every step is safe to repeat.
            super::create_thread::deliver_birth(orch, &intent.payload).await
        }
        other => Err(format!("unknown request outbox kind '{other}'")),
    }
}

fn payload_str<'a>(intent: &'a RequestOutbox, key: &str) -> Result<&'a str, String> {
    intent
        .payload
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("request intent {} lacks {key}", intent.id))
}

async fn thread_target(
    orch: &Orchestrator,
    project: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<(Arc<LocalDb>, String), String> {
    let db = orch.db.for_project(project).await;
    let id = cairn_core_base::threads::address::thread_id_by_home(&db, project, home)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("request destination thread is not readable")?;
    Ok((db, id))
}

async fn thread_run(db: &LocalDb, thread_id: &str) -> Result<(String, String), String> {
    let job_id = crate::threads::ensure_thread_session(db, thread_id).await?;
    let run_id = db
        .read({
            let job_id = job_id.clone();
            move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows=conn.query(
                    "SELECT id FROM runs WHERE job_id=?1 ORDER BY created_at DESC,id DESC LIMIT 1",
                    params![job_id.as_str()],
                ).await?;
                    rows.next().await?.map(|row| row.text(0)).transpose()
                })
            }
        })
        .await
        .map_err(|e| e.to_string())?
        .ok_or("request destination thread has not run yet")?;
    Ok((job_id, run_id))
}

fn wake_content(intent: &RequestOutbox) -> Result<String, String> {
    let mut lines = std::collections::BTreeSet::new();
    let requests = intent
        .payload
        .get("requests")
        .and_then(serde_json::Value::as_array)
        .ok_or("request wake requires request snapshots")?;
    for request in requests {
        let uri = request
            .get("request_uri")
            .and_then(serde_json::Value::as_str)
            .ok_or("wake request lacks URI")?;
        let Some(resource @ CairnResource::Request { .. }) = parse_uri(uri) else {
            return Err("wake request has invalid URI".into());
        };
        if resource.to_uri() != uri {
            return Err("wake request URI is not canonical".into());
        }
        let state: cairn_common::requests::RequestState = serde_json::from_value(
            request
                .get("state")
                .cloned()
                .ok_or("wake request lacks state")?,
        )
        .map_err(|e| e.to_string())?;
        lines.insert(format!("- {uri}: {}", state.as_str()));
    }
    if lines.is_empty() {
        return Err("request wake contains no request snapshots".into());
    }
    let origins = intent
        .payload
        .get("origin_uris")
        .and_then(serde_json::Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(serde_json::Value::as_str)
                .collect::<std::collections::BTreeSet<_>>()
        })
        .unwrap_or_default();
    let mut content = format!(
        "Operator requests changed:\n{}\nRead the requests for their decisions and reports.",
        lines.into_iter().collect::<Vec<_>>().join("\n")
    );
    if !origins.is_empty() {
        content.push_str(&format!(
            "\nRequester origins: {}",
            origins.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    Ok(super::scrub_text(content))
}

/// Each named request's outcome as a waiting call would have resumed with it,
/// so a filer that did not wait reads the same answer.
async fn outcomes(orch: &Orchestrator, intent: &RequestOutbox) -> Result<String, String> {
    let mut text = String::new();
    let ids = intent
        .payload
        .get("request_ids")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str);
    for id in ids {
        if let Some(request) = requests::get_request(&orch.db.local, id)
            .await
            .map_err(|e| e.to_string())?
        {
            text.push_str("\n\n");
            text.push_str(&super::wait::render_outcome(&request));
        }
    }
    Ok(super::scrub_text(text))
}

/// Whether the run that filed a contribution can still act on its outcome.
enum Filer {
    Live {
        db: Arc<LocalDb>,
        job_id: String,
        run_id: String,
    },
    /// Why it cannot: its node ended, or its issue is resolved.
    Gone(&'static str),
}

async fn filer(orch: &Orchestrator, run_id: &str) -> Result<Filer, String> {
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|e| e.to_string())?;
    let run = run_id.to_string();
    let row = db
        .read(move |conn| {
            let run = run.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        concat!(
                            "SELECT j.id, j.status, EXISTS(SELECT 1 FROM issues resolved_issue WHERE resolved_issue.id = j.issue_id AND ",
                            cairn_db::resolved_issue_sql!(),
                            ") FROM runs r JOIN jobs j ON j.id = r.job_id WHERE r.id = ?1"
                        ),
                        params![run.as_str()],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok((row.text(0)?, row.text(1)?, row.i64(2)? != 0)))
                    .transpose()
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    let Some((job_id, status, resolved)) = row else {
        return Ok(Filer::Gone("its run no longer exists"));
    };
    if resolved {
        return Ok(Filer::Gone("its issue is resolved"));
    }
    match status.as_str() {
        "complete" => return Ok(Filer::Gone("its node completed")),
        "failed" => return Ok(Filer::Gone("its node failed")),
        "cancelled" => return Ok(Filer::Gone("its node was cancelled")),
        _ => {}
    }
    // The outcome reaches the node's current session, not the filing one.
    let run_id = cairn_core_base::jobs::queries::latest_run_id_for_job(&db, &job_id)
        .await
        .unwrap_or_else(|| run_id.to_string());
    Ok(Filer::Live { db, job_id, run_id })
}

/// A notice to the live node of run `run_id`, queued for its next turn and
/// delivered at most once per `key`. Nothing is sent to a filer that is gone.
pub(crate) async fn notify_filer(
    orch: &Orchestrator,
    run_id: &str,
    key: &str,
    content: &str,
) -> Result<(), String> {
    match filer(orch, run_id).await? {
        Filer::Live { db, job_id, run_id } => {
            push_to_job(
                orch,
                &db,
                &job_id,
                &run_id,
                key,
                content,
                DeliveryUrgency::Queue,
            )
            .await
        }
        Filer::Gone(_) => Ok(()),
    }
}

/// One idempotent system direct to a job, keyed by the intent that carries
/// it. Every urgency but passive also nudges, and the nudge is retried even
/// when the receipt already exists: a previous process may have stopped
/// between its commit and its nudge.
async fn push_to_job(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    run_id: &str,
    intent_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
) -> Result<(), String> {
    let key = format!("operator-request:{intent_id}");
    let (job, run, content) = (job_id.to_string(), run_id.to_string(), content.to_string());
    db.write(move |conn| {
        let (job, run, content, key) = (job.clone(), run.clone(), content.clone(), key.clone());
        Box::pin(async move {
            crate::messages::delivery::insert_system_direct_push_once_conn(
                conn,
                &job,
                Some(run.as_str()),
                &content,
                urgency,
                &key,
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())?;
    orch.services
        .emitter
        .emit("db-change", json!({"table":"messages", "action":"insert"}))?;
    if urgency == DeliveryUrgency::Passive {
        return Ok(());
    }
    let (orch, job_id) = (orch.clone(), job_id.to_string());
    tokio::task::spawn_blocking(move || {
        crate::messages::delivery::nudge_job_for_urgency(&orch, &job_id, urgency).map(|_| ())
    })
    .await
    .map_err(|e| e.to_string())??;
    Ok(())
}

/// Delivers `content` to an owner: a thread's session, or a parentless issue's
/// channel. A passive notice rides along with the owner's next turn and
/// raises no issue attention; anything else wakes the thread or asks for the
/// issue's attention.
async fn notify_owner(
    orch: &Orchestrator,
    owner: &str,
    intent: &RequestOutbox,
    content: &str,
    urgency: DeliveryUrgency,
) -> Result<(), String> {
    let parsed = parse_uri(owner);
    if let Some((project, home)) = parsed.as_ref().and_then(cairn_uri::thread_root) {
        let (db, thread_id) = thread_target(orch, &project, &home).await?;
        let (job_id, run_id) = thread_run(&db, &thread_id).await?;
        return push_to_job(orch, &db, &job_id, &run_id, &intent.id, content, urgency).await;
    }
    match parsed {
        Some(CairnResource::Issue { project, .. }) => {
            let db = orch.db.for_project(&project).await;
            let attention = urgency != DeliveryUrgency::Passive;
            let issue_id = deliver_issue_notice(
                &db,
                owner,
                &intent.id,
                content,
                intent.created_at,
                attention,
            )
            .await
            .map_err(|e| e.to_string())?;
            let change = crate::notify::issue_db_change_for_id(&db, &issue_id, "update").await;
            orch.services.emitter.emit("db-change", change)?;
            orch.services
                .emitter
                .emit("db-change", json!({"table":"messages", "action":"insert"}))?;
            Ok(())
        }
        _ => Err(format!("request owner is not an issue or thread: {owner}")),
    }
}

fn gone_notice(home: &str, why: &str) -> String {
    format!(
        "Its filer {home} is gone ({why}), so the outcome comes to you: you are the only one left to act on it."
    )
}

/// A request's outcome to the run that filed it. A thread that filed its own
/// request is woken at the thread. A filer that is gone by delivery cannot act
/// on it: its owner's settlement line names it and carries the outcome, or,
/// when no line was written for this filer, its owner is woken here.
async fn deliver_wake(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
    let destination = intent
        .destination
        .as_deref()
        .ok_or("request wake lacks destination")?;
    let content = format!("{}{}", wake_content(intent)?, outcomes(orch, intent).await?);
    let parsed = parse_uri(destination);
    // A thread's own session, top-level or a child, is woken at the thread.
    if parsed.as_ref().and_then(cairn_uri::thread_root).is_some() {
        return notify_owner(orch, destination, intent, &content, DeliveryUrgency::Steer).await;
    }
    match parsed {
        // Filed before a request's outcome reached its filer: the issue was
        // the parentless owner.
        Some(CairnResource::Issue { .. }) => {
            notify_owner(orch, destination, intent, &content, DeliveryUrgency::Steer).await
        }
        _ => match filer(orch, payload_str(intent, "run_id")?).await? {
            Filer::Live { db, job_id, run_id } => {
                push_to_job(
                    orch,
                    &db,
                    &job_id,
                    &run_id,
                    &intent.id,
                    &content,
                    DeliveryUrgency::Steer,
                )
                .await
            }
            Filer::Gone(_) if intent.payload.get("owner_told") == Some(&json!(true)) => Ok(()),
            Filer::Gone(why) => {
                let owner = payload_str(intent, "owner_uri")?;
                let content = format!("{content}\n\n{}", gone_notice(destination, why));
                notify_owner(orch, owner, intent, &content, DeliveryUrgency::Steer).await
            }
        },
    }
}

/// The owner's line about a settled request its children filed: the request,
/// its filers and its outcome, passively, since the filers hold the outcome.
/// When a filer that still had the outcome coming is gone, the owner is the
/// only party left to act, so the line wakes it and carries the outcome.
async fn deliver_settled(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
    let owner = intent
        .destination
        .as_deref()
        .ok_or("request settlement line lacks destination")?;
    let snapshots = intent
        .payload
        .get("requests")
        .and_then(serde_json::Value::as_array)
        .filter(|snapshots| !snapshots.is_empty())
        .ok_or("request settlement line requires request snapshots")?;
    let filers = intent
        .payload
        .get("filers")
        .and_then(serde_json::Value::as_array)
        .filter(|filers| !filers.is_empty())
        .ok_or("request settlement line names no filer")?;
    let mut lines = Vec::new();
    for snapshot in snapshots {
        let text = |key: &str| {
            snapshot
                .get(key)
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| format!("request settlement snapshot lacks {key}"))
        };
        let mut line = format!(
            "- {} ({}): {}",
            text("request_uri")?,
            text("kind")?,
            text("state")?
        );
        if let Some(outcome) = snapshot.get("outcome").and_then(serde_json::Value::as_str) {
            line.push_str(&format!(", its last attempt {outcome}"));
        }
        lines.push(line);
    }
    let mut filed_by = Vec::new();
    let mut gone = Vec::new();
    for filer_json in filers {
        let home = filer_json
            .get("home")
            .and_then(serde_json::Value::as_str)
            .ok_or("request settlement filer lacks its home")?;
        let withdrew = filer_json.get("withdrew") == Some(&json!(true));
        filed_by.push(if withdrew {
            format!("{home} (which withdrew)")
        } else {
            home.to_string()
        });
        if withdrew {
            continue;
        }
        let run_id = filer_json
            .get("run_id")
            .and_then(serde_json::Value::as_str)
            .ok_or("request settlement filer lacks its run")?;
        if let Filer::Gone(why) = filer(orch, run_id).await? {
            gone.push(gone_notice(home, why));
        }
    }
    if intent.payload.get("withdrawn_by_owner") == Some(&json!(true)) {
        let content = format!(
            "Operator request withdrawn by you before it was sent, filed by {}:\n{}\nNothing ran.",
            filers
                .iter()
                .filter_map(|filer| filer.get("home").and_then(serde_json::Value::as_str))
                .collect::<Vec<_>>()
                .join(", "),
            lines.join("\n")
        );
        return notify_owner(
            orch,
            owner,
            intent,
            &super::scrub_text(content),
            DeliveryUrgency::Passive,
        )
        .await;
    }
    // A request its filing issue's resolution settled or outlived belongs to
    // the owner even when a reopen has made the filer look live again.
    let force_owner = intent.payload.get("force_owner") == Some(&json!(true));
    let mut content = format!(
        "Operator request settled, filed by {}:\n{}",
        filed_by.join(", "),
        lines.join("\n")
    );
    if gone.is_empty() && force_owner {
        content.push_str(
            "\nIts filing issue resolved before it finished, so the outcome comes to you.",
        );
    } else if gone.is_empty() {
        content.push_str(if filers.len() == 1 {
            "\nIts filer has the outcome; this is for your information."
        } else {
            "\nIts filers have the outcome; this is for your information."
        });
        return notify_owner(
            orch,
            owner,
            intent,
            &super::scrub_text(content),
            DeliveryUrgency::Passive,
        )
        .await;
    }
    for notice in gone {
        content.push('\n');
        content.push_str(&notice);
    }
    let mut woken = intent.clone();
    woken.payload["request_ids"] = json!(snapshots
        .iter()
        .filter_map(|snapshot| snapshot.get("request_id"))
        .collect::<Vec<_>>());
    content.push_str(&outcomes(orch, &woken).await?);
    notify_owner(
        orch,
        owner,
        intent,
        &super::scrub_text(content),
        DeliveryUrgency::Steer,
    )
    .await
}

/// One notice in an issue's channel, once per intent. With `attention` it
/// asks for the operator's attention, unless that was already handled or a
/// stronger decision is pending; without, it is a line in the channel.
async fn deliver_issue_notice(
    db: &LocalDb,
    uri: &str,
    intent_id: &str,
    content: &str,
    now: i64,
    attention: bool,
) -> DbResult<String> {
    let (uri, id, content) = (
        uri.to_string(),
        format!("operator-request:{intent_id}"),
        content.to_string(),
    );
    db.write(move |conn| {
        let (uri, id, content) = (uri.clone(), id.clone(), content.clone());
        Box::pin(async move {
            let issue = crate::issues::relations::resolve_issue_uri(conn, &uri).await?
                .ok_or_else(|| DbError::Row(format!("request attention issue is not readable: {uri}")))?;
            let inserted = conn.execute(
                "INSERT OR IGNORE INTO messages(id, channel_type, channel_id, sender_name, content, created_at, urgency)
                 VALUES(?1, 'issue', ?2, 'system', ?3, ?4, 'steer')",
                params![id.as_str(), issue.issue_id.as_str(), content.as_str(), now],
            ).await?;
            // Do not re-arm attention after the operator has handled an already
            // delivered notice, and never replace a stronger human decision.
            if inserted > 0 && attention {
                conn.execute(concat!("UPDATE issues SET attention = 'needs_input', updated_at = ?2
                    WHERE id = ?1 AND attention IN ('none','idle') AND status NOT IN (", cairn_db::resolved_issue_statuses_sql!(), ")"),
                    params![issue.issue_id.as_str(), now]).await?;
            }
            Ok(issue.issue_id)
        })
    }).await
}

/// The owner's one notice, per resolution edge, that an accepted raw run
/// request outlived its filing issue's merge or done: still owed, with its
/// inputs held. Withdrawal is offered only while no machine may have been
/// sent the act; a request that settled first is told by its settlement.
async fn deliver_retained(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
    let owner = intent
        .destination
        .as_deref()
        .ok_or("retained request notice lacks destination")?;
    let edge: requests::RunRequestResolutionEdge = serde_json::from_value(
        intent
            .payload
            .get("edge")
            .cloned()
            .ok_or("retained request notice lacks its resolution edge")?,
    )
    .map_err(|error| format!("retained request notice has an unreadable edge: {error}"))?;
    let Some(request) = requests::get_request(&orch.db.local, &intent.request_id)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(());
    };
    if !matches!(
        request.state,
        cairn_common::requests::RequestState::Accepted
            | cairn_common::requests::RequestState::Acting
    ) {
        return Ok(());
    }
    // The intent belongs to the retained request, not one consumer claim.
    // An authorized restart carry can replace that claim before replay.
    let sent = requests::retained_unsent_attempt(&orch.db.local, &request.id)
        .await
        .map_err(|e| e.to_string())?
        .is_none();
    let act = super::fenced_command::decode_act(request.target.as_deref())?;
    let content = retained_notice(&request.uri, &act, &edge, sent);
    notify_owner(
        orch,
        owner,
        intent,
        &super::scrub_text(content),
        DeliveryUrgency::Queue,
    )
    .await
}

/// Enough of a command to recognise it: its first line, bounded.
fn command_excerpt(command: &str) -> String {
    const LIMIT: usize = 160;
    let first = command
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("")
        .trim();
    let mut excerpt: String = first.chars().take(LIMIT).collect();
    if excerpt.len() < first.len() || command.trim().lines().count() > 1 {
        excerpt.push('…');
    }
    excerpt
}

fn retained_notice(
    uri: &str,
    act: &cairn_common::requests::FencedCommandAct,
    edge: &requests::RunRequestResolutionEdge,
    sent: bool,
) -> String {
    let issue = parse_uri(&act.node)
        .and_then(|node| {
            node.project_key()
                .zip(node.issue_number())
                .map(|(project, number)| cairn_uri::build_issue_uri(project, number))
        })
        .unwrap_or_else(|| act.node.clone());
    let resolved = match edge.resolution {
        requests::RunRequestResolution::Merged => "merged",
        requests::RunRequestResolution::Done => "marked done",
        requests::RunRequestResolution::Closed => "closed",
        requests::RunRequestResolution::Deleted => "deleted",
    };
    let mut content = format!(
        "Run request {uri}, filed by {node}, is still owed: its issue {issue} was {resolved} after the operator accepted it and before it ran. The acceptance stands and the scratch and commit it reads are held until it settles; its outcome comes to you.\nCommand: `{command}`",
        node = act.node,
        command = command_excerpt(&act.command),
    );
    if sent {
        content.push_str(
            "\nIt may already have been sent to a machine, so it can no longer be withdrawn.",
        );
    } else {
        content.push_str(&format!(
            "\nIf you no longer want it, withdraw it before a machine takes it: write {{target:\"{uri}\", mode:\"patch\", payload:{{withdraw:true, reason:\"...\"}}}}."
        ));
    }
    content
}

async fn deliver_withdrawal(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
    let run_id = payload_str(intent, "run_id")?;
    let withdrawal: cairn_common::requests::RequestWithdrawal =
        serde_json::from_value(intent.payload["withdrawal"].clone())
            .map_err(|e| format!("Invalid withdrawal delivery: {e}"))?;
    let uri = payload_str(intent, "request_uri")?;
    let line = super::wait::render_withdrawal(uri, &withdrawal);
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|e| e.to_string())?;
    let run = run_id.to_string();
    let job: Option<String> = db
        .read(move |conn| {
            let run = run.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT j.id FROM runs r JOIN jobs j ON j.id = r.job_id WHERE r.id = ?1",
                        params![run],
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    // Use the filing job even when it has ended. Retrying addresses the same
    // job and run, without arming attention or following its filing-time owner.
    if let Some(job) = job {
        push_to_job(
            orch,
            &db,
            &job,
            run_id,
            &intent.id,
            &line,
            DeliveryUrgency::Passive,
        )
        .await?;
    }
    Ok(())
}

async fn deliver_reference(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
    let destination = intent
        .destination
        .as_deref()
        .ok_or("request reference lacks destination")?;
    let parsed_destination = parse_uri(destination);
    if intent.payload.get("phase").and_then(|phase| phase.as_str()) == Some("upstream_outcome") {
        let Some(CairnResource::Issue { project, .. }) = parsed_destination else {
            return Err("upstream reference destination must be a canonical issue".into());
        };
        let state = payload_str(intent, "state")?;
        let pr = payload_str(intent, "pr")?;
        let sha = intent
            .payload
            .get("sha")
            .and_then(|sha| sha.as_str())
            .map(|sha| format!(" as {sha}"))
            .unwrap_or_default();
        let content = format!(
            "Upstream {state} {pr}{sha}. Operator request {}.",
            request_uri(orch, intent).await?
        );
        let db = orch.db.for_project(&project).await;
        deliver_issue_notice(
            &db,
            destination,
            &intent.id,
            &content,
            intent.created_at,
            false,
        )
        .await
        .map_err(|e| e.to_string())?;
        orch.services
            .emitter
            .emit("db-change", json!({"table":"messages","action":"insert"}))?;
        return Ok(());
    }
    let thread = parsed_destination.as_ref().and_then(cairn_uri::thread_root);
    let (db, run_id) = match (thread, parsed_destination) {
        (Some((project, home)), _) => {
            let (db, thread_id) = thread_target(orch, &project, &home).await?;
            let event_id = format!("operator-request-reference:{}", intent.id);
            let existing=db.read({
                let thread_id=thread_id.clone();
                move |conn| {
                    let (thread_id,event_id)=(thread_id.clone(),event_id.clone());
                    Box::pin(async move {
                        let mut rows=conn.query(
                            "SELECT e.run_id,j.thread_id FROM events e
                             LEFT JOIN runs r ON r.id=e.run_id LEFT JOIN jobs j ON j.id=r.job_id WHERE e.id=?1",
                            params![event_id.as_str()],
                        ).await?;
                        match rows.next().await? {
                            Some(row)=>{
                                if row.opt_text(1)?.as_deref()!=Some(thread_id.as_str()) { return Err(DbError::Row("request card receipt belongs to another thread".into())); }
                                Ok(Some(row.text(0)?))
                            }
                            None=>Ok(None),
                        }
                    })
                }
            }).await.map_err(|e|e.to_string())?;
            // A replay stays on its committed run even if the destination has
            // since rotated sessions; it never appends a second live card.
            let run_id = match existing {
                Some(run) => run,
                None => thread_run(&db, &thread_id).await?.1,
            };
            (db, run_id)
        }
        (None, Some(CairnResource::Issue { project, .. })) => {
            let issue_db = orch.db.for_project(&project).await;
            let content = format!(
                "Operator request {}. Read the request for its decision and report.",
                request_uri(orch, intent).await?
            );
            let issue_id = deliver_issue_notice(
                &issue_db,
                destination,
                &intent.id,
                &content,
                intent.created_at,
                true,
            )
            .await
            .map_err(|e| e.to_string())?;
            orch.services.emitter.emit(
                "db-change",
                crate::notify::issue_db_change_for_id(&issue_db, &issue_id, "update").await,
            )?;
            orch.services
                .emitter
                .emit("db-change", json!({"table":"messages","action":"insert"}))?;
            let run_id = payload_str(intent, "run_id")?.to_string();
            let db = cairn_core_base::routing::owning_db_for_run(&orch.db, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            (db, run_id)
        }
        _ => {
            return Err("request reference destination must be a canonical thread or issue".into())
        }
    };
    persist_reference(
        &db,
        reference_event(intent, &run_id, &request_uri(orch, intent).await?),
    )
    .await
    .map_err(|e| e.to_string())?;
    let scope = tokio::task::spawn_blocking({
        let db = db.clone();
        let run_id = run_id.clone();
        move || crate::notify::event_run_scope(db, &run_id)
    })
    .await
    .map_err(|e| e.to_string())?;
    orch.services.emitter.emit(
        "db-change",
        crate::notify::event_db_change_scoped(&run_id, None, &scope, "insert"),
    )?;
    Ok(())
}

/// The request's canonical address, `cairn://requests/{n}`.
async fn request_uri(orch: &Orchestrator, intent: &RequestOutbox) -> Result<String, String> {
    use cairn_db::storage::address_numbers::{number_of, Numbered};
    number_of(
        &orch.db.local,
        Numbered::OperatorRequest,
        None,
        &intent.request_id,
    )
    .await?
    .map(cairn_uri::build_request_uri)
    .ok_or_else(|| format!("operator request {} has no number", intent.request_id))
}

fn reference_event(intent: &RequestOutbox, run_id: &str, request_uri: &str) -> EventInsert {
    let data = TranscriptEvent {
        event_type: "request_reference".into(),
        session_id: None,
        parent_tool_use_id: None,
        content: Some(json!({"requestUri": request_uri}).to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(json!({"requestOriginUri":intent.payload.get("origin_uri"),"requestOriginRunId":intent.payload.get("run_id")})),
    }
    .observed()
    .to_event_json();
    EventInsert {
        id: format!("operator-request-reference:{}", intent.id),
        run_id: run_id.to_string(),
        session_id: None,
        timestamp: intent.created_at as i32,
        event_type: "request_reference".into(),
        data,
        parent_tool_use_id: None,
        created_at: intent.created_at as i32,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        thinking_tokens: None,
        turn_id: None,
        cost_usd: None,
        selected_model: None,
    }
}

async fn persist_reference(db: &Arc<LocalDb>, event: EventInsert) -> DbResult<()> {
    db.write(move |conn| {
        let event = event.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT run_id, event_type, data FROM events WHERE id = ?1",
                    params![event.id.as_str()],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                if row.text(0)? != event.run_id
                    || row.text(1)? != event.event_type
                    || row.text(2)? != event.data
                {
                    return Err(DbError::Row(
                        "request reference receipt has conflicting provenance".into(),
                    ));
                }
                return Ok(());
            }
            drop(rows);
            insert_event_conn(conn, &event).await?;
            Ok(())
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_session::transcripts::stream_store::testing::{count_one, insert_run, test_db};

    fn orchestrator_for_delivery(db: Arc<LocalDb>) -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(cairn_core_base::db::DbState::new(
            db,
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(root.join("search.db"))
                    .unwrap(),
            ),
        ));
        Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    #[tokio::test]
    async fn request_outbox_retries_unreadable_reference_and_replays_committed_sink_after_boot() {
        let (_temp, db) = test_db().await;
        insert_run(&db, "run-1").await;
        db.execute_script(
            "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('delivery-card','default','rebuild','open',1,1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
             VALUES('request-1','default','rebuild','install','delivery-card','open',1,1);
             INSERT INTO request_outbox(id,request_id,kind,payload_json,created_at,destination)
             VALUES('card','request-1','reference','{\"run_id\":\"run-1\"}',1,'cairn://p/proj/1'),
                   ('unreadable','request-1','reference','{\"run_id\":\"future-run\"}',1,'cairn://p/proj/1'),
                   ('change','request-1','changed','{}',1,NULL);"
        ).await.unwrap();
        let orch = orchestrator_for_delivery(db.clone());
        assert_eq!(drain_once(&orch).await.unwrap(), 2);
        assert_eq!(requests::pending_outbox(&db, 200).await.unwrap().len(), 1);
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM request_outbox WHERE id=?1 AND last_error IS NOT NULL",
                "unreadable"
            )
            .await,
            1
        );
        // Simulate stopping after sink commit but before acknowledgement.
        db.execute(
            "UPDATE request_outbox SET delivered_at=NULL WHERE id='card'",
            (),
        )
        .await
        .unwrap();
        insert_run(&db, "future-run").await;
        let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
        let boot = orchestrator_for_delivery(reopened);
        assert_eq!(drain_once(&boot).await.unwrap(), 2);
        assert!(requests::pending_outbox(&db, 200).await.unwrap().is_empty());
        assert_eq!(
            count_one(&db, "SELECT COUNT(*) FROM events WHERE run_id=?1", "run-1").await,
            1
        );
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM events WHERE run_id=?1",
                "future-run"
            )
            .await,
            1
        );
    }

    async fn file_watch_fixture(
        db: &LocalDb,
        fixture: &str,
        origin: &str,
    ) -> cairn_common::requests::OperatorRequest {
        use cairn_common::{
            identity::PrincipalRef,
            requests::{RequestContribution, RequestKind},
        };
        requests::file_request(
            db,
            &requests::NormalizedRequest {
                workspace_id: "default".into(),
                kind: RequestKind::FencedCommand,
                target: Some("COMMAND_CANARY".into()),
                target_identity: fixture.into(),
                coalescing_key: Some(fixture.into()),
                contribution: RequestContribution {
                    id: String::new(),
                    request_id: String::new(),
                    origin_uri: origin.into(),
                    run_id: "filer-run".into(),
                    principal: PrincipalRef::Agent {
                        node: "cairn://p/proj/99/1/builder".into(),
                        run_id: Some("filer-run".into()),
                    },
                    wake_destination: "cairn://p/proj/99/1/builder".into(),
                    owner_uri: "cairn://p/proj/99".into(),
                    answered_by_call: false,
                    rationale: "RATIONALE_CANARY".into(),
                    waiting: vec![],
                    requirements: Default::default(),
                    minimum_target: None,
                    normalized_target: json!({}),
                    active: true,
                    satisfied_by_attempt: None,
                    created_at: 1,
                    withdrawal: None,
                    filer_appearance: None,
                },
            },
            1,
        )
        .await
        .unwrap()
        .request
    }

    async fn withdraw_watch_fixture(
        db: &LocalDb,
        request: &cairn_common::requests::OperatorRequest,
        origin: &str,
        at: i64,
    ) -> cairn_common::requests::OperatorRequest {
        requests::withdraw_selected_request(
            db,
            &request.id,
            requests::WithdrawalSelection {
                origin: origin.into(),
                contribution_ids: request
                    .requesters
                    .iter()
                    .filter(|c| c.active && c.request_id == request.id && c.origin_uri == origin)
                    .map(|c| c.id.clone())
                    .collect(),
                attribution: cairn_common::requests::RequestWithdrawal {
                    withdrawer_uri: origin.into(),
                    withdrawer_home: None,
                    reason: None,
                    at,
                },
                parent: None,
                interrupted: None,
            },
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn request_settlement_restarts_before_delivery_and_after_sink_commit() {
        let (_temp, db) = test_db().await;
        insert_run(&db, "filer-run").await;
        db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at)
             VALUES('watch-job','project-1','issue-1','watcher','running',1,1);",
        )
        .await
        .unwrap();

        let origin = "cairn://p/proj/99";
        let other = "cairn://p/proj/98";
        let armed = file_watch_fixture(&db, "armed", origin).await;
        let second_contribution = file_watch_fixture(&db, "armed", other).await;
        assert_eq!(armed.id, second_contribution.id);
        let immediate = file_watch_fixture(&db, "immediate", origin).await;
        let cancelled = file_watch_fixture(&db, "cancelled", origin).await;
        let pending = file_watch_fixture(&db, "pending", origin).await;

        let start_ms = chrono::Utc::now().timestamp_millis();
        for request in [&armed, &cancelled, &pending] {
            // An identical filing is one watch, not two lifecycle entries.
            for _ in 0..2 {
                requests::subscribe_settlement(
                    &db,
                    "watch-job",
                    &request.id,
                    "agent",
                    "fixture",
                    start_ms,
                )
                .await
                .unwrap();
            }
        }
        requests::unsubscribe_settlement(&db, "watch-job", &cancelled.uri)
            .await
            .unwrap();
        let partial = withdraw_watch_fixture(&db, &second_contribution, other, 3).await;
        assert_eq!(partial.state, cairn_common::requests::RequestState::Open);
        assert!(!requests::pending_outbox(&db, 200)
            .await
            .unwrap()
            .iter()
            .any(|intent| intent.request_id == armed.id
                && intent.kind == requests::FACT_KIND_REQUEST_SETTLED));
        for request in [&armed, &immediate, &cancelled] {
            let current = requests::get_request(&db, &request.id)
                .await
                .unwrap()
                .unwrap();
            withdraw_watch_fixture(&db, &current, origin, 3).await;
        }
        requests::subscribe_settlement(
            &db,
            "watch-job",
            &immediate.id,
            "agent",
            "fixture",
            start_ms,
        )
        .await
        .unwrap();
        let filed = db
            .query_all(
                "SELECT occurred_at_ms, detail_json FROM runner_events WHERE kind='request_subscription_filed'",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(filed.len(), 4, "filing events before restart: {filed:?}");

        // The issue's node has no run yet. Queue its direct before trying to
        // continue it. Fail only the post-delivery consumption of that watch.
        db.execute_batch(&format!(
            "CREATE TRIGGER fail_consumption BEFORE DELETE ON wake_subscriptions
             WHEN OLD.source_ref='{}' BEGIN SELECT RAISE(ABORT, 'fixture crash'); END;",
            armed.uri
        ))
        .await
        .unwrap();
        let boot = orchestrator_for_delivery(Arc::new(LocalDb::open(db.path()).await.unwrap()));
        drain_once(&boot).await.unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM wake_subscriptions WHERE source_ref=?1",
                &armed.uri
            )
            .await,
            1
        );
        assert!(requests::pending_outbox(&db, 200)
            .await
            .unwrap()
            .iter()
            .any(|intent| intent.request_id == armed.id
                && intent.kind == requests::FACT_KIND_REQUEST_SETTLED));
        let expected = format!("Request settled: {} withdrawn", armed.uri);
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM messages WHERE content=?1",
                &expected
            )
            .await,
            1
        );
        db.execute_batch("DROP TRIGGER fail_consumption;")
            .await
            .unwrap();
        let boot = orchestrator_for_delivery(Arc::new(LocalDb::open(db.path()).await.unwrap()));
        drain_once(&boot).await.unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM wake_subscriptions WHERE source_ref=?1",
                &armed.uri
            )
            .await,
            0
        );
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM messages WHERE content=?1",
                &expected
            )
            .await,
            1
        );

        requests::subscribe_settlement(&db, "watch-job", &armed.id, "agent", "fixture", start_ms)
            .await
            .unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM wake_subscriptions WHERE source_ref=?1",
                &armed.uri
            )
            .await,
            0
        );
        let contents = db
            .query_all(
                "SELECT content FROM messages WHERE content LIKE ?1 ORDER BY content",
                ("Request settled:%",),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let mut expected = vec![
            expected,
            format!("Request settled: {} withdrawn", immediate.uri),
        ];
        expected.sort();
        assert_eq!(contents, expected);
        let cohort = db
            .query_one(
                r#"WITH filed AS (
  SELECT json_extract(detail_json, '$.subscription_id') AS subscription_id,
         json_extract(detail_json, '$.project_id') AS project_id
  FROM runner_events
  WHERE kind='request_subscription_filed' AND occurred_at_ms >= ?1 AND occurred_at_ms < ?2
)
SELECT COUNT(DISTINCT filed.subscription_id) AS filed,
       COUNT(DISTINCT CASE WHEN fire.id IS NOT NULL THEN filed.subscription_id END) AS fired
FROM filed
LEFT JOIN runner_events fire
  ON fire.id='request_subscription_fired:' || filed.subscription_id
 AND fire.occurred_at_ms < ?2
WHERE filed.project_id=?3"#,
                (
                    start_ms,
                    chrono::Utc::now().timestamp_millis() + 1_000,
                    "project-1",
                ),
                |row| Ok((row.i64(0)?, row.i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            cohort,
            (4, 2),
            "cancelled and still-pending watches count only as filings"
        );
    }

    #[test]
    fn retained_notice_names_the_request_and_offers_withdrawal_only_before_send() {
        let act = cairn_common::requests::FencedCommandAct {
            executor_id: "local".into(),
            device_id: "device".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: format!("\n  bun run eval {}\nsecond line", "q".repeat(200)),
            timeout_ms: 1,
            node: "cairn://p/cairn/9033/1/builder".into(),
            declaration: None,
            sandbox: None,
        };
        let edge = requests::RunRequestResolutionEdge {
            generation: 1,
            resolution: requests::RunRequestResolution::Merged,
            at: 1,
        };
        let unsent = retained_notice("cairn://requests/285", &act, &edge, false);
        for expected in [
            "Run request cairn://requests/285",
            "its issue cairn://p/cairn/9033 was merged",
            "`bun run eval qqq",
            "withdraw:true",
        ] {
            assert!(unsent.contains(expected), "{unsent}");
        }
        assert!(!unsent.contains("second line"), "{unsent}");
        let excerpt = command_excerpt(&act.command);
        assert_eq!(excerpt.chars().count(), 161);
        assert!(excerpt.ends_with('…'));
        let sent = retained_notice("cairn://requests/285", &act, &edge, true);
        assert!(!sent.contains("withdraw:true"), "{sent}");
        assert!(sent.contains("can no longer be withdrawn"), "{sent}");
    }

    #[test]
    fn request_wake_requires_canonical_nonempty_snapshots() {
        let mut wake = intent("wake");
        assert!(wake_content(&wake).is_err());
        wake.payload = json!({"requests":[]});
        assert!(wake_content(&wake).is_err());
        wake.payload = json!({"requests":[{"request_uri":"cairn://requests/r","state":"done"}]});
        assert!(wake_content(&wake)
            .unwrap()
            .contains("cairn://requests/r: done"));
        wake.payload =
            json!({"requests":[{"request_uri":"cairn://requests/r?outcome=done","state":"done"}]});
        assert!(wake_content(&wake).is_err());
    }

    fn intent(kind: &str) -> RequestOutbox {
        RequestOutbox {
            id: "stable-intent".into(),
            request_id: "request-1".into(),
            kind: kind.into(),
            destination: Some("cairn://p/proj/1".into()),
            payload: json!({"run_id":"run-1","state":"done"}),
            created_at: 123,
        }
    }

    #[tokio::test]
    async fn request_reference_replay_after_sink_commit_persists_one_renderable_card() {
        use crate::agent_process::stream::TranscriptEvent;
        let (_temp, db) = test_db().await;
        insert_run(&db, "run-1").await;
        let event = reference_event(&intent("reference"), "run-1", "cairn://requests/1");
        let parsed: TranscriptEvent = serde_json::from_str(&event.data).unwrap();
        assert_eq!(parsed.event_type, "request_reference");
        let content: serde_json::Value =
            serde_json::from_str(parsed.content.as_deref().unwrap()).unwrap();
        assert_eq!(content["requestUri"], "cairn://requests/1");
        persist_reference(&db, event.clone()).await.unwrap();
        // The outbox ack is deliberately absent. A new connection, as on boot,
        // retries the exact same stable sink receipt.
        let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
        persist_reference(&reopened, event.clone()).await.unwrap();
        assert_eq!(
            count_one(&db, "SELECT COUNT(*) FROM events WHERE run_id=?1", "run-1").await,
            1
        );
        let mut conflicting = event;
        conflicting.data = conflicting
            .data
            .replace("cairn://requests/1", "cairn://requests/2");
        assert!(persist_reference(&reopened, conflicting).await.is_err());
    }

    /// A chat already open on a session reads new rows through a forward delta
    /// keyed on `session_id`; a card or notice stored without one never arrives.
    #[tokio::test]
    async fn out_of_band_events_reach_an_open_sessions_next_forward_delta() {
        use cairn_db::storage::events::history::{EventFilter, HistoryReader};
        let (_temp, db) = test_db().await;
        insert_run(&db, "run-1").await;
        let orch = orchestrator_for_delivery(db.clone());
        let notice = |content: &str| {
            crate::messages::transcript::insert_system_message_sync(
                &orch,
                "run-1",
                None,
                None,
                content,
                json!({"kind": "supply_hold_resolved"}),
            )
            .unwrap()
        };
        notice("before the chat opened");
        let mut reader = HistoryReader::new(&db);
        let cursor = reader
            .session_max_rowid("session-1")
            .await
            .unwrap()
            .expect("the open chat holds a position in its session");

        persist_reference(
            &db,
            reference_event(&intent("reference"), "run-1", "cairn://requests/1"),
        )
        .await
        .unwrap();
        notice("An account can serve this node again, so it resumes now.");

        let delta = reader
            .session_events_after("session-1", None, cursor, EventFilter::default())
            .await
            .unwrap();
        let types: Vec<&str> = delta
            .rows
            .iter()
            .map(|row| row.event.event_type.as_str())
            .collect();
        assert_eq!(types, ["request_reference", "system:message"]);
    }

    #[tokio::test]
    async fn parentless_request_attention_is_durable_and_not_rearmed_by_ack_retry() {
        let (_temp, db) = test_db().await;
        insert_run(&db, "run-1").await;
        // stream-store fixture creates proj/1 as issue-1.
        let uri = db.read(|conn| Box::pin(async move {
            let mut rows = conn.query("SELECT p.key,i.number FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id='issue-1'",()).await?;
            let row = rows.next().await?.unwrap();
            Ok(cairn_uri::build_issue_uri(&row.text(0)?, row.i64(1)? as i32))
        })).await.unwrap();
        deliver_issue_notice(&db, &uri, "one", "Request completed", 1, true)
            .await
            .unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM messages WHERE id=?1",
                "operator-request:one"
            )
            .await,
            1
        );
        db.execute("UPDATE issues SET attention='none' WHERE id='issue-1'", ())
            .await
            .unwrap();
        let reopened = LocalDb::open(db.path()).await.unwrap();
        deliver_issue_notice(&reopened, &uri, "one", "Request completed", 1, true)
            .await
            .unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM issues WHERE id=?1 AND attention='none'",
                "issue-1"
            )
            .await,
            1
        );
        db.execute(
            "UPDATE issues SET attention='needs_approval' WHERE id='issue-1'",
            (),
        )
        .await
        .unwrap();
        deliver_issue_notice(&db, &uri, "two", "Another outcome", 2, true)
            .await
            .unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM issues WHERE id=?1 AND attention='needs_approval'",
                "issue-1"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn request_reference_owner_thread_receipt_stays_on_committed_run_after_rotation() {
        let (_temp, db) = test_db().await;
        insert_run(&db, "filing-run").await;
        insert_run(&db, "owner-run").await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('owner','project-1','owner',1,1);
             INSERT INTO jobs(id,project_id,thread_id,node_name,uri_segment,status,created_at,updated_at)
             VALUES('owner-job','project-1','owner','Thread','thread','running',1,1);
             UPDATE runs SET job_id='owner-job',project_id='project-1' WHERE id='owner-run';
             INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('owner-card','default','rebuild','open',1,1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
             VALUES('request-1','default','rebuild','install','owner-card','open',1,1);"
        ).await.unwrap();
        let mut reference = intent("reference");
        reference.destination = Some("cairn://p/proj/owner".into());
        reference.payload =
            json!({"run_id":"filing-run","origin_uri":"cairn://p/proj/1/1/builder/task/child"});
        let orch = orchestrator_for_delivery(db.clone());
        deliver_reference(&orch, &reference).await.unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM events WHERE run_id=?1",
                "owner-run"
            )
            .await,
            1
        );
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM events WHERE run_id=?1",
                "filing-run"
            )
            .await,
            0
        );
        insert_run(&db, "owner-next").await;
        db.execute("UPDATE runs SET job_id='owner-job',project_id='project-1',created_at=2147483646 WHERE id='owner-next'",()).await.unwrap();
        let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
        deliver_reference(&orchestrator_for_delivery(reopened), &reference)
            .await
            .unwrap();
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM events WHERE run_id=?1",
                "owner-run"
            )
            .await,
            1
        );
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM events WHERE run_id=?1",
                "owner-next"
            )
            .await,
            0
        );
    }

    #[tokio::test]
    async fn request_wake_receipt_survives_push_dismissal_and_destination_run_rotation() {
        let (_temp, db) = test_db().await;
        insert_run(&db, "run-1").await;
        db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at)
             VALUES('wake-job','project-1','issue-1','builder','running',1,1);
             UPDATE runs SET job_id='wake-job' WHERE id='run-1';",
        )
        .await
        .unwrap();
        insert_run(&db, "run-2").await;
        db.execute("UPDATE runs SET job_id='wake-job' WHERE id='run-2'", ())
            .await
            .unwrap();
        let mut transition = intent("wake");
        transition.payload = json!({
            "requests":[
                {"request_uri":"cairn://requests/request-1","state":"done"},
                {"request_uri":"cairn://requests/request-2","state":"open"}
            ],
            "origin_uris":["cairn://p/proj/1/1/builder","cairn://p/proj/2/1/builder"]
        });
        let content = wake_content(&transition).unwrap();
        for expected in [
            "request-1: done",
            "request-2: open",
            "cairn://p/proj/1/1/builder",
            "cairn://p/proj/2/1/builder",
        ] {
            assert!(content.contains(expected), "{content}");
        }
        let job = "wake-job".to_string();
        for run in ["run-1", "run-2"] {
            db.write(|conn| {
                let job = job.clone();
                let content = content.clone();
                Box::pin(async move {
                    crate::messages::delivery::insert_system_direct_push_once_conn(
                        conn,
                        &job,
                        Some(run),
                        &content,
                        DeliveryUrgency::Steer,
                        "operator-request:stable",
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            db.execute("DELETE FROM attention_pushes", ())
                .await
                .unwrap();
        }
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM messages WHERE id=?1 AND content LIKE '%request-2: open%' AND content LIKE '%cairn://p/proj/2/1/builder%'",
                "reconcile:operator-request:stable"
            )
            .await,
            1
        );
        assert_eq!(
            count_one(
                &db,
                "SELECT COUNT(*) FROM attention_pushes WHERE recipient=?1",
                &job
            )
            .await,
            0
        );
    }
}
