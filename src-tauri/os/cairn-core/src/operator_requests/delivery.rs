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

pub fn kick() {
    KICK.notify_one();
}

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

#[doc(hidden)]
pub async fn drain_once(orch: &Orchestrator) -> Result<usize, String> {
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
            super::wait::request_changed(&intent.request_id);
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
            orch.upstream()
                .request_settled(orch, &intent.request_id, settlement.outcome)
                .await?;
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
            // WHY: An intent written before chained effects were a list omitted the ordinal; its only slot is zero.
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
            // WHY: The opening input was queued in the birth transaction; replay only nudges its session.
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

#[doc(hidden)]
pub fn wake_content(intent: &RequestOutbox) -> Result<String, String> {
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

enum Filer {
    Live {
        db: Arc<LocalDb>,
        job_id: String,
        run_id: String,
    },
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
    let run_id = cairn_core_base::jobs::queries::latest_run_id_for_job(&db, &job_id)
        .await
        .unwrap_or_else(|| run_id.to_string());
    Ok(Filer::Live { db, job_id, run_id })
}

pub async fn notify_filer(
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

async fn notify_owner(
    orch: &Orchestrator,
    owner: &str,
    intent: &RequestOutbox,
    content: &str,
    urgency: DeliveryUrgency,
) -> Result<(), String> {
    let owner = cairn_uri::canonical_home(owner);
    let owner = owner.as_str();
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

async fn deliver_wake(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
    let destination = intent
        .destination
        .as_deref()
        .ok_or("request wake lacks destination")?;
    let content = format!("{}{}", wake_content(intent)?, outcomes(orch, intent).await?);
    let parsed = parse_uri(destination);
    if parsed.as_ref().and_then(cairn_uri::thread_root).is_some() {
        return notify_owner(orch, destination, intent, &content, DeliveryUrgency::Steer).await;
    }
    match parsed {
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

#[doc(hidden)]
pub async fn deliver_issue_notice(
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
            if inserted > 0 && attention {
                conn.execute(concat!("UPDATE issues SET attention = 'needs_input', updated_at = ?2
                    WHERE id = ?1 AND attention IN ('none','idle') AND status NOT IN (", cairn_db::resolved_issue_statuses_sql!(), ")"),
                    params![issue.issue_id.as_str(), now]).await?;
            }
            Ok(issue.issue_id)
        })
    }).await
}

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

#[doc(hidden)]
pub fn command_excerpt(command: &str) -> String {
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

#[doc(hidden)]
pub fn retained_notice(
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

#[doc(hidden)]
pub async fn deliver_reference(orch: &Orchestrator, intent: &RequestOutbox) -> Result<(), String> {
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
            request_uri(orch, &intent.request_id).await?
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
            let run_id = match existing {
                Some(run) => run,
                None => thread_run(&db, &thread_id).await?.1,
            };
            (db, run_id)
        }
        (None, Some(CairnResource::Issue { project, .. })) => {
            let issue_db = orch.db.for_project(&project).await;
            let mut content = format!(
                "Operator request {}. Read the request for its decision and report.",
                request_uri(orch, &intent.request_id).await?
            );
            if let Some(request) = requests::get_request(&orch.db.local, &intent.request_id)
                .await
                .map_err(|error| error.to_string())?
            {
                content = super::wait::with_timeout(content, &request, true);
            }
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
        reference_event(
            intent,
            &run_id,
            &request_uri(orch, &intent.request_id).await?,
        ),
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

pub(super) async fn request_uri(orch: &Orchestrator, request_id: &str) -> Result<String, String> {
    use cairn_db::storage::address_numbers::{number_of, Numbered};
    number_of(&orch.db.local, Numbered::OperatorRequest, None, request_id)
        .await?
        .map(cairn_uri::build_request_uri)
        .ok_or_else(|| format!("operator request {request_id} has no number"))
}

#[doc(hidden)]
pub fn reference_event(intent: &RequestOutbox, run_id: &str, request_uri: &str) -> EventInsert {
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

#[doc(hidden)]
pub async fn persist_reference(db: &Arc<LocalDb>, event: EventInsert) -> DbResult<()> {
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
