use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::stored_status::notifications::{self as stored, KIND_QUESTION};
use cairn_db::stored_status::parent_wakes::{
    self, DueWake, Sitting, KIND_OPERATOR_CLOSE, KIND_OPERATOR_MESSAGE, KIND_OPERATOR_STOP,
};
use cairn_db::turso::params;

pub(crate) fn operator_stopped(orch: &Orchestrator, job_id: &str) {
    let dbs = orch.db.clone();
    let job = job_id.to_string();
    let owed = cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job)
            .await
            .map_err(|error| error.to_string())?;
        let now = chrono::Utc::now().timestamp();
        db.write(move |conn| {
            let job = job.clone();
            Box::pin(async move { parent_wakes::operator_stopped(conn, &job, now).await })
        })
        .await
        .map_err(|error| error.to_string())
    });
    if let Err(error) = owed {
        log::warn!("could not tell the parent of {job_id} that the operator stopped it: {error}");
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn operator_stopped_for_test(orch: &Orchestrator, job_id: &str) {
    operator_stopped(orch, job_id)
}

#[doc(hidden)]
pub async fn deliver_due(orch: &Orchestrator, now: i64) {
    for db in orch.db.all_dbs().await {
        deliver_due_in(orch, &db, now).await;
    }
}

#[doc(hidden)]
pub async fn deliver_due_in(orch: &Orchestrator, db: &LocalDb, now: i64) {
    match db
        .read(|conn| Box::pin(async move { parent_wakes::any_due(conn, now).await }))
        .await
    {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            log::error!("failed to read the wakes owed to parent threads: {error}");
            return;
        }
    }
    let claimed = match db
        .write(|conn| Box::pin(async move { parent_wakes::claim_due(conn, now).await }))
        .await
    {
        Ok(claimed) => claimed,
        Err(error) => {
            log::error!("failed to claim the wakes owed to parent threads: {error}");
            return;
        }
    };
    for wake in claimed {
        deliver(orch, db, &wake, now).await;
    }
}

pub(crate) async fn next_due_after(orch: &Orchestrator, now: i64) -> Option<i64> {
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        let due = db
            .read(|conn| Box::pin(async move { parent_wakes::next_due_after(conn, now).await }))
            .await
            .unwrap_or_else(|error| {
                log::error!("failed to read the wakes owed to parent threads for the sweep loop's bound: {error}");
                None
            });
        soonest = soonest.into_iter().chain(due).min();
    }
    soonest
}

async fn deliver(orch: &Orchestrator, db: &LocalDb, wake: &DueWake, now: i64) {
    let (kind, source) = (wake.kind.clone(), wake.source_id.clone());
    if now >= wake.fallback_at() {
        let dropped = parent_wakes::is_operator_act(&wake.kind);
        let fell_back = db
            .write(move |conn| {
                let (kind, source) = (kind.clone(), source.clone());
                Box::pin(
                    async move { stored::parent_wake_fell_back(conn, &kind, &source, now).await },
                )
            })
            .await;
        match fell_back {
            Ok(_) => log::warn!(
                "{} {} from job {} was not delivered to its parent after {} attempts; {}",
                wake.kind,
                wake.source_id,
                wake.job_id,
                wake.attempts,
                if dropped {
                    "dropped"
                } else {
                    "the operator was notified instead"
                },
            ),
            Err(error) => log::error!(
                "{} {}: could not fall back to the operator: {error}",
                wake.kind,
                wake.source_id
            ),
        }
        return;
    }
    let attempt = match message(db, wake).await {
        Ok(Some(message)) => send(orch, db, wake, &message).await.map(|()| true),
        Ok(None) => Ok(false),
        Err(error) => Err(error),
    };
    let recorded = match attempt {
        Ok(true) => {
            db.write(move |conn| {
                let (kind, source) = (kind.clone(), source.clone());
                Box::pin(async move { parent_wakes::delivered(conn, &kind, &source, now).await })
            })
            .await
        }
        Ok(false) => {
            db.write(move |conn| {
                let (kind, source) = (kind.clone(), source.clone());
                Box::pin(async move { parent_wakes::settled(conn, &kind, &source, now).await })
            })
            .await
        }
        Err(error) => {
            log::warn!(
                "{} {} owed to a parent: delivery failed, will retry: {error}",
                wake.kind,
                wake.source_id
            );
            db.write(move |conn| {
                let (kind, source, error) = (kind.clone(), source.clone(), error.clone());
                Box::pin(async move {
                    parent_wakes::delivery_failed(conn, &kind, &source, now, &error).await
                })
            })
            .await
        }
    };
    if let Err(error) = recorded {
        log::error!(
            "{} {} owed to a parent: could not record the attempt: {error}",
            wake.kind,
            wake.source_id
        );
    }
}

struct Message {
    content: String,
    asker_run: Option<String>,
    child_path: String,
    urgency: DeliveryUrgency,
}

impl Message {
    fn reported(content: String, child_path: String, urgency: DeliveryUrgency) -> Self {
        Self {
            content,
            asker_run: None,
            child_path,
            urgency,
        }
    }
}

async fn message(db: &LocalDb, wake: &DueWake) -> Result<Option<Message>, String> {
    if wake.kind == KIND_QUESTION && wake.child_thread_id.is_none() {
        return question_message(db, wake, None).await;
    }
    let Some(child_id) = wake.child_thread_id.clone() else {
        let home = crate::messages::delivery::node_uri_for_job(db, &wake.job_id)
            .await
            .ok_or_else(|| format!("launch failure job {} has no address", wake.job_id))?;
        let detail =
            serde_json::from_str::<serde_json::Value>(&wake.detail_json).unwrap_or_default();
        let reason = detail
            .get("reason")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown reason");
        let content = format!("Node {home} could not launch: {reason}");
        let urgency = launch_failure_urgency(db, wake, &home).await;
        return Ok(Some(Message::reported(content, home, urgency)));
    };
    let (project, home, parent_now) = db
        .read(move |conn| {
            let child_id = child_id.clone();
            Box::pin(async move {
                let Some((project, home)) =
                    cairn_db::lineage::home_for_thread_conn(conn, &child_id).await?
                else {
                    return Ok(None);
                };
                let mut rows = conn
                    .query(
                        "SELECT parent_thread_id FROM threads WHERE id = ?1",
                        params![child_id.as_str()],
                    )
                    .await?;
                let parent = match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                };
                Ok(Some((project, home, parent)))
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            format!(
                "child thread {} no longer exists",
                wake.child_thread_id.as_deref().unwrap_or_default()
            )
        })?;
    let child = cairn_uri::build_thread_uri(&project, &home);
    let child_path = home.path();
    let urgency = crate::messages::reporters::CHILD_THREADS.urgency;
    match wake.kind.as_str() {
        KIND_QUESTION => question_message(db, wake, Some((&child, child_path))).await,
        kind if parent_wakes::is_operator_act(kind)
            && parent_now.as_deref() != wake.parent_thread_id.as_deref() =>
        {
            Ok(None)
        }
        KIND_OPERATOR_MESSAGE => {
            let address = operator_message_address(db, &wake.source_id).await;
            Ok(Some(Message::reported(
                sitting_content(&child, &wake.detail_json, address.as_deref()),
                child_path,
                DeliveryUrgency::Passive,
            )))
        }
        KIND_OPERATOR_STOP => Ok(Some(Message::reported(
            stop_content(&child),
            child_path,
            urgency,
        ))),
        KIND_OPERATOR_CLOSE => Ok(Some(Message::reported(
            close_content(&child),
            child_path,
            urgency,
        ))),
        _ => Ok(Some(Message::reported(
            failure_content(&child, &wake.detail_json),
            child_path,
            urgency,
        ))),
    }
}

#[doc(hidden)]
pub async fn launch_failure_urgency(
    db: &LocalDb,
    wake: &DueWake,
    node_uri: &str,
) -> DeliveryUrgency {
    match launch_failure_muted(db, wake, node_uri).await {
        Ok(true) => DeliveryUrgency::Passive,
        Ok(false) => crate::messages::reporters::CHILD_THREADS.urgency,
        Err(error) => {
            log::warn!(
                "could not read the parent's mutes for {node_uri}'s launch failure, so it wakes: {error}"
            );
            crate::messages::reporters::CHILD_THREADS.urgency
        }
    }
}

async fn launch_failure_muted(
    db: &LocalDb,
    wake: &DueWake,
    node_uri: &str,
) -> Result<bool, String> {
    use cairn_attention::push::Wake;
    use cairn_attention::wakes::{
        mute_downgrade_conn, FACT_KIND_CHILD_UNLAUNCHED, SOURCE_KIND_ISSUE, SOURCE_KIND_PEER,
    };
    let job = wake.job_id.clone();
    let thread = wake.parent_thread_id.clone();
    let parent_job = wake.parent_job_id.clone();
    let parent_issue = wake.parent_issue_id.clone();
    let node = cairn_uri::canonicalize_uri_identity(node_uri);
    db.read(move |conn| {
        let (job, thread, parent_job, parent_issue, node) = (
            job.clone(),
            thread.clone(),
            parent_job.clone(),
            parent_issue.clone(),
            node.clone(),
        );
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT p.key, i.number FROM jobs j
                       JOIN issues i ON i.id = j.issue_id
                       JOIN projects p ON p.id = i.project_id
                      WHERE j.id = ?1",
                    params![job.as_str()],
                )
                .await?;
            let issue = match rows.next().await? {
                Some(row) => Some(cairn_uri::canonicalize_uri_identity(
                    &cairn_uri::build_issue_uri(&row.text(0)?, row.i64(1)? as i32),
                )),
                None => None,
            };
            drop(rows);
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT j.id FROM jobs j
                          WHERE (j.thread_id = ?1 AND {})
                             OR j.id = ?2
                             OR (j.issue_id = ?3 AND j.parent_job_id IS NULL)",
                        cairn_db::lineage::SESSION_JOB_SHAPE
                    ),
                    params![
                        thread.as_deref(),
                        parent_job.as_deref(),
                        parent_issue.as_deref()
                    ],
                )
                .await?;
            let mut holders = Vec::new();
            while let Some(row) = rows.next().await? {
                holders.push(row.text(0)?);
            }
            drop(rows);
            let sources = [
                (SOURCE_KIND_PEER, Some(node.as_str())),
                (SOURCE_KIND_ISSUE, issue.as_deref()),
            ];
            for holder in &holders {
                for (kind, source) in sources {
                    let Some(source) = source else { continue };
                    let wake = mute_downgrade_conn(
                        conn,
                        holder,
                        kind,
                        Some(source),
                        FACT_KIND_CHILD_UNLAUNCHED,
                        Wake::Wake,
                    )
                    .await?;
                    if wake != Wake::Wake {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

// WHY: Thread chat turn addresses resolve against the first session; the event identifies the transcript across session rotations.
async fn operator_message_address(db: &LocalDb, message_id: &str) -> Option<String> {
    let id = message_id.to_string();
    let (run_id, sequence) = db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT d.run_id, e.sequence FROM operator_deliveries d
                           JOIN events e ON e.id = d.event_id
                          WHERE d.id = ?1 LIMIT 1",
                        params![id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.i64(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .ok()
        .flatten()?;
    crate::messages::transcript::build_current_event_uri(db, &run_id, i32::try_from(sequence).ok()?)
        .await
}

fn utc(at: i64, format: &str) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|time| time.format(format).to_string())
        .unwrap_or_else(|| at.to_string())
}

fn sitting_content(child: &str, detail_json: &str, address: Option<&str>) -> String {
    let what = match Sitting::parse(detail_json) {
        Some(sitting) if sitting.count > 1 => format!(
            "{} messages, {} to {} UTC",
            sitting.count,
            utc(sitting.first_at, "%Y-%m-%d %H:%M"),
            utc(sitting.last_at, "%H:%M"),
        ),
        Some(sitting) => format!("1 message, {} UTC", utc(sitting.first_at, "%Y-%m-%d %H:%M")),
        None => "messages".to_string(),
    };
    let start = match address {
        Some(address) => format!("the first is {address}"),
        None => format!("the first is not in its transcript yet: read {child}/chat"),
    };
    format!(
        "The operator talked to your child thread {child} directly ({what}); {start}. Read it before you steer the child: its direction may have changed."
    )
}

fn stop_content(child: &str) -> String {
    format!(
        "The operator stopped your child thread {child}. Its turn was interrupted and it is parked until a message resumes it. Read {child}/chat for where it stopped and what the operator said, then steer it with a message to {child}/messages, leave it parked, or close it."
    )
}

fn close_content(child: &str) -> String {
    format!(
        "The operator closed your child thread {child}, so nothing works its charter inside yours any more. Read {child}/chat for its last state and what the operator said. Take back into your own work what still needs doing, or reopen it by patching {child} with {{status:\"active\"}} if you think it should continue, and say why in your next headline."
    )
}

async fn question_message(
    db: &LocalDb,
    wake: &DueWake,
    child_thread: Option<(&str, String)>,
) -> Result<Option<Message>, String> {
    let (prompt_id, job_id) = (wake.source_id.clone(), wake.job_id.clone());
    let read = db
        .read(move |conn| {
            let (prompt_id, job_id) = (prompt_id.clone(), job_id.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT questions, run_id, uri_segment,
                                response IS NULL AND withdrawn_at IS NULL
                           FROM prompts WHERE id = ?1",
                        params![prompt_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let prompt = (
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.i64(3)? != 0,
                );
                drop(rows);
                if !stored::owned_question_wake_eligible(conn, &prompt_id).await? {
                    return Ok(None);
                }
                let home = cairn_db::lineage::home_uri_for_job_conn(conn, &job_id).await?;
                Ok(Some((prompt, home)))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some(((questions, run_id, segment, pending), home)) = read else {
        return Ok(None);
    };
    if !pending {
        return Ok(None);
    }
    let question_uri = home
        .as_deref()
        .zip(segment)
        .and_then(|(home, segment)| {
            crate::authorization::prompts::question_uri_under_home(home, &segment)
        })
        .ok_or_else(|| format!("question {} has no address", wake.source_id))?;
    let Some((child, child_path)) = child_thread else {
        let node = home.as_deref().unwrap_or(&question_uri);
        let asked = first_question(&questions);
        return Ok(Some(Message::reported(
            format!("Child issue node {node} asks you: {asked}\nAnswer at {question_uri} (patch it with {{answer:\"...\"}})."),
            node.to_string(),
            crate::messages::reporters::CHILD_THREADS.urgency,
        )));
    };
    let content = format!(
        "Child thread {child} asks you, not the operator: {asked}\nAnswer at {question_uri} (patch it with {{answer:\"...\"}}). If it needs the operator, ask your own question in your own words with source:\"{question_uri}\": his answer then reaches you and the child's question waits for yours, and if he answers the child directly your question closes as moot.",
        asked = first_question(&questions)
    );
    Ok(Some(Message {
        content,
        asker_run: Some(run_id),
        child_path,
        urgency: crate::messages::reporters::CHILD_THREADS.urgency,
    }))
}

fn first_question(questions_json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(questions_json)
        .ok()
        .and_then(|questions| {
            questions
                .get(0)
                .and_then(|first| first.get("question"))
                .and_then(serde_json::Value::as_str)
                .map(|text| {
                    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
                    if flat.chars().count() > 200 {
                        format!("{}…", flat.chars().take(199).collect::<String>())
                    } else {
                        flat
                    }
                })
        })
        .unwrap_or_else(|| "(no question text)".to_string())
}

fn failure_content(child: &str, detail_json: &str) -> String {
    let detail = serde_json::from_str::<serde_json::Value>(detail_json).unwrap_or_default();
    let field = |key: &str| detail.get(key).and_then(serde_json::Value::as_str);
    let what = match (field("ending"), field("reason")) {
        (Some("launch_refused"), Some(reason)) => format!("could not launch: {reason}"),
        (Some("launch_refused"), None) => "could not launch".to_string(),
        (Some("provider_failure"), _) => "turn failed at its provider".to_string(),
        (Some("interrupted"), _) => "turn crashed".to_string(),
        _ => "turn failed".to_string(),
    };
    let why = match field("cause") {
        Some("budget_spent") => "; its automatic continuations are spent",
        Some("dispatch_failed") => "; its automatic continuation did not start",
        Some("liveness_unknown") => "; whether its provider is alive is unknown",
        _ => "",
    };
    format!(
        "Child thread {child}: {what}{why}. It reports to you, so the operator was not notified. Read {child}/chat, then steer it with a message to {child}/messages or close it. If it needs the operator, raise it in your own words."
    )
}

async fn send(
    orch: &Orchestrator,
    db: &LocalDb,
    wake: &DueWake,
    message: &Message,
) -> Result<(), String> {
    use crate::messages::delivery::{append_thread_message, ThreadSender};
    use crate::messages::reporters::CHILD_THREADS;
    let Some(thread_id) = wake.parent_thread_id.as_deref() else {
        let source_job = wake.job_id.clone();
        let parent_job = wake.parent_job_id.clone();
        let parent_issue = wake.parent_issue_id.clone();
        let question = wake.kind == KIND_QUESTION;
        let recipient = db
            .read(move |conn| {
                let (source_job, parent_job, parent_issue) =
                    (source_job.clone(), parent_job.clone(), parent_issue.clone());
                Box::pin(async move {
                    if parent_issue.is_none() {
                        let Some(job) = parent_job else {
                            return Ok(None);
                        };
                        return Ok(stored::job_facts(conn, &job)
                            .await?
                            .filter(|facts| !facts.ended())
                            .map(|_| cairn_attention::wakes::GateOwner::Job(job)));
                    }
                    let issue_id = if question {
                        cairn_db::lineage::issue_for_job_conn(conn, &source_job).await?
                    } else {
                        stored::job_facts(conn, &source_job)
                            .await?
                            .and_then(|facts| facts.issue_id)
                    };
                    let Some(issue_id) = issue_id else {
                        return Ok(None);
                    };
                    let owner =
                        crate::orchestrator::wakes::gate_owner_for_child_conn(conn, &issue_id)
                            .await?;
                    if let (true, cairn_attention::wakes::GateOwner::Job(job)) = (question, &owner)
                    {
                        if !stored::job_facts(conn, job)
                            .await?
                            .is_some_and(|facts| !facts.ended())
                        {
                            return Ok(None);
                        }
                    }
                    Ok(Some(owner))
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        match recipient {
            Some(cairn_attention::wakes::GateOwner::Job(job)) => {
                let key = if wake.kind == KIND_QUESTION {
                    format!("parent-question:{}", wake.source_id)
                } else {
                    format!("parent-launch-failure:{}", wake.source_id)
                };
                let orch = orch.clone();
                let content = message.content.clone();
                let urgency = message.urgency;
                return tokio::task::spawn_blocking(move || {
                    crate::messages::delivery::queue_system_direct_once_to_job(
                        &orch, &job, &content, urgency, &key,
                    )
                })
                .await
                .map_err(|error| error.to_string())?;
            }
            Some(cairn_attention::wakes::GateOwner::Thread(thread)) => {
                return append_thread_message(
                    orch,
                    db,
                    &thread,
                    ThreadSender::System {
                        name: CHILD_THREADS.name,
                        uri: CHILD_THREADS.uri,
                    },
                    &message.content,
                    message.urgency,
                )
                .await
                .map(|_| ());
            }
            _ => return Err("no reachable parent for the wake".to_string()),
        }
    };
    let sender = match message.asker_run.as_deref() {
        Some(run_id) => ThreadSender::Peer {
            run_id,
            name: &message.child_path,
        },
        None => ThreadSender::System {
            name: CHILD_THREADS.name,
            uri: CHILD_THREADS.uri,
        },
    };
    append_thread_message(
        orch,
        db,
        thread_id,
        sender,
        &message.content,
        message.urgency,
    )
    .await
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_message_names_the_child_and_what_happened() {
        let message = failure_content(
            "cairn://p/cairn/t/execution/latency",
            r#"{"ending":"launch_refused","reason":"no model"}"#,
        );
        assert!(message.starts_with(
            "Child thread cairn://p/cairn/t/execution/latency: could not launch: no model."
        ));
        assert!(message.contains("the operator was not notified"));
        assert_eq!(
            first_question(r#"[{"question":"Ship  it?\n now"}]"#),
            "Ship it? now"
        );
    }
}
