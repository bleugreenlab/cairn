//! Message-related MCP handlers.
//!
//! Handles: message (send a message to a channel or direct to an agent)

use crate::callback::types::McpCallbackRequest;
use crate::messages::delivery;
use crate::models::ChannelType;
use crate::models::IssueStatus;
use cairn_core_base::messages as msg_db;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::{build_job_base_uri, build_node_uri, CairnResource};

async fn sender_name_for_run(
    db: &LocalDb,
    run_ctx: &cairn_core_base::run_context::RunContext,
) -> Result<String, String> {
    // The canonical resolver covers issue nodes, their tasks, thread sessions,
    // and thread-spawned tasks. Legacy jobs without a stored URI segment have no
    // canonical address, so preserve their historical bare-name identity.
    Ok(
        cairn_core_base::jobs::queries::home_uri_for_job(db, &run_ctx.job_id)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_else(|| run_ctx.job_name.as_deref().unwrap_or("unknown").to_string()),
    )
}

/// The recipient job behind a thread coordinate: the thread's own session, or a
/// task it spawned when one is named.
async fn find_thread_recipient_job(
    db: &LocalDb,
    project_key: &str,
    thread_name: &str,
    task_name: Option<&str>,
) -> Result<Option<(String, Option<String>)>, String> {
    let job_id = if task_name.is_none() {
        let cairn_uri::NodeAddress::Thread { home } =
            cairn_uri::NodeAddress::new(0, 0, thread_name)
        else {
            return Err("Expected a thread address".into());
        };
        db.write(|conn| {
            let home = home.clone();
            let project_key = project_key.to_owned();
            Box::pin(async move {
                let id = crate::threads::thread_id_for_coordinate_conn(conn, &project_key, &home)
                    .await?;
                if !crate::threads::thread_status_conn(conn, &id)
                    .await?
                    .is_some_and(|status| status.is_active())
                {
                    return Err(cairn_core_base::storage::DbError::Internal(
                        crate::threads::closed_thread_refusal(&id),
                    ));
                }
                crate::threads::ensure_thread_session_conn(conn, &id, None).await
            })
        })
        .await
        .map_err(|error| error.to_string())?
    } else {
        crate::resource_support::node_owner::resolve_node_or_task_job_id(
            db,
            project_key,
            0,
            0,
            thread_name,
            task_name,
        )
        .await?
    };
    let is_thread_root = task_name.is_none();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;
            let run_id = rows.next().await?.map(|row| row.text(0)).transpose()?;
            // A thread's session can receive a direct before its first turn.
            Ok((is_thread_root || run_id.is_some()).then_some((job_id, run_id)))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub enum MessageAuthor<'a> {
    Mcp(&'a McpCallbackRequest),
    Route(&'a str),
}

/// Why a message to a resolved issue is recorded and nobody is woken.
const RESOLVED_ISSUE_MESSAGE: &str =
    "the issue is resolved, so no agent will read it; to have the work picked up, file a successor issue";

fn successor_hint(project: &str, number: i32) -> String {
    format!(
        "To file and start the successor: write({{changes:[{{target:\"cairn://p/{project}/{number}/executions\",mode:\"append\",payload:{{}}}}]}})"
    )
}

/// The reply to a message recorded on a resolved issue's log: what was done,
/// and the call that files a successor whose agent would read it.
fn resolved_issue_note(
    recorded: &str,
    canonical_key: &str,
    number: i32,
    status: &IssueStatus,
) -> String {
    let project = cairn_uri::canonical_project(canonical_key);
    let adjustment = cairn_common::adjustment::Adjustment::new(
        "target",
        format!("{canonical_key}-{number} ({status})"),
        "recorded on its message log, waking nobody",
        RESOLVED_ISSUE_MESSAGE,
    );
    format!(
        "{recorded}\n{adjustment}\n{}",
        successor_hint(&project, number)
    )
}

/// The issue's canonical project key and status when it is resolved, `None`
/// when it is open; an error only when it does not exist.
async fn resolved_issue(
    db: &LocalDb,
    project_key: &str,
    issue_number: i32,
) -> Result<Option<(String, IssueStatus)>, String> {
    let lookup_key = cairn_uri::canonical_project(project_key);
    let requested_key = project_key.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT i.status, p.key
                    FROM issues i
                    JOIN projects p ON i.project_id = p.id
                    WHERE p.key = ?1 AND i.number = ?2
                    LIMIT 1
                    ",
                    params![lookup_key.as_str(), issue_number],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Err(DbError::Row(format!(
                    "Issue {}/{} not found",
                    requested_key, issue_number
                )));
            };
            let status: IssueStatus = row.text(0)?.parse().map_err(DbError::Row)?;
            let canonical_key = row.text(1)?;
            Ok(status.is_terminal().then_some((canonical_key, status)))
        })
    })
    .await
    .map_err(|error| match error {
        DbError::Row(message) => message,
        other => other.to_string(),
    })
}

async fn sender_context(
    db: &LocalDb,
    request: &McpCallbackRequest,
) -> Result<(Option<String>, String), String> {
    // No run_id means the caller is an MCP/CLI session running outside any Cairn
    // run. It has no node URI, so it is recorded under the shared external-sender
    // name that `messages::render` renders a no-address reply hint for.
    let Some(_) = request.run_id.as_ref() else {
        // An enrolled outside agent is recorded under its own address, which
        // is also where it reads replies.
        if let Some(client) = request.api_client() {
            return Ok((
                None,
                cairn_attention::message_render::client_uri(&client.client_id),
            ));
        }
        let sender = if request.is_unverified_local() {
            crate::messages::render::UNVERIFIED_LOCAL_SENDER
        } else {
            crate::messages::render::EXTERNAL_SENDER
        };
        return Ok((None, sender.to_string()));
    };

    let run_ctx = cairn_core_base::run_context::lookup_run(db, request).await?;
    let sender_name = sender_name_for_run(db, &run_ctx).await?;

    Ok((Some(run_ctx.run_id), sender_name))
}

/// Reply to served-API client `client_id` from whoever `request` speaks for.
/// The reply is a direct naming the client and wakes nothing; the client
/// reads or watches its inbox. A client may not write to an inbox, its own
/// included: admission refuses it before here.
pub async fn append_client_inbox_message(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    client_id: &str,
    content: &str,
) -> Result<String, String> {
    if request.api_client().is_some() {
        return Err("A client may not write to a client's inbox.".to_string());
    }
    if content.trim().is_empty() {
        return Err("Message content cannot be empty".to_string());
    }
    let client = match crate::orchestrator::served_api::clients::find(&orch.db.local, client_id)
        .await?
    {
        Some(client) if client.revoked_at.is_none() => client,
        Some(client) => {
            return Err(format!(
                "Client {} ({client_id}) is revoked: its key no longer works, so a reply would never be read.",
                client.name
            ))
        }
        None => {
            return Err(format!(
                "No served-API client {client_id}; clients are listed at cairn://models/clients"
            ))
        }
    };
    let (sender_run_id, sender_name) = sender_context(&orch.db.local, request).await?;
    let direct = cairn_attention::direct::NewDirect {
        cause: crate::models::WakeCause::Addressed,
        id: uuid::Uuid::new_v4().to_string(),
        sender_run_id,
        sender_name,
        content: content.to_string(),
        urgency: None,
        created_at: chrono::Utc::now().timestamp(),
        recipients: Vec::new(),
        sender_client: None,
    };
    cairn_core_base::messages::insert_client_reply(&orch.db.local, direct, &client.id).await?;
    crate::messages::client_inbox::announce(&client.id);
    let uri = cairn_attention::message_render::client_uri(&client.id);
    Ok(format!(
        "Sent to client {} ({uri}). A client has no session to wake: it reads replies at {uri}/messages or watches it.",
        client.name
    ))
}

/// What a message from an enrolled outside agent stores beside its sender:
/// the appearance its key was verified with on this request, and its name
/// then. `None` for every other sender.
fn client_stamp(request: &McpCallbackRequest) -> Option<cairn_attention::direct::ClientStamp> {
    let client = request.api_client()?;
    Some(cairn_attention::direct::ClientStamp {
        appearance_json: serde_json::to_string(&client.appearance).ok()?,
        label: client.label.clone(),
    })
}

async fn resolve_channel_id(
    db: &LocalDb,
    project_key: &str,
    issue_number: Option<i32>,
) -> Result<String, String> {
    let requested_key = project_key.to_string();
    let lookup_key = cairn_uri::canonical_project(&requested_key);
    db.read(|conn| {
        let lookup_key = lookup_key.clone();
        let requested_key = requested_key.clone();
        Box::pin(async move {
            let mut project_rows = conn
                .query(
                    "SELECT id, key FROM projects WHERE key = ?1 LIMIT 1",
                    params![lookup_key.as_str()],
                )
                .await?;

            let Some(project_row) = project_rows.next().await? else {
                return Err(DbError::Row(format!(
                    "No project found with key '{}'",
                    requested_key
                )));
            };
            let project_id = project_row.text(0)?;
            let canonical_key = project_row.text(1)?;

            if let Some(number) = issue_number {
                let mut issue_rows = conn
                    .query(
                        "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2 LIMIT 1",
                        params![project_id.as_str(), number],
                    )
                    .await?;

                if issue_rows.next().await?.is_none() {
                    return Err(DbError::Row(format!(
                        "Issue {}/{} not found",
                        canonical_key, number
                    )));
                }
                Ok(format!("{}/{}", canonical_key, number))
            } else {
                Ok(canonical_key)
            }
        })
    })
    .await
    .map_err(|e| match e {
        DbError::Row(message) => message,
        other => other.to_string(),
    })
}

enum RecipientJob {
    Started {
        job_id: String,
        run_id: String,
    },
    /// No run yet. `claimed` is a job advancement already claimed `running`
    /// for a start that has not produced its run; `started_at` is when.
    Pending {
        job_id: String,
        claimed: bool,
        started_at: Option<i64>,
        parent_segment: Option<String>,
        delegated: bool,
    },
    /// No run, and not waiting to start either: it settled (or was cancelled,
    /// as a superseded execution's jobs are) without ever running.
    NeverRan {
        status: String,
    },
}

/// Resolve the recipient job and its latest run for a direct message.
///
/// A pending job is still a resolved address even though it has no run yet. The
/// caller can then explain the dispatch condition instead of misreporting it as
/// missing.
async fn find_recipient_job(
    db: &LocalDb,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
) -> Result<Option<RecipientJob>, String> {
    let lookup_key = cairn_uri::canonical_project(project_key);
    let node_name = node_name.to_string();
    let task_name = task_name.map(str::to_string);
    db.read(|conn| {
        let lookup_key = lookup_key.clone();
        let node_name = node_name.clone();
        let task_name = task_name.clone();
        Box::pin(async move {
            let mut issue_rows = conn
                .query(
                    "
                    SELECT i.id
                    FROM issues i
                    JOIN projects p ON i.project_id = p.id
                    WHERE p.key = ?1 AND i.number = ?2
                    LIMIT 1
                    ",
                    params![lookup_key.as_str(), issue_number],
                )
                .await?;

            let Some(issue_row) = issue_rows.next().await? else {
                return Ok(None);
            };
            let issue_id = issue_row.text(0)?;

            let mut execution_rows = conn
                .query(
                    "
                    SELECT id
                    FROM executions
                    WHERE issue_id = ?1 AND seq = ?2
                    LIMIT 1
                    ",
                    params![issue_id.as_str(), exec_seq],
                )
                .await?;

            let Some(execution_row) = execution_rows.next().await? else {
                return Ok(None);
            };
            let execution_id = execution_row.text(0)?;

            // Resolve the job independently of its run. A never-started job has
            // no runs row yet, but is already an addressable node or task.
            let mut candidates = match &task_name {
                Some(task) => {
                    // A task path resolves one generation at a time, so a task
                    // nested under a task is as reachable as a direct child.
                    let Some(task_job_id) =
                        cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                            conn,
                            &lookup_key,
                            issue_number,
                            exec_seq,
                            &node_name,
                            Some(task),
                        )
                        .await?
                    else {
                        return Ok(None);
                    };
                    conn.query(
                        "
                        SELECT j.id, r.id, j.status, p.uri_segment,
                               j.parent_tool_use_id IS NOT NULL, j.started_at
                        FROM jobs j
                        JOIN jobs p ON j.parent_job_id = p.id
                        LEFT JOIN runs r ON r.job_id = j.id
                        WHERE j.id = ?1 AND j.execution_id = ?2
                        ORDER BY r.created_at DESC
                        LIMIT 1
                        ",
                        params![task_job_id.as_str(), execution_id.as_str()],
                    )
                    .await?
                }
                None => {
                    conn.query(
                        "
                        SELECT j.id, r.id, j.status, NULL,
                               j.parent_tool_use_id IS NOT NULL, j.started_at
                        FROM jobs j
                        LEFT JOIN runs r ON r.job_id = j.id
                        WHERE j.issue_id = ?1 AND j.execution_id = ?2
                          AND j.uri_segment = ?3 AND j.parent_job_id IS NULL
                        ORDER BY r.created_at DESC
                        LIMIT 1
                        ",
                        params![issue_id.as_str(), execution_id.as_str(), node_name.as_str()],
                    )
                    .await?
                }
            };

            candidates
                .next()
                .await?
                .map(|row| {
                    let job_id = row.text(0)?;
                    match row.opt_text(1)? {
                        Some(run_id) => Ok(RecipientJob::Started { job_id, run_id }),
                        None if matches!(row.text(2)?.as_str(), "pending" | "running") => {
                            Ok(RecipientJob::Pending {
                                claimed: row.text(2)? == "running",
                                started_at: row.opt_i64(5)?,
                                parent_segment: row.opt_text(3)?,
                                delegated: row.i64(4)? != 0,
                                job_id,
                            })
                        }
                        None => Ok(RecipientJob::NeverRan {
                            status: row.text(2)?,
                        }),
                    }
                })
                .transpose()
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub async fn append_thread_message(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    thread_id: &str,
    content: &str,
) -> Result<String, String> {
    append_thread_message_at_urgency(
        orch,
        request,
        project_key,
        thread_id,
        content,
        crate::messages::queued::DeliveryUrgency::Steer,
    )
    .await
}

async fn append_thread_message_at_urgency(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    thread_id: &str,
    content: &str,
    urgency: crate::messages::queued::DeliveryUrgency,
) -> Result<String, String> {
    let owning_db = orch.db.for_project(project_key).await;
    let content =
        crate::durable_content::normalize_text(orch, request, project_key, content).await?;
    let (sender_run_id, sender_name) = sender_context(&orch.db.local, request).await?;
    let stamp = client_stamp(request);
    let desktop_principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: orch.anon_device_manager.device_id().trim().to_string(),
    };
    let sender = match &stamp {
        None if request.is_desktop_operator() => {
            crate::messages::delivery::ThreadSender::AuthenticatedOperator {
                name: &sender_name,
                principal: &desktop_principal,
                source: None,
            }
        }
        Some(stamp) => crate::messages::delivery::ThreadSender::Client {
            uri: &sender_name,
            stamp,
        },
        None => crate::messages::delivery::ThreadSender::from_parts(
            sender_run_id.as_deref(),
            &sender_name,
        ),
    };
    crate::messages::delivery::append_thread_message(
        orch, &owning_db, thread_id, sender, &content, urgency,
    )
    .await
}

/// A requested thread's opening message, frozen at filing with the sender it
/// will be attributed to: the requesting run, never the operator who later
/// accepts the request.
pub async fn freeze_opening(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    content: &str,
) -> Result<cairn_common::requests::CreateThreadOpening, String> {
    let content =
        crate::durable_content::normalize_text(orch, request, project_key, content).await?;
    let (sender_run_id, sender_name) = sender_context(&orch.db.local, request).await?;
    let sender_run_id =
        sender_run_id.ok_or("an opening message for a requested thread needs the sending run")?;
    Ok(cairn_common::requests::CreateThreadOpening {
        content,
        sender_run_id: Some(sender_run_id),
        sender_name,
    })
}

/// Record `content` on a project or issue channel, delivering it to no agent
/// directly. Routes post here; an agent's or the operator's channel append goes
/// through [`append_channel_message`], which also delivers an issue message to
/// the issue's agent.
pub async fn append_project_or_issue_message(
    orch: &Orchestrator,
    author: MessageAuthor<'_>,
    project_key: &str,
    issue_number: Option<i32>,
    content: &str,
) -> Result<String, String> {
    append_channel_record(orch, author, project_key, issue_number, content, true, None)
        .await
        .map(|appended| appended.summary)
}

/// One channel append, as recorded.
struct ChannelAppend {
    /// The sentence naming the channel, carrying the resolved-issue note when
    /// it was asked for.
    summary: String,
    /// The stored channel message's id.
    message_id: String,
    /// The issue is resolved, so nobody was woken.
    resolved: bool,
    /// How many of the issue's running agents were left a side-channel notice.
    notified: usize,
}

/// Record `content` on a project or issue channel. An issue message also
/// leaves a side-channel notice for each of the issue's running agents except
/// its sender and `reader_job_id`, the agent it is delivered to directly.
async fn append_channel_record(
    orch: &Orchestrator,
    author: MessageAuthor<'_>,
    project_key: &str,
    issue_number: Option<i32>,
    content: &str,
    report_resolved: bool,
    reader_job_id: Option<&str>,
) -> Result<ChannelAppend, String> {
    if content.is_empty() {
        return Err("Message content cannot be empty".to_string());
    }

    // Channel resolution and the message row live in the database that owns the
    // project (CAIRN-2181): a team project's projects/issues/messages rows live
    // in its team replica, and reads are already routed there, so the append must
    // route too or posted messages disappear from the team-replica view.
    let owning_db = orch.db.for_project(project_key).await;
    // A message to a resolved issue is still recorded on its log, which is
    // where anyone reading the issue looks; it wakes nobody, because no
    // agent works there any more.
    let resolved = match issue_number {
        Some(number) => resolved_issue(&owning_db, project_key, number).await?,
        None => None,
    };
    let stamp = match author {
        MessageAuthor::Mcp(request) => client_stamp(request),
        MessageAuthor::Route(_) => None,
    };
    let (content, sender_run_id, sender_name, exclude_job_id) = match author {
        MessageAuthor::Mcp(request) => {
            let content =
                crate::durable_content::normalize_text(orch, request, project_key, content).await?;
            let (sender_run_id, sender_name) = sender_context(&orch.db.local, request).await?;
            let exclude_job_id = cairn_core_base::run_context::lookup_run(&orch.db.local, request)
                .await
                .ok()
                .map(|ctx| ctx.job_id);
            (content, sender_run_id, sender_name, exclude_job_id)
        }
        MessageAuthor::Route(route_id) => {
            (content.to_string(), None, format!("route:{route_id}"), None)
        }
    };
    let channel_id = resolve_channel_id(&owning_db, project_key, issue_number).await?;

    let (channel_type, success_message) = match issue_number {
        Some(number) => (
            ChannelType::Issue,
            format!(
                "Appended message to issue channel {}-{}",
                cairn_uri::canonical_project(channel_id.split('/').next().unwrap_or(project_key),),
                number
            ),
        ),
        None => (
            ChannelType::Project,
            format!("Appended message to project channel {}", channel_id),
        ),
    };

    let message = msg_db::insert_message_stamped(
        &owning_db,
        &channel_type,
        Some(channel_id.as_str()),
        sender_run_id.as_deref(),
        &sender_name,
        &content,
        stamp.as_ref(),
    )
    .map_err(|e| format!("Failed to send message: {e}"))?;

    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "messages", "action": "insert"}),
    );

    let mut appended = ChannelAppend {
        summary: success_message,
        message_id: message.id,
        resolved: false,
        notified: 0,
    };
    if let (Some(number), Some((canonical_key, status))) = (issue_number, &resolved) {
        appended.resolved = true;
        if report_resolved {
            appended.summary =
                resolved_issue_note(&appended.summary, canonical_key, number, status);
        }
        return Ok(appended);
    }
    if let Some(number) = issue_number {
        let source = if sender_run_id.is_some() {
            "agent"
        } else if stamp.is_some() {
            sender_name.as_str()
        } else if sender_name == crate::messages::render::UNVERIFIED_LOCAL_SENDER {
            crate::messages::render::UNVERIFIED_LOCAL_SENDER
        } else {
            "user"
        };
        let excluded: Vec<&str> = exclude_job_id
            .as_deref()
            .into_iter()
            .chain(reader_job_id)
            .collect();
        match crate::messages::side_channel::record_issue_message_side_channel_by_issue_number(
            orch,
            project_key,
            number,
            source,
            &content,
            &excluded,
        )
        .await
        {
            Ok(notified) => appended.notified = notified,
            Err(error) => {
                log::warn!("failed to record issue message side-channel notices: {error}")
            }
        }
    }

    Ok(appended)
}

/// Where a direct message can be sent: a node, a task beneath it, a thread's
/// session (the reserved `(0, 0)` coordinate carrying the thread's name), or a
/// task a thread spawned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectAddress {
    pub project: String,
    pub number: i32,
    pub exec_seq: i32,
    pub node: String,
    pub task: Option<String>,
}

impl DirectAddress {
    pub fn new(project: &str, number: i32, exec_seq: i32, node: &str, task: Option<&str>) -> Self {
        DirectAddress {
            project: project.to_string(),
            number,
            exec_seq,
            node: node.to_string(),
            task: task.map(str::to_string),
        }
    }

    /// The address a resource names, when a direct message can be sent to it:
    /// a node or task (bare or its `/messages`), or a bare thread, which names
    /// its session. A thread URI must already be delegated.
    pub fn from_resource(resource: &CairnResource) -> Option<Self> {
        match resource {
            CairnResource::Node {
                project,
                number,
                exec_seq,
                node_id,
            }
            | CairnResource::NodeMessages {
                project,
                number,
                exec_seq,
                node_id,
            } => Some(Self::new(project, *number, *exec_seq, node_id, None)),
            CairnResource::Task {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            }
            | CairnResource::TaskMessages {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => Some(Self::new(
                project,
                *number,
                *exec_seq,
                node_id,
                Some(task_name),
            )),
            resource => {
                let (project, home) = cairn_uri::thread_root(resource)?;
                Some(Self::new(&project, 0, 0, &home.session_coordinate(), None))
            }
        }
    }

    /// The reserved `(0, 0)` coordinate names a thread rather than an issue
    /// node. Whether it names the thread's session or a task beneath it is the
    /// same distinction `task` draws everywhere else (CAIRN-3755).
    fn is_thread(&self) -> bool {
        self.number == 0 && self.exec_seq == 0
    }

    /// The canonical URI of this address.
    pub fn uri(&self) -> String {
        self.addressed().0
    }

    /// The short name a single-recipient reply uses: `node` or `node/task`.
    fn short_label(&self) -> String {
        match &self.task {
            Some(task) => format!("{}/{}", self.node_label(), task),
            None => self.node_label(),
        }
    }

    /// The node as a reader names it: a thread session's coordinate is its
    /// home's path, never the coordinate itself.
    fn node_label(&self) -> String {
        match cairn_uri::NodeAddress::new(self.number, self.exec_seq, &self.node) {
            cairn_uri::NodeAddress::Thread { home } => home.path(),
            cairn_uri::NodeAddress::Node { .. } => self.node.clone(),
        }
    }

    /// The canonical URI the sender addressed, and what was searched when it
    /// names nothing, so a wrong-URI miss is debuggable without rebuilding the
    /// URI by hand.
    fn addressed(&self) -> (String, String) {
        let project = self.project.as_str();
        let node = self.node.as_str();
        if let cairn_uri::NodeAddress::Thread { home } =
            cairn_uri::NodeAddress::new(self.number, self.exec_seq, node)
        {
            let name = home.path();
            match self.task.as_deref() {
                Some(task) => (
                    cairn_uri::build_thread_task_uri(project, &home, task),
                    format!("no task '{task}' under thread '{name}'"),
                ),
                None => (
                    cairn_uri::build_thread_uri(project, &home),
                    format!("no thread session for '{name}'"),
                ),
            }
        } else {
            match self.task.as_deref() {
                Some(task) => (
                    build_job_base_uri(project, self.number, self.exec_seq, task, Some(node)),
                    format!(
                        "no sub-task with uri_segment '{}' under parent '{}' in execution {}",
                        task, node, self.exec_seq
                    ),
                ),
                None => (
                    build_node_uri(project, self.number, self.exec_seq, node),
                    format!(
                        "no top-level node with uri_segment '{}' in execution {}",
                        node, self.exec_seq
                    ),
                ),
            }
        }
    }
}

/// One direct message as the sender asked for it.
pub struct DirectSend<'a> {
    /// The append target: the first recipient.
    pub target: DirectAddress,
    /// The other recipients, as the sender wrote them (canonical or deictic
    /// URIs), in order.
    pub cc: &'a [String],
    pub content: &'a str,
    pub urgency: crate::messages::queued::DeliveryUrgency,
    /// A remote intent's id: the message id becomes stable, and a re-driven
    /// intent writes nothing twice.
    pub mutation_key: Option<&'a str>,
}

/// A recipient that resolved: who it is, where it was addressed, and the
/// database that holds it.
struct ResolvedRecipient {
    /// What the sender wrote for this recipient.
    entry: String,
    address: DirectAddress,
    addressed_uri: String,
    job_id: String,
    run_id: Option<String>,
    db: std::sync::Arc<LocalDb>,
}

/// Resolve a `cc` entry the way the write path resolves its own target:
/// deictic expansion, then the URI grammar, then thread delegation.
async fn resolve_cc_entry(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    entry: &str,
) -> Result<DirectAddress, String> {
    let uri =
        crate::resource_support::home::resolve_home_relative_resource_uri(&orch.db, request, entry)
            .await?;
    let resource =
        cairn_uri::parse_uri(&uri).ok_or_else(|| "is not a cairn:// address".to_string())?;
    let resource = cairn_uri::delegate_thread_descendant(resource)?;
    DirectAddress::from_resource(&resource).ok_or_else(|| {
        "is not an address a direct message can reach (a node, task, or thread, or its /messages)"
            .to_string()
    })
}

/// An address on a resolved issue: no agent there takes new messages, so the
/// message is recorded on that issue's log, where anyone reading the issue
/// looks, and wakes nobody.
struct IssueLogRecipient {
    /// Where the sender named it: `target` or `cc[N]`.
    location: String,
    address: DirectAddress,
    addressed_uri: String,
}

/// Where one addressed recipient's copy of a message goes.
enum Recipient {
    Live(ResolvedRecipient),
    IssueLog(IssueLogRecipient),
}

/// Every recipient of one send, resolved and writing nothing yet.
#[derive(Default)]
struct Recipients {
    live: Vec<ResolvedRecipient>,
    issue_logs: Vec<IssueLogRecipient>,
    adjustments: Vec<cairn_common::adjustment::Adjustment>,
}

/// Resolve one recipient, writing nothing: an address on a resolved issue is
/// that issue's log, and any other job must exist and have started.
async fn resolve_recipient(
    orch: &Orchestrator,
    entry: String,
    location: String,
    address: DirectAddress,
) -> Result<Recipient, String> {
    let (addressed_uri, scope_hint) = address.addressed();
    // The recipient job, its wake subscriptions, the message row, and the
    // attention push all live in the database that owns the target project
    // (CAIRN-2598): a team job lives in its team replica.
    let db = orch.db.for_project(&address.project).await;
    if !address.is_thread()
        && resolved_issue(&db, &address.project, address.number)
            .await?
            .is_some()
    {
        return Ok(Recipient::IssueLog(IssueLogRecipient {
            location,
            address,
            addressed_uri,
        }));
    }
    let (job_id, run_id) = if address.is_thread() {
        find_thread_recipient_job(
            &db,
            &address.project,
            &address.node,
            address.task.as_deref(),
        )
        .await?
        .ok_or_else(|| format!("{addressed_uri} not found ({scope_hint})."))?
    } else {
        match find_recipient_job(
            &db,
            &address.project,
            address.number,
            address.exec_seq,
            &address.node,
            address.task.as_deref(),
        )
        .await?
        .ok_or_else(|| format!("{addressed_uri} not found ({scope_hint})."))?
        {
            RecipientJob::Started { job_id, run_id } => (job_id, Some(run_id)),
            RecipientJob::Pending {
                job_id,
                claimed,
                started_at,
                parent_segment,
                delegated,
            } => {
                use cairn_core_base::jobs::queries::PendingDispatch;
                let status = if claimed { "running" } else { "pending" };
                let condition = if let Some(wait) = orch.launch_admission_waits.get(&job_id) {
                    wait.describe()
                } else if cairn_core_base::jobs::queries::claim_predates_boot(
                    status,
                    started_at,
                    orch.boot_at,
                ) {
                    cairn_core_base::jobs::queries::NEVER_LAUNCHED_DESCRIPTION
                        .trim_end_matches('.')
                        .to_string()
                } else if claimed {
                    cairn_core_base::jobs::queries::PREPARING_DESCRIPTION
                        .trim_end_matches('.')
                        .to_string()
                } else {
                    let pending = match (delegated, parent_segment.as_deref()) {
                        (true, _) => PendingDispatch::Delegated,
                        (false, Some(parent)) => PendingDispatch::AfterParent(parent),
                        (false, None) => PendingDispatch::AfterRecipe,
                    };
                    cairn_core_base::jobs::queries::pending_dispatch_description(pending)
                };
                return Err(format!("{addressed_uri}: {condition}."));
            }
            RecipientJob::NeverRan { status } => {
                return Err(format!(
                    "{addressed_uri}: {status} without ever running, so there is no session to deliver to; address the issue's current execution instead, or file a new one."
                ));
            }
        }
    };
    Ok(Recipient::Live(ResolvedRecipient {
        entry,
        address,
        addressed_uri,
        job_id,
        run_id,
        db,
    }))
}

/// Resolve the target and every cc entry together, writing nothing. Each
/// failure is collected, so one refusal names every bad entry. A cc entry
/// that resolves to the sender is dropped and reported. Duplicate recipients
/// and recipients in another database remain refused.
async fn resolve_recipients(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target_address: Option<&DirectAddress>,
    target_uri: &str,
    cc: &[String],
) -> Result<Recipients, String> {
    let target = if let Some(address) = target_address {
        Some(
            resolve_recipient(
                orch,
                target_uri.to_string(),
                "target".to_string(),
                address.clone(),
            )
            .await,
        )
    } else {
        None
    };
    let mut recipients = Recipients::default();
    if cc.is_empty() {
        // A single recipient keeps the error text it has always had.
        if let Some(target) = target {
            match target? {
                Recipient::Live(recipient) => recipients.live.push(recipient),
                Recipient::IssueLog(log) => recipients.issue_logs.push(log),
            }
        }
        return Ok(recipients);
    }

    let sender_job = sender_job_id(orch, request).await;
    let mut failures: Vec<(String, String)> = Vec::new();
    if let Some(target) = target {
        match target {
            Ok(Recipient::Live(recipient)) => recipients.live.push(recipient),
            Ok(Recipient::IssueLog(log)) => recipients.issue_logs.push(log),
            Err(error) => failures.push((target_uri.to_string(), error)),
        }
    }
    for (index, entry) in cc.iter().enumerate() {
        let recipient = match resolve_cc_entry(orch, request, entry).await {
            Ok(address) => {
                resolve_recipient(orch, entry.clone(), format!("cc[{index}]"), address).await
            }
            Err(error) => Err(error),
        };
        let recipient = match recipient {
            Ok(Recipient::Live(recipient)) => recipient,
            Ok(Recipient::IssueLog(log)) => {
                recipients.issue_logs.push(log);
                continue;
            }
            Err(error) => {
                failures.push((entry.clone(), error));
                continue;
            }
        };
        if sender_job.as_deref() == Some(recipient.job_id.as_str()) {
            recipients
                .adjustments
                .push(cairn_common::adjustment::Adjustment::new(
                    format!("cc[{index}]"),
                    entry,
                    "dropped",
                    "this address is you, the sender",
                ));
            continue;
        }
        let resolved = &recipients.live;
        let same_job = resolved
            .iter()
            .find(|other| other.job_id == recipient.job_id);
        let refusal = if let Some(other) = same_job {
            Some(format!(
                "names the same recipient as {}; each recipient is named once",
                other.entry
            ))
        } else if resolved
            .first()
            .is_some_and(|target| !std::sync::Arc::ptr_eq(&target.db, &recipient.db))
        {
            Some(format!(
                "lives in a different database from {target_uri} (one of them is a team project), \
                 and one message is stored in one database; send it to {} separately",
                recipient.addressed_uri
            ))
        } else {
            None
        };
        match refusal {
            Some(reason) => failures.push((entry.clone(), reason)),
            None => recipients.live.push(recipient),
        }
    }
    if failures.is_empty() {
        return Ok(recipients);
    }
    let total = cc.len() + 1;
    let lines = failures
        .iter()
        .map(|(entry, reason)| format!("- {entry}: {}", reason.trim_end_matches('.')))
        .collect::<Vec<_>>()
        .join("\n");
    Err(format!(
        "{} of the {total} addresses cannot receive this message:\n{lines}\nNothing ran.",
        failures.len()
    ))
}

/// The sender's job, when the sender is an agent. A team agent's run lives in
/// its replica, so it is read from the database that owns the run.
async fn sender_job_id(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    let run_id = request.run_id.as_deref()?;
    let sender_db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    crate::messages::side_channel::job_id_for_run(&sender_db, run_id).await
}

/// A recipient ready to be written: resolved, its own mute applied, and then
/// the review rounds rule.
struct PlannedRecipient {
    recipient: ResolvedRecipient,
    wake: crate::orchestrator::attention_push::Wake,
    rounds: crate::execution::review_rounds::Rounds,
}

/// A direct message to one recipient.
#[allow(clippy::too_many_arguments)]
pub async fn append_direct_message(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    content: &str,
    escalate: bool,
) -> Result<String, String> {
    send_direct_message(
        orch,
        request,
        DirectSend {
            target: DirectAddress::new(project_key, issue_number, exec_seq, node_name, task_name),
            cc: &[],
            content,
            urgency: requested_urgency(escalate, None)?,
            mutation_key: None,
        },
    )
    .await
}

/// A direct message to one recipient on behalf of a team remote intent,
/// idempotent on the intent's id.
#[allow(clippy::too_many_arguments)]
pub async fn append_direct_message_for_remote_intent(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    content: &str,
    escalate: bool,
    intent_id: &str,
) -> Result<String, String> {
    send_direct_message(
        orch,
        request,
        DirectSend {
            target: DirectAddress::new(project_key, issue_number, exec_seq, node_name, task_name),
            cc: &[],
            content,
            urgency: requested_urgency(escalate, None)?,
            mutation_key: Some(intent_id),
        },
    )
    .await
}

/// The urgency a send asked for. `escalate` is `interrupt`, which forces a
/// wake through a mute; naming a different urgency beside it is refused.
/// Without either, a direct message steers.
pub fn requested_urgency(
    escalate: bool,
    urgency: Option<crate::messages::queued::DeliveryUrgency>,
) -> Result<crate::messages::queued::DeliveryUrgency, String> {
    use crate::messages::queued::DeliveryUrgency;
    match (escalate, urgency) {
        (true, Some(urgency)) if urgency != DeliveryUrgency::Interrupt => Err(format!(
            "escalate:true means urgency `interrupt`, but urgency `{}` was also given; give one",
            urgency.as_str()
        )),
        (true, _) => Ok(DeliveryUrgency::Interrupt),
        (false, urgency) => Ok(urgency.unwrap_or(DeliveryUrgency::Steer)),
    }
}

/// The canonical URI of a stored message, by its number, in the project whose
/// database holds it.
pub fn message_uri(project: &str, number: u64) -> String {
    cairn_uri::build_message_uri(project, number)
}

/// Record `content` once on the log of each resolved issue the send named, and
/// name every address that was redirected there. A failed record is reported
/// on its own line rather than failing a send that already delivered.
async fn record_on_issue_logs(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    content: &str,
    logs: &[IssueLogRecipient],
) -> Vec<Result<String, String>> {
    let mut lines = Vec::new();
    let mut recorded: Vec<(&str, i32)> = Vec::new();
    for log in logs {
        let issue = (log.address.project.as_str(), log.address.number);
        if !recorded.contains(&issue) {
            recorded.push(issue);
            lines.push(
                append_channel_record(
                    orch,
                    MessageAuthor::Mcp(request),
                    issue.0,
                    Some(issue.1),
                    content,
                    false,
                    None,
                )
                .await
                .map(|appended| appended.summary)
                .map_err(|error| {
                    format!(
                        "{}: not recorded on its issue's log: {error}",
                        log.addressed_uri
                    )
                }),
            );
            lines.push(Ok(successor_hint(issue.0, issue.1)));
        }
        lines.push(Ok(cairn_common::adjustment::Adjustment::new(
            log.location.clone(),
            log.addressed_uri.clone(),
            "its issue's message log",
            "a resolved issue's agents take no new messages",
        )
        .to_string()));
    }
    lines
}

/// Send one direct message to its target and every cc recipient.
///
/// Everything is resolved before anything is written, and any bad address
/// refuses the whole send. An address on a resolved issue is recorded on that
/// issue's log instead, once per issue, and the reply names it. Each live
/// recipient's own mute decides its wake; the
/// message row, one recipient row each, and one `direct:{id}` push each are
/// written in one transaction; recipients whose wake still wakes an idle agent
/// are nudged after commit.
pub async fn send_direct_message(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    send: DirectSend<'_>,
) -> Result<String, String> {
    let target_uri = send.target.uri();
    let mut recipients =
        resolve_recipients(orch, request, Some(&send.target), &target_uri, send.cc).await?;
    // Operator input to a thread belongs to its conversation, not the
    // peer inbox. Check every address before writing the prompt or its CC
    // copies. Outside clients and unverified callers keep direct delivery.
    if request.run_id.is_none()
        && !request.speaks_for_no_run()
        && send.mutation_key.is_none()
        && send.target.is_thread()
        && send.target.task.is_none()
    {
        let primary = recipients
            .live
            .iter()
            .position(|recipient| recipient.addressed_uri == target_uri)
            .ok_or_else(|| format!("{target_uri} did not resolve to a live thread session"))?;
        let target = recipients.live.remove(primary);
        let thread_id = target
            .db
            .query_opt_text("SELECT thread_id FROM jobs WHERE id = ?1", (target.job_id,))
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("{} has no thread session", target.addressed_uri))?;
        append_thread_message_at_urgency(
            orch,
            request,
            &send.target.project,
            &thread_id,
            send.content,
            send.urgency,
        )
        .await?;
        let copies = deliver_resolved_message(
            orch,
            request,
            send.content,
            send.urgency,
            DirectIdentity::Fresh,
            recipients,
        )
        .await?;
        let mut reply = format!("Appended message to {}", target.addressed_uri);
        if !copies.is_empty() {
            reply.push('\n');
            reply.push_str(&copies);
        }
        return Ok(reply);
    }
    let identity = match send.mutation_key {
        Some(key) => DirectIdentity::RemoteIntent(key),
        None => DirectIdentity::Fresh,
    };
    deliver_resolved_message(
        orch,
        request,
        send.content,
        send.urgency,
        identity,
        recipients,
    )
    .await
}

/// Append to a project or issue channel, and deliver an issue message to the
/// agent that acts on it.
///
/// The channel row is the record: the operator's issue view and any later
/// execution read it. An issue message is also delivered to the one agent of
/// the issue that acts on it ([`issue_reader`]), through the delivery a node
/// message takes ([`deliver_to_live`]), so its mutes, wait holds and wake
/// ladder apply unchanged; the reply names that agent and what it does with the
/// message now, or says that no agent of the issue will read it and why.
/// Explicit cc addresses get their own direct copy. Everything is resolved
/// before anything is written.
#[allow(clippy::too_many_arguments)]
pub async fn append_channel_message(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    number: Option<i32>,
    content: &str,
    cc: &[String],
    urgency: crate::messages::queued::DeliveryUrgency,
    dry_run: bool,
) -> Result<String, String> {
    let channel_uri = match number {
        Some(number) => format!("cairn://p/{project}/{number}/messages"),
        None => format!("cairn://p/{project}/messages"),
    };
    let recipients = resolve_recipients(orch, request, None, &channel_uri, cc).await?;
    // Check the channel too, before any delivery or board write.
    let db = orch.db.for_project(project).await;
    resolve_channel_id(&db, project, number).await?;
    let reader = match number {
        Some(number) => {
            Some(issue_reader(orch, request, &db, project, number, &recipients.live).await?)
        }
        None => None,
    };
    if dry_run {
        let mut preview = format!("Would append {} chars to {channel_uri}", content.len());
        if let Some(IssueReader::Agent { recipient, .. }) = &reader {
            preview.push_str(&format!(
                " and deliver it ({}) to {}",
                urgency.as_str(),
                recipient.addressed_uri
            ));
        }
        if !cc.is_empty() {
            preview.push_str(&format!(
                " and deliver cc ({}) to {}",
                urgency.as_str(),
                cc.join(", ")
            ));
        }
        return Ok(preview);
    }
    let reader_job_id = match &reader {
        Some(IssueReader::Agent { recipient, .. }) => Some(recipient.job_id.clone()),
        _ => None,
    };
    let appended = append_channel_record(
        orch,
        MessageAuthor::Mcp(request),
        project,
        number,
        content,
        true,
        reader_job_id.as_deref(),
    )
    .await?;
    let mut reply = appended.summary.clone();
    if let Some(reader) = reader.filter(|_| !appended.resolved) {
        if let Some(line) = deliver_to_issue_reader(
            orch,
            request,
            content,
            urgency,
            &appended.message_id,
            reader,
        )
        .await
        {
            reply.push('\n');
            reply.push_str(&line);
        }
        match appended.notified {
            0 => {}
            1 => reply.push_str(
                "\nOne other running agent of this issue also sees it as a side-channel notice at its next tool call.",
            ),
            n => reply.push_str(&format!(
                "\n{n} other running agents of this issue also see it as a side-channel notice at their next tool call."
            )),
        }
    }
    if cc.is_empty() {
        return Ok(reply);
    }
    match deliver_resolved_message(
        orch,
        request,
        content,
        urgency,
        DirectIdentity::Fresh,
        recipients,
    )
    .await
    {
        Ok(direct) => Ok(format!("{reply}\n{direct}")),
        Err(error) => Ok(format!(
            "{reply}\nThe channel append applied, but cc delivery did not finish successfully: {error}\nDo not repeat the channel append. Inspect the cc recipients' /messages before retrying a direct send."
        )),
    }
}

/// Who reads an issue-channel message beyond the channel itself, decided
/// before anything is written.
enum IssueReader {
    /// The issue is resolved; the channel reply already says nobody reads it.
    Resolved,
    /// The agent the message is delivered to, and what makes it that agent.
    Agent {
        recipient: ResolvedRecipient,
        role: &'static str,
    },
    /// The agent that would read it sent it.
    Sender { uri: String },
    /// The agent that would read it is a cc recipient, whose copy delivers it.
    Cc { uri: String, role: &'static str },
    /// The agent that would read it has no session yet, for the reason given.
    NotStarted { condition: String },
    /// No agent of the issue will read it.
    Nobody { reason: &'static str },
}

/// The one agent an issue-channel message is delivered to.
///
/// That is the agent that produced the issue's current reviewable output (an
/// open or drafted PR, or a plan or other output awaiting confirmation), the
/// same answer the review push uses, when it can take a turn. Otherwise it is
/// the newest top-level agent that is running, idle, held at a checkpoint, or
/// about to start. Earlier and sibling agents are never fanned out to: whoever
/// holds the issue's work is who acts on a message about it.
async fn issue_reader(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    project: &str,
    number: i32,
    cc: &[ResolvedRecipient],
) -> Result<IssueReader, String> {
    if resolved_issue(db, project, number).await?.is_some() {
        return Ok(IssueReader::Resolved);
    }
    let lookup_key = cairn_uri::canonical_project(project);
    let issue_id = db
        .query_all(
            "SELECT i.id FROM issues i JOIN projects p ON i.project_id = p.id
              WHERE p.key = ?1 AND i.number = ?2 LIMIT 1",
            params![lookup_key.as_str(), number],
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .next()
        .ok_or_else(|| format!("Issue {project}/{number} not found"))?;
    let Some((job_id, role)) = issue_reader_job(db, &issue_id).await? else {
        return Ok(IssueReader::Nobody {
            reason: no_reader_reason(db, &issue_id).await?,
        });
    };
    let uri = cairn_core_base::jobs::queries::home_uri_for_job(db, &job_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("the issue's agent (job {job_id}) has no address"))?;
    if sender_job_id(orch, request).await.as_deref() == Some(job_id.as_str()) {
        return Ok(IssueReader::Sender { uri });
    }
    if cc.iter().any(|recipient| recipient.job_id == job_id) {
        return Ok(IssueReader::Cc { uri, role });
    }
    let address = cairn_uri::parse_uri(&uri)
        .as_ref()
        .and_then(DirectAddress::from_resource)
        .ok_or_else(|| format!("{uri} is not an address a message can reach"))?;
    Ok(
        match resolve_recipient(orch, uri, "issue".to_string(), address).await {
            Ok(Recipient::Live(recipient)) => IssueReader::Agent { recipient, role },
            Ok(Recipient::IssueLog(_)) => IssueReader::Resolved,
            Err(condition) => IssueReader::NotStarted { condition },
        },
    )
}

/// [`issue_reader`]'s choice of job, and the phrase naming why it is that job.
async fn issue_reader_job(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Option<(String, &'static str)>, String> {
    use crate::messages::delivery::delivery_refusal;
    if let Some(job_id) =
        crate::orchestrator::lifecycle::resolve_producing_job_for_issue(db, issue_id).await?
    {
        if delivery_refusal(db, &job_id).await?.is_none() {
            return Ok(Some((
                job_id,
                "the agent that produced this issue's current reviewable output",
            )));
        }
    }
    let active = db
        .query_all(
            "SELECT j.id, j.status FROM jobs j
               JOIN executions e ON e.id = j.execution_id
              WHERE j.issue_id = ?1 AND j.parent_job_id IS NULL
                AND j.status IN ('running', 'idle', 'blocked', 'pending')
              ORDER BY e.seq DESC,
                       CASE j.status WHEN 'pending' THEN 1 ELSE 0 END,
                       j.created_at DESC, j.rowid DESC",
            params![issue_id],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    for (job_id, status) in active {
        if delivery_refusal(db, &job_id).await?.is_some() {
            continue;
        }
        let role = match status.as_str() {
            "blocked" => "this issue's agent, held at a checkpoint awaiting approval",
            "pending" => "this issue's next agent to start",
            _ => "this issue's active agent",
        };
        return Ok(Some((job_id, role)));
    }
    Ok(None)
}

/// Why no agent of an open issue reads its channel messages.
async fn no_reader_reason(db: &LocalDb, issue_id: &str) -> Result<&'static str, String> {
    let (executions, unsettled) = db
        .query_one(
            "SELECT (SELECT COUNT(*) FROM executions WHERE issue_id = ?1),
                    (SELECT COUNT(*) FROM jobs WHERE issue_id = ?1 AND parent_job_id IS NULL
                        AND status NOT IN ('cancelled', 'failed'))",
            params![issue_id],
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(if executions == 0 {
        "it has no execution"
    } else if unsettled == 0 {
        "every agent of it was cancelled or failed"
    } else {
        "none of its agents is running or holds open work (an open pull request, or a plan or other output awaiting confirmation)"
    })
}

/// Deliver an issue-channel message to its reader, and say who will read it.
/// `None` for a resolved issue, whose channel reply already says so.
async fn deliver_to_issue_reader(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    content: &str,
    urgency: crate::messages::queued::DeliveryUrgency,
    channel_message_id: &str,
    reader: IssueReader,
) -> Option<String> {
    Some(match reader {
        IssueReader::Resolved => return None,
        IssueReader::Agent { recipient, role } => {
            let uri = recipient.addressed_uri.clone();
            match deliver_to_live(
                orch,
                request,
                content,
                urgency,
                DirectIdentity::IssueChannelCopy(channel_message_id),
                vec![recipient],
            )
            .await
            {
                Ok(delivered) => match delivered.outcomes.into_iter().next() {
                    Some(outcome) => format!("Delivered to {uri}, {role}. {}", outcome.describe()),
                    None => format!("Delivered to {uri}, {role}."),
                },
                Err(error) => format!(
                    "It was not delivered to {uri}, {role}: {error}. It is recorded on the issue's channel for the operator and for any later execution."
                ),
            }
        }
        IssueReader::Sender { uri } => format!(
            "You ({uri}) are the agent of this issue its messages are delivered to, so no other agent was sent it directly."
        ),
        IssueReader::Cc { uri, role } => {
            format!("{uri}, {role}, receives it as a cc recipient.")
        }
        IssueReader::NotStarted { condition } => format!(
            "No agent of this issue has started to read this: {condition} It is recorded on the issue's channel, and that agent reads it among the issue's recent messages when its first turn starts."
        ),
        IssueReader::Nobody { reason } => format!(
            "No agent of this issue will read this: {reason}. It is recorded on the issue's channel for the operator and for any later execution."
        ),
    })
}

/// The id a direct message is stored under.
#[derive(Clone, Copy)]
enum DirectIdentity<'a> {
    Fresh,
    /// A team remote intent's id: the message id is stable, and a re-driven
    /// intent writes nothing twice.
    RemoteIntent(&'a str),
    /// The copy of issue-channel message `id` delivered to the issue's agent.
    /// Its id names the channel row, so that agent's channel catch-up skips the
    /// row it was already handed (`orchestrator::session`).
    IssueChannelCopy(&'a str),
}

impl DirectIdentity<'_> {
    fn message_id(self) -> String {
        match self {
            Self::Fresh => uuid::Uuid::new_v4().to_string(),
            Self::RemoteIntent(key) => format!("remote-intent-message:{key}"),
            Self::IssueChannelCopy(id) => {
                format!(
                    "{}{id}",
                    crate::orchestrator::session::ISSUE_CHANNEL_COPY_PREFIX
                )
            }
        }
    }

    fn idempotent(self) -> bool {
        matches!(self, Self::RemoteIntent(_))
    }
}

/// Deliver one message to its resolved recipients and record it on the logs of
/// the resolved issues it named, then say what became of each.
async fn deliver_resolved_message(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    content: &str,
    urgency: crate::messages::queued::DeliveryUrgency,
    identity: DirectIdentity<'_>,
    resolved: Recipients,
) -> Result<String, String> {
    if content.is_empty() {
        return Err("Message content cannot be empty".to_string());
    }
    let Recipients {
        live: recipients,
        issue_logs,
        adjustments,
    } = resolved;
    if recipients.is_empty() {
        // Every address is on a resolved issue: the logs are the whole send.
        return record_on_issue_logs(orch, request, content, &issue_logs)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map(|lines| cairn_common::adjustment::with_summary(lines.join("\n"), &adjustments));
    }
    let delivered = deliver_to_live(orch, request, content, urgency, identity, recipients).await?;

    let logged = record_on_issue_logs(orch, request, content, &issue_logs).await;
    let with_logs = |mut reply: String| {
        for line in &logged {
            reply.push('\n');
            reply.push_str(match line {
                Ok(line) | Err(line) => line,
            });
        }
        cairn_common::adjustment::with_summary(reply, &adjustments)
    };
    if delivered.outcomes.len() == 1 {
        let outcome = delivered
            .outcomes
            .into_iter()
            .next()
            .expect("one recipient");
        let label = outcome.address.short_label();
        return Ok(with_logs(direct_message_reply(&label, outcome.describe())));
    }
    let names = delivered
        .outcomes
        .iter()
        .map(|outcome| outcome.addressed_uri.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let mut reply = format!(
        "Sent direct message {} to {names}.",
        message_uri(&delivered.project_key, delivered.message_number)
    );
    for outcome in delivered.outcomes {
        let uri = outcome.addressed_uri.clone();
        reply.push_str(&format!("\n- {uri}: {}", outcome.describe()));
    }
    Ok(with_logs(reply))
}

/// One send's live recipients, delivered.
struct Delivered {
    project_key: String,
    message_number: u64,
    outcomes: Vec<DeliveredTo>,
}

/// What became of one live recipient's copy by the time the reply was due.
struct DeliveredTo {
    address: DirectAddress,
    addressed_uri: String,
    wake: RecipientWake,
    /// What the review rounds rule adds for the sender, when it applied.
    note: Option<String>,
}

impl DeliveredTo {
    /// The sender's sentence about this recipient: what it does with the
    /// message now, then anything the rounds rule adds.
    fn describe(self) -> String {
        let outcome = recipient_outcome(self.wake);
        match self.note {
            Some(note) => format!("{outcome} {note}"),
            None => outcome,
        }
    }
}

/// The one delivery of a direct message, whatever address the sender used: a
/// node's `/messages`, a cc line, or an issue channel's agent. Each
/// recipient's own mute decides its wake; the message row, one recipient row
/// each, and one `direct:{id}` push each are written in one transaction; and
/// recipients whose wake still wakes an idle agent are nudged after commit.
async fn deliver_to_live(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    content: &str,
    urgency: crate::messages::queued::DeliveryUrgency,
    identity: DirectIdentity<'_>,
    recipients: Vec<ResolvedRecipient>,
) -> Result<Delivered, String> {
    use crate::orchestrator::attention_push::{self, Boundary, Wake};

    let Some(first) = recipients.first() else {
        return Err("a direct message needs a recipient".to_string());
    };
    let project_key = first.address.project.clone();
    let project_key = project_key.as_str();
    let owning_db = first.db.clone();

    let content =
        crate::durable_content::normalize_text(orch, request, project_key, content).await?;
    let (sender_run_id, sender_name) = sender_context(&orch.db.local, request).await?;
    let requested_wake = delivery::direct_wake_for_urgency(urgency);
    // Mute is consulted on the direct's source axis (its sender), which is not in
    // the push key, so the shared `mute_downgrade` rule is applied here rather
    // than in the central issue-mute path inside `push`. A user sender is the
    // `user` source; an agent sender is a `peer` keyed by sender name. An
    // unverified sender and an enrolled outside agent are no user.
    let (source_kind, source_ref) = if request.run_id.is_none() && !request.speaks_for_no_run() {
        ("user", None)
    } else {
        ("peer", Some(sender_name.as_str()))
    };
    let mut planned = Vec::with_capacity(recipients.len());
    for recipient in recipients {
        crate::orchestrator::wakes::seed_default_job_subscriptions(&owning_db, &recipient.job_id)
            .await?;
        let wake = crate::orchestrator::wakes::mute_downgrade(
            &owning_db,
            &recipient.job_id,
            source_kind,
            source_ref,
            "message",
            requested_wake,
        )
        .await?;
        planned.push(PlannedRecipient {
            recipient,
            wake,
            rounds: crate::execution::review_rounds::Rounds::Untouched,
        });
    }

    let message_id = identity.message_id();
    let direct = cairn_attention::direct::NewDirect {
        cause: crate::models::WakeCause::Addressed,
        id: message_id.clone(),
        sender_run_id: sender_run_id.clone(),
        sender_name: sender_name.clone(),
        content: content.clone(),
        urgency: Some(urgency),
        created_at: chrono::Utc::now().timestamp(),
        sender_client: client_stamp(request),
        recipients: planned
            .iter()
            .map(|plan| cairn_attention::direct::NewRecipient {
                job_id: plan.recipient.job_id.clone(),
                run_id_at_send: plan.recipient.run_id.clone(),
                wake: Some(plan.wake),
            })
            .collect(),
    };
    let pushes: Vec<(String, String, Wake)> = planned
        .iter()
        .map(|plan| {
            (
                plan.recipient.job_id.clone(),
                plan.recipient.addressed_uri.clone(),
                plan.wake,
            )
        })
        .collect();
    let idempotent = identity.idempotent();
    let sender_job = sender_job_id(orch, request).await;
    // The review rounds rule settles each recipient's copy in the transaction
    // that writes it, so a round is counted, and a stop recorded, exactly when
    // the message that moved it is stored.
    let settled = owning_db
        .write(|conn| {
            let mut direct = direct.clone();
            let mut pushes = pushes.clone();
            let sender_job = sender_job.clone();
            Box::pin(async move {
                // A re-driven write of a message already stored settles nothing again.
                let stored = {
                    let mut rows = conn
                        .query(
                            "SELECT 1 FROM messages WHERE id = ?1",
                            cairn_db::turso::params![direct.id.as_str()],
                        )
                        .await?;
                    rows.next().await?.is_some()
                };
                let mut settled = Vec::with_capacity(pushes.len());
                for ((job_id, _, wake), recipient) in
                    pushes.iter_mut().zip(direct.recipients.iter_mut())
                {
                    let rounds = if stored {
                        crate::execution::review_rounds::Rounds::Untouched
                    } else {
                        crate::execution::review_rounds::settle_conn(
                            conn,
                            sender_job.as_deref(),
                            job_id,
                            *wake,
                        )
                        .await?
                    };
                    *wake = rounds.wake(*wake);
                    recipient.wake = Some(*wake);
                    settled.push(rounds);
                }
                cairn_attention::direct::insert_direct_message_conn(
                    conn,
                    &direct,
                    cairn_attention::direct::OnExisting::Verify,
                )
                .await?;
                // Direct messages ride the attention push queue (CAIRN-1900):
                // one non-collapsing push per recipient keyed
                // `direct:{message_id}`, ref'd to the addressed conversation
                // surface. The message text resolves from the durable row at
                // drain.
                let key = attention_push::direct_push_key(&direct.id, None);
                for (job_id, addressed_uri, wake) in &pushes {
                    if idempotent {
                        let mut rows = conn
                            .query(
                                "SELECT 1 FROM attention_pushes WHERE recipient=?1 AND key=?2 LIMIT 1",
                                cairn_db::turso::params![job_id.as_str(), key.as_str()],
                            )
                            .await?;
                        if rows.next().await?.is_some() {
                            continue;
                        }
                    }
                    attention_push::push_fingerprinted_conn(
                        conn,
                        job_id,
                        addressed_uri,
                        *wake,
                        Boundary::Event,
                        &key,
                        None,
                        false,
                    )
                    .await?;
                }
                Ok(settled)
            })
        })
        .await
        .map_err(|error| format!("Failed to send message: {error}"))?;
    for (plan, rounds) in planned.iter_mut().zip(settled) {
        plan.wake = rounds.wake(plan.wake);
        plan.rounds = rounds;
    }

    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "messages", "action": "insert"}),
    );
    orch.notifier.emit_change("attention_pushes");

    // A message that just stopped review wakes nothing itself, but the stop
    // notice written beside it does: the reviewer owes the filer its hand-off.
    for plan in &planned {
        if matches!(
            plan.rounds,
            crate::execution::review_rounds::Rounds::Stopped { now: true, .. }
        ) {
            let orch = orch.clone();
            let job_id = plan.recipient.job_id.clone();
            tokio::task::spawn_blocking(move || {
                if let Err(error) = delivery::nudge_job_for_urgency(
                    &orch,
                    &job_id,
                    crate::messages::queued::DeliveryUrgency::Steer,
                ) {
                    log::warn!("review stop notice wake for {job_id} failed: {error}");
                }
            });
        }
    }
    let message_number = cairn_db::storage::address_numbers::number_of(
        &owning_db,
        cairn_db::storage::address_numbers::Numbered::Message,
        None,
        &message_id,
    )
    .await?
    .ok_or_else(|| format!("message {message_id} was stored without a number"))?;

    // Sender resolution routes to the database that owns the sender's run (a team
    // agent's run lives in its replica, not the private DB).
    let sender_uri = match sender_run_id.as_deref() {
        Some(run_id) => {
            let sender_db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
                .await
                .unwrap_or_else(|_| orch.db.local.clone());
            match crate::messages::side_channel::job_id_for_run(&sender_db, run_id).await {
                Some(job_id) => delivery::node_uri_for_job(&sender_db, &job_id).await,
                None => None,
            }
        }
        None => None,
    };

    // The operator's message to a child node leaves every derived watcher of that
    // node's issue a passive catch-up push (CAIRN-1894, CAIRN-3342): the watcher
    // is the one participant who would otherwise never see the operator intervene.
    // A sender with a run is an agent, and agent traffic inside a child is the
    // child's own business. External run-less callers are stamped at the
    // bearer boundary and excluded here, as they are from the user mute source
    // above. In-process operator messages may still have no origin; requiring
    // the channels-only desktop stamp would drop their watcher catch-ups.
    if sender_run_id.is_none() && !request.speaks_for_no_run() {
        for plan in &planned {
            let addressed_uri = &plan.recipient.addressed_uri;
            match crate::orchestrator::attention_delivery::create_catchup_pushes_for_watchers(
                &owning_db,
                addressed_uri,
                &message_id,
            )
            .await
            {
                Ok(created) if created > 0 => orch.notifier.emit_change("attention_pushes"),
                Ok(_) => {}
                Err(error) => {
                    log::warn!("catch-up push creation for {addressed_uri} failed: {error}")
                }
            }
        }
    }

    // Nudge only when the effective wake still wakes an idle recipient. A muted
    // source was downgraded to `Passive` and rides along on the recipient's next
    // run. `nudge_job_for_urgency` is the shared resume ladder, and it finds
    // this message by its stored row: an idle recipient resumes and drains the
    // push; at `steer` or `interrupt`, a recipient in the middle of calls or
    // parked on work that runs on by itself has that work set aside (its batches
    // detached, its waits ended, its tasks left running) and reads the message
    // now; an `interrupt` to a recipient that is only generating interrupts the
    // turn without cancelling its work; any other self-suspended recipient is
    // held and the direct rides along when its own work resolves. The message
    // row and push are durable either way, so the send succeeds and the reply
    // says which of these happened.
    //
    // The message is already stored, so no wake may hold the reply: resuming an
    // idle recipient runs its whole launch funnel, which has taken minutes and
    // pushed the sender's call past its callback ceiling. Every wake runs on its
    // own blocking thread, all at once, and the reply waits for them only until
    // `WAKE_REPLY_BOUND`; one still running then carries on detached.
    //
    // A recipient parked on a resume gate is answered first: a message from
    // someone who may confirm that gate (the operator, or the issue's gate
    // owner) ends the gate's `write` call with `changes_requested`, at any
    // waking urgency, and the message arrives in the resumed turn's briefing.
    let from = sender_uri.unwrap_or_else(|| sender_name.clone());
    let operator_sender = sender_run_id.is_none() && !request.speaks_for_no_run();
    let mut answers_gate = Vec::with_capacity(planned.len());
    for plan in &planned {
        answers_gate.push(
            plan.wake.wakes_idle()
                && crate::execution::gates::resume_gate::may_answer(
                    orch,
                    &plan.recipient.job_id,
                    sender_run_id.as_deref(),
                    operator_sender,
                )
                .await,
        );
    }
    let wakes: Vec<Option<tokio::task::JoinHandle<_>>> = planned
        .iter()
        .zip(answers_gate)
        .map(|(plan, answers_gate)| {
            plan.wake.wakes_idle().then(|| {
                let orch = orch.clone();
                let job_id = plan.recipient.job_id.clone();
                let addressed_uri = plan.recipient.addressed_uri.clone();
                let message = delivery::MessageRef {
                    from: from.clone(),
                    message_id: message_id.clone(),
                };
                let message_id = message_id.clone();
                tokio::task::spawn_blocking(move || {
                    let outcome = match answers_gate
                        .then(|| {
                            crate::execution::gates::resume_gate::answer_with_feedback(
                                &orch, &job_id, &message,
                            )
                        })
                        .flatten()
                    {
                        Some(answered) => Ok(answered),
                        None => delivery::nudge_job_for_urgency(&orch, &job_id, urgency),
                    };
                    match &outcome {
                        Ok(outcome) => log::debug!(
                            "direct message {message_id} wake for {addressed_uri}: {outcome:?}"
                        ),
                        Err(error) => log::warn!(
                            "direct message {message_id} wake for {addressed_uri} failed: {error}"
                        ),
                    }
                    outcome
                })
            })
        })
        .collect();
    let reply_due = tokio::time::Instant::now() + WAKE_REPLY_BOUND;
    let mut outcomes: Vec<DeliveredTo> = Vec::with_capacity(planned.len());
    for (plan, wake) in planned.iter().zip(wakes) {
        let note = plan.rounds.sender_note();
        let wake = match wake {
            // Stopped review, not a mute, kept it from waking; the note says so.
            None if matches!(
                plan.rounds,
                crate::execution::review_rounds::Rounds::Stopped { .. }
            ) =>
            {
                RecipientWake::ReviewStopped
            }
            // A wake below the one asked for is a mute; a sender who asked
            // for a non-waking urgency was not muted by anyone.
            None if plan.wake >= requested_wake => {
                RecipientWake::Settled(Ok(delivery::NudgeOutcome::NotWaking))
            }
            None => RecipientWake::Muted,
            Some(mut wake) => match tokio::time::timeout_at(reply_due, &mut wake).await {
                Ok(Ok(outcome)) => RecipientWake::Settled(outcome),
                Ok(Err(error)) => {
                    RecipientWake::Settled(Err(format!("the wake did not finish: {error}")))
                }
                Err(_) => {
                    log::info!(
                        "direct message {message_id} wake for {} outlived the reply bound ({}s); it continues detached",
                        plan.recipient.addressed_uri,
                        WAKE_REPLY_BOUND.as_secs()
                    );
                    RecipientWake::InProgress
                }
            },
        };
        outcomes.push(DeliveredTo {
            address: plan.recipient.address.clone(),
            addressed_uri: plan.recipient.addressed_uri.clone(),
            wake,
            note,
        });
    }
    Ok(Delivered {
        project_key: project_key.to_string(),
        message_number,
        outcomes,
    })
}

/// How long a direct message's reply waits on its recipients' wakes. Every
/// rung of the wake ladder but a resume reads a few rows and settles well
/// inside it, so the reply still says what each recipient does now; a resume
/// that outlives it is reported as in progress.
const WAKE_REPLY_BOUND: std::time::Duration = std::time::Duration::from_secs(3);

/// What became of one recipient's wake by the time the reply was due.
enum RecipientWake {
    /// The recipient muted the sender, so nothing was woken.
    Muted,
    /// Review rounds are spent, so nothing was woken; the rounds note says why.
    ReviewStopped,
    Settled(Result<delivery::NudgeOutcome, String>),
    /// The wake was still running when the reply was due, and carries on.
    InProgress,
}

/// What the sender of a direct message is told: that it was sent, and what the
/// recipient does with it now.
fn direct_message_reply(recipient_label: &str, outcome: String) -> String {
    format!("Sent direct message to {recipient_label}. {outcome}")
}

/// One recipient's half of the reply: what it does with the message now.
fn recipient_outcome(wake: RecipientWake) -> String {
    use delivery::NudgeOutcome;
    let wake = match wake {
        RecipientWake::Muted => {
            return "The recipient muted you; it will read this on its next turn.".to_string()
        }
        RecipientWake::ReviewStopped => {
            return "It was stored without waking the reviewer.".to_string()
        }
        RecipientWake::InProgress => {
            return "It is being woken to read your message; the message is stored and stays \
                    queued until it does, so there is no need to send it again."
                .to_string()
        }
        RecipientWake::Settled(outcome) => outcome,
    };
    match wake {
        Err(error) => format!("The wake failed: {error}; the message stays queued."),
        Ok(NudgeOutcome::NotWaking) => {
            "It was sent passively and wakes nothing; the recipient will read it on its next turn."
                .to_string()
        }
        Ok(NudgeOutcome::Refused(refusal)) => format!(
            "It cannot take a turn: {}; the message stays queued.",
            refusal.describe()
        ),
        Ok(NudgeOutcome::QueuedForActiveTurn) => {
            "Your message is queued. The recipient currently has an active turn; delivery is not \
             yet confirmed."
                .to_string()
        }
        Ok(NudgeOutcome::Interrupted) => {
            "Its turn was interrupted and it is resuming with your message.".to_string()
        }
        Ok(NudgeOutcome::Steered {
            calls,
            detached,
            kept,
            ended_waits,
            set_aside_tasks,
        }) if !(detached.is_empty() && ended_waits.is_empty() && set_aside_tasks.is_empty()) => {
            let quoted = |items: &[String]| {
                items
                    .iter()
                    .map(|item| format!("`{item}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let mut set_aside = Vec::new();
            if !detached.is_empty() {
                set_aside.push(format!(
                    "its `run` call was answered early with its batch's handle ({}), and the \
                     batch carries on where it was, queued or running",
                    quoted(&detached)
                ));
            }
            if !ended_waits.is_empty() {
                set_aside.push(format!("its wait ({}) ended", ended_waits.join(", ")));
            }
            if !set_aside_tasks.is_empty() {
                set_aside.push(format!(
                    "its call waiting on its sub-agent tasks ({}) answered early, and they keep \
                     running",
                    quoted(&set_aside_tasks)
                ));
            }
            let mut outcome = format!(
                "It was in the middle of its own work, which was set aside so your message \
                 reaches it now: {}. Nothing was cancelled; each result reaches the recipient \
                 as a notice when it settles.",
                set_aside.join("; ")
            );
            let answered =
                detached.len() + ended_waits.len() + usize::from(!set_aside_tasks.is_empty());
            if !kept.is_empty() {
                outcome.push_str(&format!(
                    " It is also in {}; it reads your message once that returns. If it never \
                     returns, stop the node with action:\"stop\".",
                    describe_unsteered(&kept)
                ));
            } else if calls.len() > answered {
                outcome.push_str(&format!(
                    " It also has other calls open ({}), and it reads your message once those \
                     return. If they never return, stop the node with action:\"stop\".",
                    calls.join(", ")
                ));
            } else {
                outcome.push_str(" It is resuming with your message.");
            }
            outcome
        }
        Ok(NudgeOutcome::Steered { kept, .. }) if !kept.is_empty() => format!(
            "It is in {}. It reads your message when that call returns, and nothing it has \
             running was cancelled. If that is longer than you can wait, stop the node with \
             action:\"stop\".",
            describe_unsteered(&kept)
        ),
        Ok(NudgeOutcome::Steered { calls, .. }) if calls.is_empty() => {
            "It is in the middle of its own work; it reads your message at its next tool \
             boundary, and nothing it has running was cancelled. If it never gets there, \
             stop the node with action:\"stop\"."
                .to_string()
        }
        Ok(NudgeOutcome::Steered { calls, .. }) => format!(
            "It is in the middle of a tool call ({}); it reads your message when that call \
             returns, and nothing it has running was cancelled. If the call never returns, \
             stop the node with action:\"stop\".",
            calls.join(", ")
        ),
        Ok(NudgeOutcome::Resumed) => {
            "A turn was dispatched for it, carrying your message.".to_string()
        }
        Ok(NudgeOutcome::SupersededWait { labels }) => format!(
            "It was parked on its own {}, which was set aside: it is resuming with your message, \
             any batch it waited on keeps running, and that batch's result reaches it as a \
             notice.",
            labels.join(", ")
        ),
        Ok(NudgeOutcome::SetAsideTasks { tasks }) => format!(
            "It was parked on its sub-agent tasks ({}), which keep running: it is resuming with \
             your message, and their results reach it as a notice.",
            tasks
                .iter()
                .map(|task| format!("`{task}`"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Ok(NudgeOutcome::Held(hold)) => {
            format!("It has not started a turn: {}.", hold.render())
        }
        Ok(NudgeOutcome::Declined(reason)) => {
            format!("It was not woken: {reason}; the message stays queued.")
        }
    }
}

/// The open `run` calls a steered message could not answer early, as one clause.
fn describe_unsteered(kept: &[crate::messages::delivery::UnsteeredCall]) -> String {
    let now_ms = chrono::Utc::now().timestamp_millis();
    kept.iter()
        .map(|call| call.describe(now_ms))
        .collect::<Vec<_>>()
        .join(", and ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::delivery::{NudgeOutcome, UnsteeredCall};

    /// When a steered message reaches nothing, the sender learns which call holds
    /// the message, why it was not answered early, and how long it has run,
    /// rather than only that the message waits for the call.
    #[test]
    fn an_escalation_that_steers_nothing_names_the_call_its_reason_and_its_age() {
        let since_ms = chrono::Utc::now().timestamp_millis() - 50 * 60_000;
        let reply = recipient_outcome(RecipientWake::Settled(Ok(NudgeOutcome::Steered {
            calls: vec!["run".into()],
            detached: Vec::new(),
            kept: vec![UnsteeredCall {
                label: "slow review".into(),
                why: "its batch runs inside Cairn on the runner".into(),
                queued: false,
                since_ms,
            }],
            ended_waits: Vec::new(),
            set_aside_tasks: Vec::new(),
        })));
        assert!(
            reply.starts_with(
                "It is in a `run` call (`slow review`) whose batch has been running for 50m "
            ),
            "{reply}"
        );
        assert!(
            reply.contains(
                "which was not answered early because its batch runs inside Cairn on the runner. \
                 It reads your message when that call returns"
            ),
            "{reply}"
        );
        assert!(reply.contains("action:\"stop\""), "{reply}");
    }
}
