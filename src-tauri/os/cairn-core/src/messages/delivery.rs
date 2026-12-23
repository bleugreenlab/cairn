pub use cairn_attention::direct::{
    direct_wake_for_urgency, insert_system_direct_push_conn,
    insert_system_direct_push_with_key_conn,
};

#[cfg(test)]
use crate::fleet::ListenerFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use crate::fleet::QueueTestingFleetExt as _;
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::routing::{owning_db_for_job, owning_db_for_run};
use cairn_core_base::storage::{run_db_blocking, DbError, LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadSender<'a> {
    Operator {
        name: &'a str,
    },
    AuthenticatedOperator {
        name: &'a str,
        principal: &'a cairn_common::identity::PrincipalRef,
        source: Option<&'a cairn_db::operator_deliveries::OperatorSource>,
    },
    RemoteOperator {
        name: &'a str,
        appearance: &'a cairn_common::identity::AppearanceSnapshot,
    },
    Peer {
        run_id: &'a str,
        name: &'a str,
    },
    Unverified,
    Route {
        route_id: &'a str,
        uri: &'a str,
    },
    System {
        name: &'a str,
        uri: &'a str,
    },
    Client {
        uri: &'a str,
        stamp: &'a cairn_attention::direct::ClientStamp,
    },
}

impl<'a> ThreadSender<'a> {
    pub fn from_parts(run_id: Option<&'a str>, name: &'a str) -> Self {
        match run_id {
            Some(run_id) => Self::Peer { run_id, name },
            None if name == crate::messages::render::UNVERIFIED_LOCAL_SENDER => Self::Unverified,
            None => Self::Operator { name },
        }
    }

    fn run_id(self) -> Option<&'a str> {
        match self {
            Self::Peer { run_id, .. } => Some(run_id),
            _ => None,
        }
    }

    fn client_stamp(self) -> Option<&'a cairn_attention::direct::ClientStamp> {
        match self {
            Self::Client { stamp, .. } => Some(stamp),
            _ => None,
        }
    }

    fn name(self) -> String {
        match self {
            Self::Operator { name }
            | Self::AuthenticatedOperator { name, .. }
            | Self::RemoteOperator { name, .. }
            | Self::Peer { name, .. }
            | Self::System { name, .. } => name.to_string(),
            Self::Client { uri, .. } => uri.to_string(),
            Self::Unverified => crate::messages::render::UNVERIFIED_LOCAL_SENDER.to_string(),
            Self::Route { route_id, .. } => format!("route:{route_id}"),
        }
    }
}

pub async fn append_thread_message(
    orch: &Orchestrator,
    db: &LocalDb,
    thread_id: &str,
    sender: ThreadSender<'_>,
    content: &str,
    urgency: DeliveryUrgency,
) -> Result<String, String> {
    let sender_name = sender.name();
    let sender_name = sender_name.as_str();
    if content.is_empty() {
        return Err("Message content cannot be empty".into());
    }
    if !crate::threads::thread_is_active(db, thread_id).await? {
        return Err(format!(
            "Thread is closed and cannot receive messages: {thread_id}. Reopen it to resume the conversation."
        ));
    }
    let job_id = crate::threads::ensure_thread_session(db, thread_id).await?;
    let operator_author = match sender {
        ThreadSender::AuthenticatedOperator {
            principal, source, ..
        } => Some(Some((principal, source))),
        ThreadSender::RemoteOperator { appearance, .. } => {
            Some(Some((appearance.principal(), None)))
        }
        ThreadSender::Operator { .. } | ThreadSender::Unverified => Some(None),
        _ => None,
    };
    let message_id = if let Some(author) = operator_author {
        cairn_core_base::messages::insert_operator_thread_message(
            db,
            thread_id,
            &job_id,
            sender_name,
            content,
            match sender {
                ThreadSender::RemoteOperator { appearance, .. } => Some(appearance),
                _ => None,
            },
            author,
        )
        .await?
        .id
    } else {
        cairn_core_base::messages::insert_message_stamped(
            db,
            &crate::models::ChannelType::Thread,
            Some(thread_id),
            sender.run_id(),
            sender_name,
            content,
            sender.client_stamp(),
        )?
        .id
    };
    use crate::orchestrator::wakes::{WakeDelivery, WakeEvent, WakeSource};
    let (source, detail_uri) = match sender {
        ThreadSender::Operator { .. }
        | ThreadSender::AuthenticatedOperator { .. }
        | ThreadSender::RemoteOperator { .. } => (WakeSource::User, Some(message_id.clone())),
        ThreadSender::Peer { run_id, .. } => (
            WakeSource::Peer {
                reference: Some(run_id.to_string()),
            },
            None,
        ),
        ThreadSender::Unverified => (WakeSource::Peer { reference: None }, None),
        ThreadSender::Client { uri, .. } => (
            WakeSource::Peer {
                reference: Some(uri.to_string()),
            },
            None,
        ),
        ThreadSender::Route { uri, .. } | ThreadSender::System { uri, .. } => (
            WakeSource::Peer {
                reference: Some(uri.to_string()),
            },
            None,
        ),
    };
    crate::orchestrator::wakes::route_wake(
        orch,
        WakeEvent {
            source,
            fact_kind: "message".to_string(),
            detail_uri,
            delivery: WakeDelivery::Targeted {
                subscriber_job_id: job_id,
                subscription_id: None,
                sender_name: Some(sender_name.to_string()),
                message: content.to_string(),
                input_message_id: matches!(sender, ThreadSender::Unverified)
                    .then(|| message_id.clone()),
                reporter_uri: match sender {
                    ThreadSender::System { uri, .. } => Some(uri.to_owned()),
                    _ => None,
                },
            },
            urgency,
            muted: crate::orchestrator::wakes::MutedDelivery::Drop,
            fact_key: None,
        },
    )
    .await?;
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table":"messages", "action":"insert", "threadId":thread_id}),
    );
    let thread_change = crate::notify::thread_db_change_for_id(db, thread_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", thread_change);
    Ok(message_id)
}

pub fn latest_run_for_job(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { latest_run_for_job_async(db, &job_id).await })
        .ok()
        .flatten()
}

pub async fn latest_run_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<String>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;
            cairn_core_base::storage::next_text(&mut rows, 0).await
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) async fn head_turn_active(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM turns
                     WHERE job_id = ?1 AND state IN ('pending', 'running')",
                    params![job_id.as_str()],
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("missing turn count".to_string()))?;
            Ok(row.i64(0)? > 0)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

fn session_refuses_turns_sync(db: &LocalDb, job_id: &str) -> bool {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        Ok::<_, String>(crate::execution::jobs::current_session_refuses_turns(db, &job_id).await)
    })
    .unwrap_or(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryRefusal {
    WorkflowRuntime,
    DormantThread,
    Superseded,
    SessionRefusesTurns,
    Cancelled,
}

impl DeliveryRefusal {
    pub fn describe(self) -> &'static str {
        match self {
            Self::WorkflowRuntime => "it is a workflow script, which takes no turns",
            Self::DormantThread => "its thread is closed",
            Self::Superseded => "its execution was superseded",
            Self::Cancelled => "it is cancelled",
            Self::SessionRefusesTurns => "its session is closed",
        }
    }
}

pub(crate) async fn delivery_refusal(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<DeliveryRefusal>, String> {
    let (status, agent_config_id) = db
        .read(|conn| {
            let job_id = job_id.to_string();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status, agent_config_id FROM jobs WHERE id = ?1",
                        params![job_id.as_str()],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => (row.opt_text(0)?, row.opt_text(1)?),
                    None => (None, None),
                })
            })
        })
        .await
        .map_err(|error| format!("failed to read job {job_id}: {error}"))?;
    if crate::execution::jobs::is_workflow_agent_config(agent_config_id.as_deref()) {
        return Ok(Some(DeliveryRefusal::WorkflowRuntime));
    }
    if crate::threads::is_dormant_thread_session(db, job_id).await {
        return Ok(Some(DeliveryRefusal::DormantThread));
    }
    let fence = crate::execution::canonical::fence_for_job(db, job_id)
        .await
        .map_err(|error| format!("failed to read canonical lineage for job {job_id}: {error}"))?;
    if fence.is_superseded() {
        return Ok(Some(DeliveryRefusal::Superseded));
    }
    if crate::execution::jobs::current_session_refuses_turns(db, job_id).await {
        return Ok(Some(DeliveryRefusal::SessionRefusesTurns));
    }
    if status.as_deref() == Some("cancelled") {
        return Ok(Some(DeliveryRefusal::Cancelled));
    }
    Ok(None)
}

pub(crate) fn head_turn_active_sync(db: &LocalDb, job_id: &str) -> bool {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { head_turn_active(db, &job_id).await }).unwrap_or(false)
}

pub(crate) const SELF_SUSPEND_REASONS: [&str; 5] = [
    "user_input",
    "permission",
    "dependency_wait",
    "wait",
    "provider_limit",
];

fn is_self_suspend_reason(reason: &str) -> bool {
    SELF_SUSPEND_REASONS.contains(&reason)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectQueueDisposition {
    QueuedOrPresent,
    Undeliverable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadTurn {
    Idle,
    Live,
    SelfSuspended,
}

impl HeadTurn {
    pub(crate) fn mid_work_reason(self) -> Option<&'static str> {
        match self {
            HeadTurn::Idle => None,
            HeadTurn::Live => Some("its head turn is still live (the agent already resumed)"),
            HeadTurn::SelfSuspended => Some("it is self-suspended on its own pending work"),
        }
    }

    pub(crate) fn is_self_suspended(self) -> bool {
        matches!(self, HeadTurn::SelfSuspended)
    }
}

async fn head_turn(db: &LocalDb, job_id: &str) -> Result<HeadTurn, String> {
    Ok(head_turn_row(db, job_id)
        .await?
        .map_or(HeadTurn::Idle, |row| row.classify()))
}

struct HeadTurnRow {
    id: String,
    state: String,
    yield_reason: Option<String>,
    run_id: Option<String>,
}

impl HeadTurnRow {
    fn classify(&self) -> HeadTurn {
        match self.state.as_str() {
            "yielded" if self.self_suspend_reason().is_some() => HeadTurn::SelfSuspended,
            "yielded" | "running" | "pending" => HeadTurn::Live,
            _ => HeadTurn::Idle,
        }
    }

    fn self_suspend_reason(&self) -> Option<crate::models::TurnYieldReason> {
        if self.state != "yielded" {
            return None;
        }
        self.yield_reason
            .as_deref()
            .filter(|reason| is_self_suspend_reason(reason))?
            .parse()
            .ok()
    }
}

async fn head_turn_row(db: &LocalDb, job_id: &str) -> Result<Option<HeadTurnRow>, String> {
    // WHY: Old and future yield tags must not prevent classification of a stored head.
    db.query_opt(
        format!(
            "SELECT ht.id, ht.state, ht.yield_reason, ht.run_id
             FROM jobs j {}
             WHERE j.id = ?1 AND ht.id IS NOT NULL",
            cairn_core_base::jobs::queries::JOB_HEAD_JOIN_SQL
        ),
        (job_id.to_string(),),
        |row| {
            Ok(HeadTurnRow {
                id: row.text(0)?,
                state: row.text(1)?,
                yield_reason: row.opt_text(2)?,
                run_id: row.opt_text(3)?,
            })
        },
    )
    .await
    .map_err(|e| e.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Hold {
    Wait {
        labels: Vec<String>,
        supersedable: bool,
        notes: Vec<String>,
        since: Option<i64>,
        bound: Option<WaitBound>,
    },
    Tasks {
        pending: i64,
    },
    Queue,
    Question,
    Permission,
    ProviderLimit {
        retry_not_before: Option<i64>,
        gate: Option<ProviderLimitGate>,
    },
    Continue,
    NoSupply {
        subject: String,
        integration_update_reason: Option<String>,
        retry_not_before: Option<i64>,
        account: Option<String>,
        recheck_at: Option<i64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitBound {
    pub kind: WaitBoundKind,
    pub at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitBoundKind {
    Until,
    Timeout,
    Ceiling,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderLimitGate {
    ToolInFlight,
    LaunchFailed,
    UndeclaredReset,
    AuthenticationRequired,
}

impl ProviderLimitGate {
    pub(crate) fn from_resume_gate(gate: &str) -> Self {
        use crate::orchestrator::wakes::{
            RESUME_GATE_AUTHENTICATION_REQUIRED, RESUME_GATE_TOOL_IN_FLIGHT,
            RESUME_GATE_UNDECLARED_RESET,
        };
        match gate {
            RESUME_GATE_TOOL_IN_FLIGHT => Self::ToolInFlight,
            RESUME_GATE_UNDECLARED_RESET => Self::UndeclaredReset,
            RESUME_GATE_AUTHENTICATION_REQUIRED => Self::AuthenticationRequired,
            _ => Self::LaunchFailed,
        }
    }
}

impl Hold {
    pub fn render(&self) -> String {
        match self {
            Hold::Queue => "it is queued; it reads this when it starts".into(),
            Hold::Wait {
                labels,
                supersedable: true,
                notes,
                since,
                bound,
            } => format!(
                "it is parked on its own {}{}; it reads this when that wait resolves or the operator resumes it, and a steered message reaches it now, leaving any batch it waits on running{}",
                Self::calls(labels),
                Self::wait_timing_clause(*since, *bound, labels.len() > 1),
                Self::notes(notes)
            ),
            Hold::Wait {
                labels,
                notes,
                since,
                bound,
                ..
            } => format!(
                "it is parked on its own {}{}, which is work in flight; it reads this when that call resolves or the operator resumes it{}",
                Self::calls(labels),
                Self::wait_timing_clause(*since, *bound, labels.len() > 1),
                Self::notes(notes)
            ),
            Hold::Tasks { pending } if *pending > 0 => format!(
                "it is waiting on {pending} sub-agent task{} of its own; it reads this when they return or the operator resumes it, and a steered message reaches it now, leaving the tasks running",
                if *pending == 1 { "" } else { "s" }
            ),
            Hold::Tasks { .. } => {
                "it is waiting on its own dependencies; it reads this when they resolve or the operator resumes it, and a steered message reaches it now, leaving them running".into()
            }
            Hold::Question => {
                "it is waiting for the operator to answer its question; it reads this once the question is answered".into()
            }
            Hold::Permission => {
                "it is waiting for the operator to decide its permission request; it reads this once the request is decided".into()
            }
            Hold::ProviderLimit {
                gate: Some(ProviderLimitGate::ToolInFlight),
                ..
            } => {
                "it is held after a provider usage limit that landed while a tool call had no recorded result; it does not resume by itself, because resuming could run that call twice, so it reads this once the operator continues it".into()
            }
            Hold::ProviderLimit {
                gate: Some(ProviderLimitGate::LaunchFailed),
                ..
            } => {
                "it is held after a provider usage limit, and every automatic resume since has failed; it reads this once the operator continues it".into()
            }
            Hold::ProviderLimit {
                gate: Some(ProviderLimitGate::UndeclaredReset),
                ..
            } => {
                "it is held after a provider usage limit that named no reset time; it reads this once the operator continues it".into()
            }
            Hold::ProviderLimit {
                gate: Some(ProviderLimitGate::AuthenticationRequired),
                ..
            } => {
                "it is held because the provider's CLI is signed out; it reads this once the operator signs in and continues it".into()
            }
            Hold::ProviderLimit {
                retry_not_before: Some(at),
                gate: None,
            } => format!(
                "it is held for a provider usage limit until {}; it reads this when the limit resets, when an account that can serve it is added or signed in, or when the operator resumes it sooner",
                Self::time(*at)
            ),
            Hold::ProviderLimit {
                retry_not_before: None,
                gate: None,
            } => format!(
                "it is held for a provider usage limit with no known reset time; it re-checks every {} minutes, and sooner when an account is added or signed in, and reads this when the limit clears or the operator resumes it",
                crate::orchestrator::wakes::SUPPLY_RECHECK_SECS / 60
            ),
            Hold::Continue => {
                "its last turn stopped with a tool call that may already have run (or its retries ended); it waits for the operator's Continue, and this message stays queued until then".into()
            }
            Hold::NoSupply { subject, .. }
                if subject.starts_with(crate::backends::codex::THREAD_OWNERSHIP_HOLD_PREFIX) =>
            {
                "it is waiting for its Codex thread to become available, and reads this once it resumes".into()
            }
            Hold::NoSupply {
                integration_update_reason: Some(reason),
                ..
            } => format!("{reason}; it reads this message once it can launch"),
            Hold::NoSupply {
                subject,
                retry_not_before,
                account,
                recheck_at,
                ..
            } => {
                let retry = match (retry_not_before, account) {
                    (Some(at), Some(account)) => format!(
                        "it retries at {} (the soonest reset, on {account})",
                        Self::time(*at)
                    ),
                    (Some(at), None) => {
                        format!("it retries at {} (the soonest reset)", Self::time(*at))
                    }
                    (None, _) => format!(
                        "no reset time is known, so it re-checks every {} minutes{}",
                        crate::orchestrator::wakes::SUPPLY_RECHECK_SECS / 60,
                        recheck_at
                            .map(|at| format!(", next at {}", Self::time(at)))
                            .unwrap_or_default()
                    ),
                };
                format!(
                    "it is held because no account can serve {subject} now; {retry}, or sooner if an account frees up, and it reads this once it launches"
                )
            }
        }
    }

    pub(crate) fn no_supply(hold: &crate::orchestrator::wakes::ProviderLimitHold) -> Option<Self> {
        if !hold.kind.is_supply() {
            return None;
        }
        if let Some(gate) = hold.resume_gate.as_deref() {
            return Some(Hold::ProviderLimit {
                retry_not_before: hold.retry_not_before,
                gate: Some(ProviderLimitGate::from_resume_gate(gate)),
            });
        }
        if hold.is_queue_held() {
            return Some(Hold::Queue);
        }
        let subject = hold
            .subject
            .clone()
            .unwrap_or_else(|| format!("its {} model", hold.backend));
        let (subject, integration_update_reason) =
            match crate::orchestrator::wakes::integration_update_model_ref(&subject) {
                Some(model) => (
                    model.to_owned(),
                    Some(
                        hold.observed_text
                            .clone()
                            .unwrap_or_else(|| format!("the {} CLI is updating", hold.backend)),
                    ),
                ),
                None => (subject, None),
            };
        Some(Hold::NoSupply {
            subject,
            integration_update_reason,
            retry_not_before: hold.retry_not_before,
            account: hold.boundary_account_id.clone(),
            recheck_at: hold.next_due_at(),
        })
    }

    pub fn qualifier(&self) -> String {
        match self {
            Hold::Wait {
                labels,
                since,
                bound,
                ..
            } => {
                let what = match labels.as_slice() {
                    [one] => format!("waiting: {one}"),
                    [] => "waiting: its own call".into(),
                    many => format!("waiting: {} calls", many.len()),
                };
                format!(
                    "{what}{}",
                    Self::wait_timing(*since, *bound, labels.len() > 1)
                )
            }
            Hold::Tasks { pending } if *pending > 0 => format!(
                "waiting: {pending} task{}",
                if *pending == 1 { "" } else { "s" }
            ),
            Hold::Tasks { .. } => "waiting: dependencies".into(),
            Hold::Question => "waiting: operator answer".into(),
            Hold::Permission => "waiting: permission decision".into(),
            Hold::ProviderLimit {
                gate: Some(ProviderLimitGate::AuthenticationRequired),
                ..
            } => "held: authentication required".into(),
            Hold::ProviderLimit { gate: Some(_), .. } => {
                "held: provider limit, needs continue".into()
            }
            Hold::ProviderLimit {
                retry_not_before: Some(at),
                gate: None,
            } => format!("held: provider limit until {}", Self::time(*at)),
            Hold::ProviderLimit { .. } => "held: provider limit".into(),
            Hold::NoSupply { subject, .. }
                if subject.starts_with(crate::backends::codex::THREAD_OWNERSHIP_HOLD_PREFIX) =>
            {
                "held: waiting for Codex thread".into()
            }
            Hold::NoSupply {
                integration_update_reason: Some(reason),
                ..
            } => format!("held: {reason}"),
            Hold::NoSupply {
                retry_not_before: Some(at),
                ..
            } => format!("held: no supply until {}", Self::time(*at)),
            Hold::NoSupply { .. } => "held: no supply".into(),
            Hold::Queue => "queued".into(),
            Hold::Continue => "held: needs continue".into(),
        }
    }

    fn calls(labels: &[String]) -> String {
        if labels.is_empty() {
            return "durable call".into();
        }
        labels
            .iter()
            .map(|label| format!("`{label}`"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn wait_timing(since: Option<i64>, bound: Option<WaitBound>, several: bool) -> String {
        let mut parts = Vec::new();
        if let Some(at) = since {
            parts.push(format!("since {}", Self::time(at)));
        }
        if let Some(WaitBound { kind, at }) = bound {
            let at = Self::time(at);
            parts.push(match (kind, several) {
                (WaitBoundKind::Until, false) => format!("until {at}"),
                (WaitBoundKind::Timeout, false) => format!("timeout {at}"),
                (WaitBoundKind::Ceiling, false) => format!("no timeout (ceiling {at})"),
                (WaitBoundKind::Until, true) => format!("earliest deadline {at}"),
                (WaitBoundKind::Timeout, true) => format!("earliest timeout {at}"),
                (WaitBoundKind::Ceiling, true) => format!("earliest ceiling {at}"),
            });
        }
        if parts.is_empty() {
            String::new()
        } else {
            format!(" · {}", parts.join(", "))
        }
    }

    fn wait_timing_clause(since: Option<i64>, bound: Option<WaitBound>, several: bool) -> String {
        let mut clause = since
            .map(|at| format!(" since {}", Self::time(at)))
            .unwrap_or_default();
        if let Some(WaitBound { kind, at }) = bound {
            let at = Self::time(at);
            clause.push_str(&match (kind, several) {
                (_, true) => format!(", the first of which ends by {at} at the latest"),
                (WaitBoundKind::Until, false) => format!(", which ends by {at} at the latest"),
                (WaitBoundKind::Timeout, false) => {
                    format!(", which its declared timeout ends by {at}")
                }
                (WaitBoundKind::Ceiling, false) => format!(
                    ", which declared no timeout, so only the batch ceiling ends it, at {at}"
                ),
            });
        }
        clause
    }

    fn time(unix_seconds: i64) -> String {
        crate::clock::stamp(unix_seconds).unwrap_or_else(|| unix_seconds.to_string())
    }

    fn notes(notes: &[String]) -> String {
        notes.iter().map(|note| format!(". {note}")).collect()
    }
}

pub async fn describe_hold(db: &LocalDb, job_id: &str) -> Option<Hold> {
    use crate::models::TurnYieldReason;
    if let Some(hold) = crate::orchestrator::wakes::active_supply_hold(db, job_id)
        .await
        .ok()
        .flatten()
    {
        return Hold::no_supply(&hold);
    }
    let row = head_turn_row(db, job_id).await.ok()??;
    let Some(reason) = row.self_suspend_reason() else {
        return crate::execution::jobs::lifecycle::explicit_continue_gate(db, job_id)
            .await
            .ok()
            .flatten()
            .map(|_| Hold::Continue);
    };
    Some(match reason {
        TurnYieldReason::Wait => {
            let waits = crate::runs::durable_suspend::parked_waits_of_turn(db, job_id, &row.id)
                .await
                .unwrap_or_default();
            Hold::Wait {
                labels: waits.labels,
                supersedable: waits.supersedable,
                notes: waits.notes,
                since: waits.since,
                bound: waits.bound,
            }
        }
        TurnYieldReason::DependencyWait => Hold::Tasks {
            pending: db
                .query_one(
                    "SELECT COUNT(*) FROM delegated_packets
                     WHERE parent_job_id = ?1
                       AND status NOT IN ('completed', 'failed', 'cancelled')
                       AND parent_turn_id = ?2
                       AND COALESCE(json_extract(spec, '$.background'), 0) = 0",
                    params![job_id, row.id.as_str()],
                    |row| row.i64(0),
                )
                .await
                .unwrap_or(0),
        },
        TurnYieldReason::UserInput => Hold::Question,
        TurnYieldReason::Permission => Hold::Permission,
        TurnYieldReason::ProviderLimit => {
            let (retry_not_before, source, resume_gate) = db
                .query_opt(
                    "SELECT retry_not_before, boundary_source, resume_gate FROM provider_limit_holds
                     WHERE job_id = ?1 AND state = 'active'
                     ORDER BY created_at DESC LIMIT 1",
                    params![job_id],
                    |row| Ok((row.opt_i64(0)?, row.text(1)?, row.opt_text(2)?)),
                )
                .await
                .ok()
                .flatten()
                .unwrap_or((None, String::new(), None));
            let gate = resume_gate
                .as_deref()
                .map(ProviderLimitGate::from_resume_gate);
            if source == "queue" {
                Hold::Queue
            } else {
                Hold::ProviderLimit {
                    retry_not_before,
                    gate,
                }
            }
        }
        TurnYieldReason::SafetyPause => return None,
    })
}

struct SelfSuspension {
    reason: crate::models::TurnYieldReason,
    turn_id: String,
    run_id: Option<String>,
}

fn self_suspension_sync(db: &LocalDb, job_id: &str) -> Option<SelfSuspension> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { head_turn_row(db, &job_id).await })
        .ok()
        .flatten()
        .and_then(|row| {
            Some(SelfSuspension {
                reason: row.self_suspend_reason()?,
                turn_id: row.id,
                run_id: row.run_id,
            })
        })
}

fn open_calls_of_head_turn_sync(db: &LocalDb, job_id: &str) -> Vec<String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let Some(row) = head_turn_row(db, &job_id).await? else {
            return Ok(Vec::new());
        };
        let Some(run_id) = row.run_id else {
            return Ok(Vec::new());
        };
        crate::orchestrator::lifecycle::open_call_names(db, &run_id, &row.id)
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap_or_default()
}

fn head_turn_sync(db: &LocalDb, job_id: &str) -> HeadTurn {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { head_turn(db, &job_id).await }).unwrap_or(HeadTurn::Idle)
}

pub(crate) async fn head_turn_for_job_async(orch: &Orchestrator, job_id: &str) -> HeadTurn {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return HeadTurn::Idle;
    };
    head_turn(&db, job_id).await.unwrap_or(HeadTurn::Idle)
}

pub async fn node_uri_for_job(db: &LocalDb, job_id: &str) -> Option<String> {
    cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
        .await
        .ok()
        .flatten()
}

async fn node_uri_for_job_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<String>, DbError> {
    cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, job_id).await
}

pub fn system_direct_once_message_id(idempotency_key: &str) -> String {
    format!("reconcile:{idempotency_key}")
}

pub(crate) fn system_direct_once_push_key(idempotency_key: &str) -> String {
    crate::orchestrator::attention_push::direct_push_key(
        &system_direct_once_message_id(idempotency_key),
        None,
    )
}

pub(crate) async fn insert_system_direct_push_once_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipient_job_id: &str,
    recipient_run_id: Option<&str>,
    content: &str,
    urgency: DeliveryUrgency,
    idempotency_key: &str,
) -> Result<(String, crate::orchestrator::attention_push::Wake, bool), DbError> {
    use crate::orchestrator::attention_push::Boundary;
    let now = chrono::Utc::now().timestamp();
    let message_id = system_direct_once_message_id(idempotency_key);
    let wake = direct_wake_for_urgency(urgency);
    let inserted = cairn_attention::direct::insert_direct_message_conn(
        conn,
        &cairn_attention::direct::NewDirect::system_to_one(
            &message_id,
            "system",
            content,
            urgency,
            recipient_job_id,
            recipient_run_id,
            wake,
            now,
            crate::execution::jobs::WakeCause::System,
        ),
        cairn_attention::direct::OnExisting::Ignore,
    )
    .await?;
    if !inserted {
        // WHY: A replay may be the first nudge if the original sender stopped after commit.
        let mut rows = conn
            .query(
                "SELECT wake FROM attention_pushes
             WHERE recipient=?1 AND key=?2 AND delivered_event_id IS NULL AND retired_at IS NULL",
                params![
                    recipient_job_id,
                    system_direct_once_push_key(idempotency_key)
                ],
            )
            .await?;
        let pending = match rows.next().await? {
            Some(row) => crate::orchestrator::attention_push::Wake::from_db(&row.text(0)?)
                .ok_or_else(|| DbError::internal("unknown system direct push wake"))?,
            None => crate::orchestrator::attention_push::Wake::Passive,
        };
        return Ok((message_id, pending, false));
    }
    let content_ref = node_uri_for_job_conn(conn, recipient_job_id)
        .await?
        .unwrap_or_else(|| recipient_job_id.to_string());
    let push_id = uuid::Uuid::new_v4().to_string();
    let key = system_direct_once_push_key(idempotency_key);
    conn.execute(
        "INSERT INTO attention_pushes
           (id, recipient, content_ref, wake, boundary, key, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            push_id.as_str(),
            recipient_job_id,
            content_ref.as_str(),
            wake.as_str(),
            Boundary::Event.as_str(),
            key.as_str(),
            now
        ],
    )
    .await?;
    Ok((message_id, wake, true))
}

pub(crate) async fn insert_opening_push_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipient_job_id: &str,
    thread_id: &str,
    opening: &cairn_common::requests::CreateThreadOpening,
) -> Result<(), DbError> {
    use crate::orchestrator::attention_push::Boundary;
    let now = chrono::Utc::now().timestamp();
    let key = format!("thread-opening:{thread_id}");
    let message_id = system_direct_once_message_id(&key);
    let wake = direct_wake_for_urgency(DeliveryUrgency::Steer);
    let mut direct = cairn_attention::direct::NewDirect::system_to_one(
        &message_id,
        &opening.sender_name,
        &opening.content,
        DeliveryUrgency::Steer,
        recipient_job_id,
        None,
        wake,
        now,
        crate::execution::jobs::WakeCause::Addressed,
    );
    direct.sender_run_id = opening.sender_run_id.clone();
    let inserted = cairn_attention::direct::insert_direct_message_conn(
        conn,
        &direct,
        cairn_attention::direct::OnExisting::Ignore,
    )
    .await?;
    if !inserted {
        return Ok(());
    }
    let content_ref = node_uri_for_job_conn(conn, recipient_job_id)
        .await?
        .unwrap_or_else(|| recipient_job_id.to_string());
    conn.execute(
        "INSERT INTO attention_pushes
           (id, recipient, content_ref, wake, boundary, key, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            uuid::Uuid::new_v4().to_string(),
            recipient_job_id,
            content_ref.as_str(),
            wake.as_str(),
            Boundary::Event.as_str(),
            system_direct_once_push_key(&key),
            now
        ],
    )
    .await?;
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub fn enqueue_direct_push_with_operator_trigger(
    orch: &Orchestrator,
    recipient_job_id: &str,
    message_id: &str,
    urgency: DeliveryUrgency,
    operator_message_id: Option<&str>,
) -> Result<crate::orchestrator::attention_push::Wake, String> {
    use crate::orchestrator::attention_push::Boundary;
    let requested = direct_wake_for_urgency(urgency);
    let owning = run_db_blocking({
        let dbs = orch.db.clone();
        let recipient_job_id = recipient_job_id.to_string();
        move || async move {
            owning_db_for_job(&dbs, &recipient_job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .map_err(|error| {
        log::warn!(
            "enqueue_direct_push: failed to route recipient job {recipient_job_id}: {error}"
        );
        error
    })?;
    let recipient_job_id = recipient_job_id.to_string();
    let message_id = message_id.to_string();
    let operator_message_id = operator_message_id.map(str::to_string);
    run_db_blocking(move || async move {
        let content_ref = node_uri_for_job(&owning, &recipient_job_id)
            .await
            .unwrap_or_else(|| recipient_job_id.clone());
        let (_, effective) = crate::orchestrator::attention_push::push(
            &owning,
            &recipient_job_id,
            &content_ref,
            requested,
            Boundary::Event,
            &crate::orchestrator::attention_push::direct_push_key(
                &message_id,
                operator_message_id
                    .as_deref()
                    .map(crate::orchestrator::attention_push::DirectTrigger::Operator),
            ),
        )
        .await
        .map_err(|e| e.to_string())?;
        Ok(effective)
    })
}

pub(crate) fn queue_system_direct(
    orch: &Orchestrator,
    recipient_run_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
) -> Result<(), String> {
    queue_system_direct_impl(orch, recipient_run_id, content, urgency, None).map(|_| ())
}

pub(crate) fn queue_system_direct_once(
    orch: &Orchestrator,
    recipient_run_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
    idempotency_key: &str,
) -> Result<(), String> {
    queue_system_direct_impl(
        orch,
        recipient_run_id,
        content,
        urgency,
        Some(idempotency_key),
    )
    .map(|_| ())
}

pub fn queue_system_direct_once_to_job(
    orch: &Orchestrator,
    recipient_job_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
    idempotency_key: &str,
) -> Result<(), String> {
    let (db, run_id) = run_db_blocking({
        let dbs = orch.db.clone();
        let job = recipient_job_id.to_string();
        move || async move {
            let db = owning_db_for_job(&dbs, &job)
                .await
                .map_err(|e| e.to_string())?;
            let run_id = latest_run_for_job_async(&db, &job).await?;
            Ok::<_, String>((db, run_id))
        }
    })?;
    insert_and_announce_system_direct(
        orch,
        &db,
        recipient_job_id,
        run_id.as_deref(),
        content,
        urgency,
        Some(idempotency_key),
    )
    .map(|_| ())
}

fn queue_system_direct_impl(
    orch: &Orchestrator,
    recipient_run_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
    idempotency_key: Option<&str>,
) -> Result<DirectQueueDisposition, String> {
    let db = match run_db_blocking({
        let dbs = orch.db.clone();
        let run = recipient_run_id.to_string();
        move || async move {
            owning_db_for_run(&dbs, &run)
                .await
                .map_err(|e| e.to_string())
        }
    }) {
        Ok(db) => db,
        Err(error) => {
            log::warn!(
                "queue_system_direct: failed to route recipient run {recipient_run_id}: {error}; direct message undeliverable"
            );
            return Ok(DirectQueueDisposition::Undeliverable);
        }
    };
    let run = recipient_run_id.to_string();
    let job_id = run_db_blocking({
        let db = db.clone();
        move || async move {
            Ok::<_, String>(crate::messages::side_channel::job_id_for_run(&db, &run).await)
        }
    })
    .ok()
    .flatten();
    let Some(job_id) = job_id else {
        log::warn!(
            "queue_system_direct: no job for run {recipient_run_id}; direct message undeliverable"
        );
        return Ok(DirectQueueDisposition::Undeliverable);
    };
    insert_and_announce_system_direct(
        orch,
        &db,
        &job_id,
        Some(recipient_run_id),
        content,
        urgency,
        idempotency_key,
    )
}

fn insert_and_announce_system_direct(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    job_id: &str,
    run_id: Option<&str>,
    content: &str,
    urgency: DeliveryUrgency,
    idempotency_key: Option<&str>,
) -> Result<DirectQueueDisposition, String> {
    let (message_id, effective, inserted) = run_db_blocking({
        let db = db.clone();
        let job_id = job_id.to_string();
        let run_id = run_id.map(str::to_string);
        let content = content.to_string();
        let idempotency_key = idempotency_key.map(str::to_string);
        move || async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                let run_id = run_id.clone();
                let content = content.clone();
                let idempotency_key = idempotency_key.clone();
                Box::pin(async move {
                    match (idempotency_key.as_deref(), run_id.as_deref()) {
                        (Some(key), run_id) => {
                            insert_system_direct_push_once_conn(
                                conn, &job_id, run_id, &content, urgency, key,
                            )
                            .await
                        }
                        (None, Some(run_id)) => {
                            insert_system_direct_push_conn(conn, &job_id, run_id, &content, urgency)
                                .await
                                .map(|(id, wake)| (id, wake, true))
                        }
                        (None, None) => Err(DbError::Row(format!(
                            "an unkeyed system direct to job {job_id} names no run"
                        ))),
                    }
                })
            })
            .await
            .map_err(|e| e.to_string())
        }
    })?;

    if inserted {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "messages", "action": "insert"}),
        );
    }

    if effective.wakes_idle() {
        if let Err(error) = nudge_job_for_urgency(orch, job_id, urgency) {
            log::warn!("queue_system_direct: nudge failed for job {job_id}: {error}");
        }
    }

    log::debug!("Queued system direct message {} for delivery", message_id);
    Ok(DirectQueueDisposition::QueuedOrPresent)
}

fn pending_wake_cause(
    db: &LocalDb,
    job_id: &str,
    queued_count: usize,
) -> Result<crate::execution::jobs::WakeCause, String> {
    use crate::execution::jobs::WakeCause;
    let job = job_id.to_string();
    run_db_blocking(move || async move {
        if crate::messages::queued::peek_waking_operator_count_for_job_async(db, &job).await? > 0 {
            return Ok(WakeCause::Operator);
        }
        let pending = crate::orchestrator::attention_push::list_pending_live(db, &job)
            .await
            .map_err(|e| e.to_string())?;
        let mut cause = if queued_count > 0 {
            WakeCause::Addressed
        } else {
            WakeCause::System
        };
        for push in pending {
            if push.wake == crate::orchestrator::attention_push::Wake::Passive {
                continue;
            }
            if crate::orchestrator::attention_push::operator_message_id_from_key(&push.key)
                .is_some()
            {
                return Ok(WakeCause::Operator);
            }
            if cause == WakeCause::Addressed {
                continue;
            }
            if let Some(id) =
                crate::orchestrator::attention_push::direct_message_id_from_key(&push.key)
            {
                let stored = db
                    .query_opt_text(
                        "SELECT wake_cause FROM messages WHERE id=?1",
                        (id.to_string(),),
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if stored.as_deref() == Some("addressed") {
                    cause = WakeCause::Addressed;
                }
            }
        }
        Ok(cause)
    })
}

async fn has_pending_operator_push(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    Ok(
        crate::orchestrator::attention_push::list_pending_live(db, job_id)
            .await
            .map_err(|e| e.to_string())?
            .iter()
            .any(|push| {
                push.wake != crate::orchestrator::attention_push::Wake::Passive
                    && crate::orchestrator::attention_push::operator_message_id_from_key(&push.key)
                        .is_some()
            }),
    )
}

struct PendingFlush {
    cause: crate::execution::jobs::WakeCause,
    job_id: String,
    notice_count: usize,
    queued_count: usize,
}

fn collect_pending_for_flush(db: &LocalDb, run_id: &str) -> Result<PendingFlush, DeclinedFlush> {
    let run_id_owned = run_id.to_string();
    let job_id = run_db_blocking(move || async move {
        Ok(crate::messages::side_channel::job_id_for_run(db, &run_id_owned).await)
    })
    .ok()
    .flatten()
    .ok_or(DeclinedFlush {
        job_id: None,
        decline: FlushDecline::NoJob,
    })?;
    let declined = |decline| DeclinedFlush {
        job_id: Some(job_id.clone()),
        decline,
    };

    let refusal = {
        let job_id = job_id.clone();
        run_db_blocking(move || async move { delivery_refusal(db, &job_id).await })
    };
    match refusal {
        Ok(None) => {}
        Ok(Some(refusal)) => {
            log::debug!(
                "flush-on-idle: job {} declined resume ({})",
                &job_id[..job_id.len().min(8)],
                refusal.describe()
            );
            return Err(declined(FlushDecline::Refused(refusal)));
        }
        Err(error) => {
            log::debug!(
                "flush-on-idle: job {} declined resume (deliverability unknown): {error}",
                &job_id[..job_id.len().min(8)]
            );
            return Err(declined(FlushDecline::Unknown(error)));
        }
    }

    match releasable_supply_hold_sync(db, &job_id) {
        Ok(None) => {}
        Ok(Some(_)) => return Err(declined(FlushDecline::SupplyHeld)),
        Err(error) => return Err(declined(FlushDecline::Unknown(error))),
    }

    let backoff = {
        let job_id = job_id.clone();
        let now = chrono::Utc::now().timestamp();
        run_db_blocking(move || async move { launch_retry_waits(db, &job_id, now).await })
    };
    match backoff {
        Ok(false) => {}
        Ok(true) => return Err(declined(FlushDecline::LaunchFailing)),
        Err(error) => log::warn!(
            "flush-on-idle: could not read job {}'s launch failures, so it is not held back: {error}",
            &job_id[..job_id.len().min(8)]
        ),
    }

    let queued_count =
        crate::messages::queued::peek_waking_pending_count_for_job(db, &job_id).unwrap_or(0);
    let self_suspended = head_turn_sync(db, &job_id).is_self_suspended();

    let notice_count = if self_suspended {
        0
    } else {
        let job_id = job_id.clone();
        run_db_blocking(move || async move {
            Ok(crate::messages::side_channel::pending_owed_result_count(db, &job_id).await)
        })
        .unwrap_or(0)
    };

    // WHY: An operator gate can accept relayed operator input even when the job is not idle.
    let waking_push = {
        let job_id = job_id.clone();
        run_db_blocking(move || async move {
            if !self_suspended {
                return Ok(
                    crate::orchestrator::attention_push::has_pending_waking_live(db, &job_id)
                        .await
                        .unwrap_or(false),
                );
            }
            Ok(has_pending_operator_push(db, &job_id).await? && {
                crate::execution::jobs::lifecycle::explicit_continue_gate(db, &job_id)
                    .await?
                    .is_some()
            })
        })
        .unwrap_or(false)
    };

    if notice_count == 0 && queued_count == 0 && !waking_push {
        let job_for_log = job_id.clone();
        let keys = run_db_blocking(move || async move {
            Ok(
                crate::orchestrator::attention_push::pending_waking_keys(db, &job_for_log)
                    .await
                    .unwrap_or_default(),
            )
        })
        .unwrap_or_default();
        if !keys.is_empty() {
            log::debug!(
                "flush-on-idle: job {} declined resume ({}): {} pending rousing push(es) not delivered: {}",
                &job_id[..job_id.len().min(8)],
                if self_suspended {
                    "self-suspended on own work"
                } else {
                    "all pushes lazy-resolve dead"
                },
                keys.len(),
                keys.join(", "),
            );
        }
        return Err(declined(if self_suspended {
            FlushDecline::SelfSuspended
        } else {
            FlushDecline::NothingPending
        }));
    }

    let cause = pending_wake_cause(db, &job_id, queued_count)
        .map_err(|error| declined(FlushDecline::Unknown(error)))?;
    if !cause.releases_explicit_continue() {
        let gate = {
            let job_id = job_id.clone();
            run_db_blocking(move || async move {
                crate::execution::jobs::lifecycle::explicit_continue_gate(db, &job_id).await
            })
        };
        match gate {
            Ok(None) => {}
            Ok(Some(_)) => return Err(declined(FlushDecline::AwaitsContinue)),
            Err(error) => return Err(declined(FlushDecline::Unknown(error))),
        }
    }
    Ok(PendingFlush {
        cause,
        job_id,
        notice_count,
        queued_count,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FlushDecline {
    NoJob,
    Refused(DeliveryRefusal),
    Unknown(String),
    SelfSuspended,
    NothingPending,
    AwaitsContinue,
    LaunchFailing,
    SupplyHeld,
}

// WHY: a gated supply hold is never woken by provider_limits; explicit_continue_gate owns it so operator input can release it.
fn releasable_supply_hold_sync(db: &LocalDb, job_id: &str) -> Result<Option<Hold>, String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { releasable_supply_hold(db, &job_id).await })
}

async fn releasable_supply_hold(db: &LocalDb, job_id: &str) -> Result<Option<Hold>, String> {
    Ok(crate::orchestrator::wakes::active_supply_hold(db, job_id)
        .await?
        .filter(|hold| hold.releasable())
        .and_then(|hold| Hold::no_supply(&hold)))
}

pub(crate) async fn can_resume_for_notice(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    if head_turn(db, job_id).await?.is_self_suspended()
        || releasable_supply_hold(db, job_id).await?.is_some()
        || crate::execution::jobs::lifecycle::explicit_continue_gate(db, job_id)
            .await?
            .is_some()
    {
        return Ok(false);
    }
    Ok(!launch_retry_waits(db, job_id, chrono::Utc::now().timestamp()).await?)
}

const LAUNCH_RETRY_FIRST_SECS: i64 = 60;
const LAUNCH_RETRY_CAP_SECS: i64 = 1800;

fn launch_retry_due(
    failures: u32,
    last_failure_at: i64,
    newest_input_at: Option<i64>,
    now: i64,
) -> bool {
    if failures == 0 || newest_input_at.is_some_and(|at| at > last_failure_at) {
        return true;
    }
    let doublings = (failures - 1).min(16);
    let wait = (LAUNCH_RETRY_FIRST_SECS << doublings).min(LAUNCH_RETRY_CAP_SECS);
    now >= last_failure_at + wait
}

// WHY: a launch failure returns its pushes to pending with their original
// created_at, so only input that arrived after the failure reads as new.
async fn launch_retry_waits(db: &LocalDb, job_id: &str, now: i64) -> Result<bool, String> {
    let heads = db
        .query_all(
            "SELECT (state = 'failed' AND started_at IS NULL AND failure_reason IS NOT NULL)
                    OR (state = 'cancelled' AND COALESCE(end_reason, '') = 'launch_refused'),
                    COALESCE(ended_at, updated_at)
               FROM turns WHERE job_id = ?1
              ORDER BY created_at DESC, rowid DESC
              LIMIT 17",
            (job_id.to_string(),),
            |row| Ok((row.i64(0)? != 0, row.i64(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let failures = heads.iter().take_while(|(failed, _)| *failed).count() as u32;
    let Some(&(_, last_failure_at)) = heads.first().filter(|_| failures > 0) else {
        return Ok(false);
    };
    let newest_input_at = db
        .query_opt(
            "SELECT MAX(at) FROM (
                SELECT MAX(created_at) AS at FROM attention_pushes
                 WHERE recipient = ?1 AND wake IN ('wake', 'interrupt')
                   AND delivered_event_id IS NULL AND retired_at IS NULL
                UNION ALL
                SELECT MAX(created_at) FROM queued_messages
                 WHERE job_id = ?1 AND delivered_at IS NULL)",
            (job_id.to_string(),),
            |row| row.opt_i64(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    Ok(!launch_retry_due(
        failures,
        last_failure_at,
        newest_input_at,
        now,
    ))
}

impl FlushDecline {
    fn reason(&self) -> &'static str {
        match self {
            Self::NoJob => "no_job",
            Self::Refused(DeliveryRefusal::WorkflowRuntime) => "refused_workflow_runtime",
            Self::Refused(DeliveryRefusal::DormantThread) => "refused_dormant_thread",
            Self::Refused(DeliveryRefusal::Superseded) => "refused_superseded",
            Self::Refused(DeliveryRefusal::Cancelled) => "refused_cancelled",
            Self::Refused(DeliveryRefusal::SessionRefusesTurns) => "refused_session_closed",
            Self::Unknown(_) => "deliverability_unknown",
            Self::SelfSuspended => "self_suspended",
            Self::NothingPending => "nothing_pending",
            Self::AwaitsContinue => "awaits_explicit_continue",
            Self::LaunchFailing => "launch_failing_backoff",
            Self::SupplyHeld => "supply_held",
        }
    }
}

#[derive(Debug)]
struct DeclinedFlush {
    job_id: Option<String>,
    decline: FlushDecline,
}

enum FlushOutcome {
    Resumed,
    Declined(FlushDecline),
    Superseded,
}

pub fn flush_pending_directs_on_idle(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    flush_on_idle(orch, run_id, None).map(|_| ())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnEndFlush {
    Done,
    Superseded,
}

pub fn flush_pending_directs_after_turn(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: Option<&str>,
) -> Result<TurnEndFlush, String> {
    match flush_on_idle(orch, run_id, turn_id)? {
        FlushOutcome::Superseded => Ok(TurnEndFlush::Superseded),
        FlushOutcome::Resumed | FlushOutcome::Declined(_) => Ok(TurnEndFlush::Done),
    }
}

fn flush_on_idle(
    orch: &Orchestrator,
    run_id: &str,
    expected_head: Option<&str>,
) -> Result<FlushOutcome, String> {
    let timing_started = std::time::Instant::now();
    let db = match run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    }) {
        Ok(db) => db,
        Err(error) => {
            log::warn!("flush-on-idle: failed to route run {run_id}: {error}");
            return Err(format!(
                "flush-on-idle could not route run {run_id}: {error}"
            ));
        }
    };
    let pending = match collect_pending_for_flush(&db, run_id) {
        Ok(pending) => pending,
        Err(DeclinedFlush { job_id, decline }) => {
            let mut event = crate::resume_timing::ResumeTimingEvent::new("idle_flush_decision")
                .elapsed(timing_started);
            event.run_id = Some(run_id);
            event.job_id = job_id.as_deref();
            event.mode = Some("skip");
            event.reason = Some(decline.reason());
            event.emit();
            return Ok(FlushOutcome::Declined(decline));
        }
    };

    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("idle_flush_decision").elapsed(timing_started);
    event.run_id = Some(run_id);
    event.job_id = Some(&pending.job_id);
    event.mode = Some("resume");
    event.count = Some(pending.queued_count);
    event.emit();

    let short = &pending.job_id[..pending.job_id.len().min(8)];
    let handoff_started = std::time::Instant::now();
    let resume = expected_head.map(|turn| crate::execution::jobs::ResumeContext {
        expected_head_turn_id: Some(turn.to_string()),
        ..Default::default()
    });
    match crate::execution::jobs::continue_job_impl(pending.cause, orch, &pending.job_id, None, None, resume) {
        Ok(run) => log::info!(
            "flush-on-idle: dispatched continuation for job {} (run {}; {} side-channel notice(s), {} queued user message(s)); launch outcome settles on the run",
            short,
            &run.id[..run.id.len().min(8)],
            pending.notice_count,
            pending.queued_count
        ),
        Err(e) if e == crate::execution::jobs::lifecycle::HEAD_MOVED_REFUSAL => {
            log::info!("flush-on-idle: job {short} has a newer head turn; it delivers what is queued");
            return Ok(FlushOutcome::Superseded);
        }
        Err(e) => return Err(format!("flush-on-idle failed to resume job {short}: {e}")),
    }
    let mut event = crate::resume_timing::ResumeTimingEvent::new("continue_job_handoff")
        .elapsed(handoff_started);
    event.run_id = Some(run_id);
    event.job_id = Some(&pending.job_id);
    event.emit();
    Ok(FlushOutcome::Resumed)
}

#[derive(Debug, Clone)]
pub struct MessageRef {
    pub from: String,
    pub message_id: String,
}

#[derive(Debug, Clone)]
pub struct NoticeRef {
    pub(crate) label: String,
    pub(crate) created_at: i64,
}

const NOTICE_LABEL_CHARS: usize = 120;

fn notice_label(text: &str, sentence: bool) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default();
    let line = match line.find(". ").filter(|_| sentence) {
        Some(end) => &line[..=end],
        None => line,
    };
    if line.chars().count() <= NOTICE_LABEL_CHARS {
        return line.to_string();
    }
    let mut cut: String = line.chars().take(NOTICE_LABEL_CHARS - 1).collect();
    cut.push('…');
    cut
}

const SYSTEM_DIRECT_CONTENT_SQL: &str =
    "SELECT content FROM messages WHERE id = ?1 AND wake_cause = 'system'";

pub(crate) async fn waiting_waking_notice(
    db: &LocalDb,
    job_id: &str,
    since: i64,
) -> Result<Option<NoticeRef>, String> {
    let mut oldest: Option<NoticeRef> = None;
    let mut consider = |notice: NoticeRef| {
        if oldest
            .as_ref()
            .is_none_or(|held| notice.created_at < held.created_at)
        {
            oldest = Some(notice);
        }
    };
    let pushes = crate::orchestrator::attention_push::list_pending_live(db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    for push in pushes {
        if push.wake == crate::orchestrator::attention_push::Wake::Passive
            || push.created_at < since
        {
            continue;
        }
        let label = match crate::orchestrator::attention_push::direct_message_id_from_key(&push.key)
        {
            Some(message_id) => {
                let content = db
                    .query_opt_text(SYSTEM_DIRECT_CONTENT_SQL, (message_id.to_string(),))
                    .await
                    .map_err(|error| error.to_string())?;
                match content {
                    Some(content) => notice_label(&content, false),
                    None => continue,
                }
            }
            None => push.key.clone(),
        };
        consider(NoticeRef {
            label,
            created_at: push.created_at,
        });
    }
    for notice in
        crate::messages::side_channel::peek_pending_side_channel_for_job_async(db, job_id).await?
    {
        if notice.origin.is_owed_result() && notice.created_at >= since {
            consider(NoticeRef {
                label: notice_label(&notice.content, true),
                created_at: notice.created_at,
            });
        }
    }
    Ok(oldest)
}

async fn waking_notice_since_turn(
    db: &LocalDb,
    job_id: &str,
    turn_id: &str,
) -> Result<Option<NoticeRef>, String> {
    let began = db
        .query_opt(
            "SELECT created_at FROM turns WHERE id = ?1",
            (turn_id.to_string(),),
            |row| row.i64(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    match began {
        Some(since) => waiting_waking_notice(db, job_id, since).await,
        None => Ok(None),
    }
}

fn waking_notice_since_turn_sync(db: &LocalDb, job_id: &str, turn_id: &str) -> Option<NoticeRef> {
    let (job, turn) = (job_id.to_string(), turn_id.to_string());
    match run_db_blocking(move || async move { waking_notice_since_turn(db, &job, &turn).await }) {
        Ok(found) => found,
        Err(error) => {
            log::warn!("could not look for a waking notice for job {job_id}: {error}");
            None
        }
    }
}

pub(crate) async fn waiting_waking_notice_for_run(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<Option<(String, NoticeRef)>, String> {
    let db = owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(job_id) = db
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let Some(head) = head_turn_row(&db, &job_id).await? else {
        return Ok(None);
    };
    Ok(waking_notice_since_turn(&db, &job_id, &head.id)
        .await?
        .map(|notice| (job_id, notice)))
}

pub(crate) async fn waking_notice_for_inline_durations(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<Option<NoticeRef>, String> {
    let (durations, others) = crate::runs::batches::open_calls::open_duration_waits(orch, run_id);
    if durations == 0 || others {
        return Ok(None);
    }
    let db = owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(job_id) = db
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let Some(head) = head_turn_row(&db, &job_id).await? else {
        return Ok(None);
    };
    if !durations_alone_outstanding(&db, run_id, &head.id, durations).await? {
        return Ok(None);
    }
    waking_notice_since_turn(&db, &job_id, &head.id).await
}

async fn durations_alone_outstanding(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    durations: usize,
) -> Result<bool, String> {
    let open = crate::orchestrator::lifecycle::open_call_names(db, run_id, turn_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(open.len() <= durations)
}

fn held_or(db: &LocalDb, job_id: &str, error: String) -> Result<NudgeOutcome, String> {
    let job = job_id.to_string();
    match run_db_blocking(move || async move { Ok::<_, String>(describe_hold(db, &job).await) }) {
        Ok(Some(hold @ (Hold::Queue | Hold::NoSupply { .. } | Hold::ProviderLimit { .. }))) => {
            Ok(NudgeOutcome::Held(hold))
        }
        _ => Err(error),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NudgeOutcome {
    NotWaking,
    Refused(DeliveryRefusal),
    QueuedForActiveTurn,
    Interrupted,
    Steered {
        calls: Vec<String>,
        detached: Vec<String>,
        kept: Vec<UnsteeredCall>,
        ended_waits: Vec<String>,
        set_aside_tasks: Vec<String>,
    },
    Resumed,
    SupersededWait {
        labels: Vec<String>,
    },
    SetAsideTasks {
        tasks: Vec<String>,
    },
    Held(Hold),
    Declined(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsteeredCall {
    pub label: String,
    pub why: String,
    pub queued: bool,
    pub since_ms: i64,
}

impl UnsteeredCall {
    pub fn describe(&self, now_ms: i64) -> String {
        let elapsed = cairn_core_base::duration::human_duration(
            u64::try_from(now_ms.saturating_sub(self.since_ms)).unwrap_or(0),
        );
        let stage = if self.queued {
            "queued for a machine"
        } else {
            "running"
        };
        format!(
            "a `run` call (`{}`) whose batch has been {stage} for {elapsed}, which was not answered early because {}",
            self.label, self.why
        )
    }
}

impl NudgeOutcome {
    fn steered_nothing(calls: Vec<String>) -> Self {
        Self::Steered {
            calls,
            detached: Vec::new(),
            kept: Vec::new(),
            ended_waits: Vec::new(),
            set_aside_tasks: Vec::new(),
        }
    }
}

pub fn nudge_job_for_urgency(
    orch: &Orchestrator,
    job_id: &str,
    urgency: DeliveryUrgency,
) -> Result<NudgeOutcome, String> {
    let outcome = nudge_unobserved(orch, job_id, urgency);
    crate::merge_requests::merge_metrics::note_wake(job_id, &outcome);
    outcome
}

fn nudge_unobserved(
    orch: &Orchestrator,
    job_id: &str,
    urgency: DeliveryUrgency,
) -> Result<NudgeOutcome, String> {
    let mut timing_event = crate::resume_timing::ResumeTimingEvent::new("queue_nudge");
    timing_event.job_id = Some(job_id);
    timing_event.mode = Some(urgency.as_str());
    timing_event.emit();
    if !urgency.wakes_idle() {
        return Ok(NudgeOutcome::NotWaking);
    }

    let db = run_db_blocking({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        move || async move {
            owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .map_err(|error| format!("failed to route job {job_id}: {error}"))?;

    if session_refuses_turns_sync(&db, job_id) {
        log::debug!(
            "queue_nudge: not nudging job {} (its session is closed); the push stays queued",
            &job_id[..job_id.len().min(8)]
        );
        return Ok(NudgeOutcome::Refused(DeliveryRefusal::SessionRefusesTurns));
    }

    // WHY: An interrupt must not stop a workflow script as if it were an agent turn.
    if run_db_blocking({
        let job_id = job_id.to_string();
        let db = db.clone();
        move || async move { crate::execution::jobs::is_workflow_job(&db, &job_id).await }
    })
    .unwrap_or(false)
    {
        return Ok(NudgeOutcome::Refused(DeliveryRefusal::WorkflowRuntime));
    }

    let live_run_id = crate::orchestrator::lifecycle::live_run_id_for_job(orch, job_id);
    let head_active = head_turn_active_sync(&db, job_id);
    let steers = matches!(urgency, DeliveryUrgency::Steer | DeliveryUrgency::Interrupt);
    if head_active && !steers {
        park_duration_waits_for_notice(orch, live_run_id.as_deref());
        return Ok(NudgeOutcome::QueuedForActiveTurn);
    }

    if head_active {
        let calls = open_calls_of_head_turn_sync(&db, job_id);
        if !calls.is_empty() {
            let steering = match (
                waiting_steered_message_sync(&db, job_id),
                live_run_id.as_deref(),
            ) {
                (Some(message), Some(run_id)) => {
                    crate::runs::batches::open_calls::set_aside_open_calls(
                        orch,
                        run_id,
                        &crate::runs::batches::open_calls::SetAside::Message(message),
                    )
                }
                _ if urgency == DeliveryUrgency::Steer => {
                    park_duration_waits_for_notice(orch, live_run_id.as_deref());
                    return Ok(NudgeOutcome::QueuedForActiveTurn);
                }
                _ => {
                    park_duration_waits_for_notice(orch, live_run_id.as_deref());
                    return Ok(NudgeOutcome::steered_nothing(calls));
                }
            };
            return Ok(NudgeOutcome::Steered {
                calls,
                detached: steering.detached,
                kept: steering.kept,
                ended_waits: steering.ended_waits,
                set_aside_tasks: steering.set_aside_tasks,
            });
        }
        if urgency == DeliveryUrgency::Steer {
            return Ok(NudgeOutcome::QueuedForActiveTurn);
        }
        let run_id =
            live_run_id.ok_or_else(|| "no live process holds the active turn".to_string())?;
        crate::orchestrator::lifecycle::interrupt_turn_for_message(orch, &run_id)?;

        // WHY: The backend may never acknowledge the abort; flush the already-ended turn independently.
        flush_pending_directs_on_idle(orch, &run_id)?;
        return Ok(NudgeOutcome::Interrupted);
    }

    if steers {
        if let Some(outcome) = steer_self_suspension(orch, &db, job_id)? {
            return Ok(outcome);
        }
    }
    if let Some(outcome) = end_duration_park_for_notice(orch, &db, job_id)? {
        return Ok(outcome);
    }

    let flushed = if let Some(run_id) = live_run_id.or_else(|| latest_run_for_job(&db, job_id)) {
        match flush_on_idle(orch, &run_id, None) {
            Ok(flushed) => flushed,
            Err(error) => return held_or(&db, job_id, error),
        }
    } else {
        let refusal = run_db_blocking({
            let job_id = job_id.to_string();
            let db = db.clone();
            move || async move { delivery_refusal(&db, &job_id).await }
        });
        match refusal {
            Ok(None) => {}
            Ok(Some(refusal)) => return Ok(NudgeOutcome::Refused(refusal)),
            Err(error) => {
                return Ok(NudgeOutcome::Declined(format!(
                    "whether it can take a turn could not be read ({error})"
                )))
            }
        }
        match releasable_supply_hold_sync(&db, job_id) {
            Ok(None) => {}
            Ok(Some(hold)) => return Ok(NudgeOutcome::Held(hold)),
            Err(error) => {
                return Ok(NudgeOutcome::Declined(format!(
                    "whether it is held for provider supply could not be read ({error})"
                )))
            }
        }
        let unstarted = run_db_blocking({
            let job_id = job_id.to_string();
            let db = db.clone();
            move || async move { crate::execution::jobs::unstarted_node_refusal(&db, &job_id).await }
        });
        match unstarted {
            Ok(None) => {}
            Ok(Some(_)) => {
                return Ok(NudgeOutcome::Declined(
                    "it has not started yet, so it has no branch of its own; the message stays \
                     queued and reaches it once it has started"
                        .into(),
                ))
            }
            Err(error) => {
                return Ok(NudgeOutcome::Declined(format!(
                    "whether it has started could not be read ({error})"
                )))
            }
        }
        let cause = pending_wake_cause(
            &db,
            job_id,
            crate::messages::queued::peek_waking_pending_count_for_job(&db, job_id).unwrap_or(0),
        )?;
        if !cause.releases_explicit_continue() {
            let gate = run_db_blocking({
                let job_id = job_id.to_string();
                let db = db.clone();
                move || async move {
                    crate::execution::jobs::lifecycle::explicit_continue_gate(&db, &job_id).await
                }
            });
            match gate {
                Ok(None) => {}
                Ok(Some(_)) => {
                    let job_id = job_id.to_string();
                    return Ok(
                        match run_db_blocking(move || async move {
                            Ok(describe_hold(&db, &job_id).await)
                        }) {
                            Ok(Some(hold)) => NudgeOutcome::Held(hold),
                            _ => NudgeOutcome::Held(Hold::Continue),
                        },
                    );
                }
                Err(error) => {
                    return Ok(NudgeOutcome::Declined(format!(
                        "whether it can take a turn could not be read ({error})"
                    )))
                }
            }
        }
        if let Err(error) =
            crate::execution::jobs::continue_job_impl(cause, orch, job_id, None, None, None)
        {
            return held_or(
                &db,
                job_id,
                format!("could not resume queued delivery: {error}"),
            );
        }
        FlushOutcome::Resumed
    };
    Ok(match flushed {
        FlushOutcome::Resumed => NudgeOutcome::Resumed,
        FlushOutcome::Superseded => {
            NudgeOutcome::Declined("a newer turn heads the job and delivers what is queued".into())
        }
        FlushOutcome::Declined(FlushDecline::Refused(refusal)) => NudgeOutcome::Refused(refusal),
        FlushOutcome::Declined(
            FlushDecline::SelfSuspended | FlushDecline::AwaitsContinue | FlushDecline::SupplyHeld,
        ) => {
            let job_id = job_id.to_string();
            match run_db_blocking(move || async move { Ok(describe_hold(&db, &job_id).await) }) {
                Ok(Some(hold)) => NudgeOutcome::Held(hold),
                _ => NudgeOutcome::Declined("it is suspended on its own pending work".into()),
            }
        }
        FlushOutcome::Declined(FlushDecline::Unknown(error)) => NudgeOutcome::Declined(format!(
            "whether it can take a turn could not be read ({error})"
        )),
        FlushOutcome::Declined(FlushDecline::NothingPending) => {
            NudgeOutcome::Declined("nothing queued for it is deliverable now".into())
        }
        FlushOutcome::Declined(FlushDecline::NoJob) => {
            NudgeOutcome::Declined("its run does not resolve to a job".into())
        }
        FlushOutcome::Declined(FlushDecline::LaunchFailing) => NudgeOutcome::Declined(
            "its recent launches failed, so it waits out a backoff before the next attempt; a new message starts one now"
                .into(),
        ),
    })
}

fn steer_self_suspension(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<NudgeOutcome>, String> {
    use crate::models::TurnYieldReason;
    let Some(SelfSuspension {
        reason,
        turn_id,
        run_id,
    }) = self_suspension_sync(db, job_id)
    else {
        return Ok(None);
    };
    if !matches!(
        reason,
        TurnYieldReason::Wait | TurnYieldReason::DependencyWait
    ) {
        return Ok(None);
    }
    let Some(message) = waiting_steered_message_sync(db, job_id) else {
        return Ok(None);
    };
    if handing_off(orch, run_id.as_deref(), &turn_id) {
        let calls = match reason {
            TurnYieldReason::Wait => run_db_blocking({
                let (db, job_id, turn_id) = (db.clone(), job_id.to_string(), turn_id.clone());
                move || async move {
                    crate::runs::durable_suspend::parked_waits_of_turn(&db, &job_id, &turn_id).await
                }
            })
            .map(|waits| waits.labels)
            .unwrap_or_default(),
            _ => vec!["its sub-agent tasks".to_string()],
        };
        return Ok(Some(NudgeOutcome::steered_nothing(calls)));
    }
    let short = &job_id[..job_id.len().min(8)];
    if reason == TurnYieldReason::Wait {
        let labels =
            crate::runs::durable_suspend::steer_parked_waits(orch, db, job_id, &turn_id, &message)?;
        return Ok(labels.map(|labels| {
            log::info!(
                "queue_nudge: steered message {} ended job {short}'s parked {}",
                message.message_id,
                labels.join(", ")
            );
            NudgeOutcome::SupersededWait { labels }
        }));
    }
    let tasks = crate::execution::delegation::runtime::release_task_wait_for_message(
        orch, db, job_id, &turn_id, &message,
    )?;
    Ok(tasks.map(|tasks| {
        log::info!(
            "queue_nudge: steered message {} released job {short}'s wait on {} task(s)",
            message.message_id,
            tasks.len()
        );
        NudgeOutcome::SetAsideTasks { tasks }
    }))
}

// WHY: A task wait can yield before arming its park; the live process still owns the handoff.
fn handing_off(orch: &Orchestrator, run_id: Option<&str>, turn_id: &str) -> bool {
    run_id.is_some_and(|run_id| {
        orch.park_slots.armed(run_id)
            || orch.process_state.get_current_turn_id(run_id).as_deref() == Some(turn_id)
    })
}

fn end_duration_park_for_notice(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<NudgeOutcome>, String> {
    let Some(SelfSuspension {
        reason,
        turn_id,
        run_id,
    }) = self_suspension_sync(db, job_id)
    else {
        return Ok(None);
    };
    if reason != crate::models::TurnYieldReason::Wait
        || handing_off(orch, run_id.as_deref(), &turn_id)
    {
        return Ok(None);
    }
    let Some(notice) = waking_notice_since_turn_sync(db, job_id, &turn_id) else {
        return Ok(None);
    };
    if let Some(run_id) = run_id.as_deref() {
        let (job, turn, run) = (job_id.to_string(), turn_id.clone(), run_id.to_string());
        let alone = run_db_blocking(move || async move {
            let parked =
                crate::runs::durable_suspend::parked_waits_of_turn(db, &job, &turn).await?;
            durations_alone_outstanding(db, &run, &turn, parked.labels.len()).await
        });
        if !alone.unwrap_or(false) {
            return Ok(None);
        }
    }
    let labels = crate::runs::durable_suspend::end_duration_park_for_notice(
        orch, db, job_id, &turn_id, &notice,
    )?;
    Ok(labels.map(|labels| {
        log::info!(
            "queue_nudge: notice {} ended job {}'s parked {}",
            notice.label,
            &job_id[..job_id.len().min(8)],
            labels.join(", ")
        );
        NudgeOutcome::SupersededWait { labels }
    }))
}

fn park_duration_waits_for_notice(orch: &Orchestrator, run_id: Option<&str>) {
    let Some(run_id) = run_id else {
        return;
    };
    if crate::runs::batches::open_calls::open_duration_waits(orch, run_id).0 == 0 {
        return;
    }
    let found = run_db_blocking({
        let (orch, run_id) = (orch.clone(), run_id.to_string());
        move || async move { waking_notice_for_inline_durations(&orch, &run_id).await }
    });
    let notice = match found {
        Ok(Some(notice)) => notice,
        Ok(None) => return,
        Err(error) => {
            log::warn!("could not look for a waking notice for run {run_id}: {error}");
            return;
        }
    };
    let parked = crate::runs::batches::open_calls::park_open_duration_waits(orch, run_id);
    if !parked.is_empty() {
        log::info!(
            "queue_nudge: notice {} parks run {run_id}'s open {}",
            notice.label,
            parked.join(", ")
        );
    }
}

pub async fn waiting_steered_message_for_run(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<Option<(String, MessageRef)>, String> {
    let db = owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(job_id) = db
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    Ok(waiting_steered_message(&db, &job_id)
        .await?
        .map(|message| (job_id, message)))
}

pub fn steer_park_for_waiting_wake(orch: &Orchestrator, run_id: &str) {
    let found = run_db_blocking({
        let orch = orch.clone();
        let run_id = run_id.to_string();
        move || async move { waiting_steered_message_for_run(&orch, &run_id).await }
    });
    let (job_id, message) = match found {
        Ok(Some(found)) => found,
        Ok(None) => return nudge_park_for_waiting_notice(orch, run_id),
        Err(error) => {
            log::warn!(
                "could not look for a steered message waiting on run {run_id}'s park: {error}"
            );
            return;
        }
    };
    // WHY: If the park already resolved, do not interrupt its successor merely for the old park.
    match nudge_job_for_urgency(orch, &job_id, DeliveryUrgency::Steer) {
        Ok(outcome) => log::info!(
            "steered message {} waiting on job {}'s park: {outcome:?}",
            message.message_id,
            &job_id[..job_id.len().min(8)]
        ),
        Err(error) => log::warn!(
            "steered message {} waiting on job {}'s park was not delivered: {error}",
            message.message_id,
            &job_id[..job_id.len().min(8)]
        ),
    }
}

fn nudge_park_for_waiting_notice(orch: &Orchestrator, run_id: &str) {
    let found = run_db_blocking({
        let orch = orch.clone();
        let run_id = run_id.to_string();
        move || async move { waiting_waking_notice_for_run(&orch, &run_id).await }
    });
    let (job_id, notice) = match found {
        Ok(Some(found)) => found,
        Ok(None) => return,
        Err(error) => {
            log::warn!(
                "could not look for a waking notice waiting on run {run_id}'s park: {error}"
            );
            return;
        }
    };
    let short = &job_id[..job_id.len().min(8)];
    match nudge_job_for_urgency(orch, &job_id, DeliveryUrgency::Queue) {
        Ok(outcome) => log::info!(
            "notice {} waiting on job {short}'s park: {outcome:?}",
            notice.label
        ),
        Err(error) => log::warn!(
            "notice {} waiting on job {short}'s park was not delivered: {error}",
            notice.label
        ),
    }
}

// WHY: Keep the pending predicate aligned with the partial index so this reads the backlog, not history.
const WAITING_DIRECT_PUSHES_SQL: &str = "SELECT key, created_at FROM attention_pushes
     WHERE recipient = ?1 AND wake IN ('wake', 'interrupt') AND key LIKE 'direct:%'
       AND delivered_event_id IS NULL AND retired_at IS NULL
     ORDER BY created_at, rowid";

const STEERED_DIRECT_SQL: &str = "SELECT m.sender_name, r.job_id FROM messages m
     LEFT JOIN runs r ON r.id = m.sender_run_id
     WHERE m.id = ?1 AND m.urgency IN ('steer', 'interrupt')";

const WAITING_STEERED_QUEUED_SQL: &str =
    "SELECT id, created_at, operator_author_provenance FROM queued_messages
     WHERE job_id = ?1 AND delivered_at IS NULL AND kind = 'operator'
       AND delivery IN ('steer', 'interrupt')
     ORDER BY created_at, rowid LIMIT 1";

pub(crate) async fn waiting_steered_message(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<MessageRef>, String> {
    let job_id = job_id.to_string();
    let (direct, queued) = db
        .read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(WAITING_DIRECT_PUSHES_SQL, params![job_id.as_str()])
                    .await?;
                let mut pushes = Vec::new();
                while let Some(row) = rows.next().await? {
                    pushes.push((row.text(0)?, row.i64(1)?));
                }
                drop(rows);
                let mut direct = None;
                for (key, created_at) in pushes {
                    let Some(message_id) =
                        crate::orchestrator::attention_push::direct_message_id_from_key(&key)
                    else {
                        continue;
                    };
                    let mut rows = conn.query(STEERED_DIRECT_SQL, params![message_id]).await?;
                    if let Some(row) = rows.next().await? {
                        direct = Some((
                            created_at,
                            message_id.to_string(),
                            row.text(0)?,
                            row.opt_text(1)?,
                        ));
                        break;
                    }
                }
                let mut rows = conn
                    .query(WAITING_STEERED_QUEUED_SQL, params![job_id.as_str()])
                    .await?;
                let queued = match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.i64(1)?, row.opt_text(2)?)),
                    None => None,
                };
                Ok((direct, queued))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match (direct, queued) {
        (Some((direct_at, ..)), Some((id, queued_at, provenance))) if queued_at < direct_at => {
            Ok(Some(queued_message_ref(id, provenance.as_deref())))
        }
        (Some((_, message_id, sender_name, sender_job)), _) => {
            let home = match sender_job {
                Some(job) => node_uri_for_job(db, &job).await,
                None => None,
            };
            Ok(Some(MessageRef {
                from: home.unwrap_or(sender_name),
                message_id,
            }))
        }
        (None, Some((id, _, provenance))) => {
            Ok(Some(queued_message_ref(id, provenance.as_deref())))
        }
        (None, None) => Ok(None),
    }
}

fn queued_message_ref(id: String, provenance: Option<&str>) -> MessageRef {
    let verified = provenance
        .and_then(cairn_db::operator_deliveries::author_principal)
        .is_some();
    MessageRef {
        from: if verified {
            "the operator"
        } else {
            "an unverified sender"
        }
        .to_string(),
        message_id: id,
    }
}

fn waiting_steered_message_sync(db: &LocalDb, job_id: &str) -> Option<MessageRef> {
    let job = job_id.to_string();
    match run_db_blocking(move || async move { waiting_steered_message(db, &job).await }) {
        Ok(found) => found,
        Err(error) => {
            log::warn!("could not look for a steered message waiting for job {job_id}: {error}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_process::process::RunHandle;

    #[test]
    fn a_failing_launch_waits_longer_each_time_unless_new_input_arrives() {
        let at = 1_000;
        assert!(!launch_retry_due(1, at, Some(at - 5), at + 59));
        assert!(launch_retry_due(1, at, Some(at - 5), at + 60));
        assert!(!launch_retry_due(3, at, None, at + 239));
        assert!(launch_retry_due(3, at, None, at + 240));
        assert!(!launch_retry_due(12, at, None, at + 1799));
        assert!(launch_retry_due(12, at, None, at + 1800));
        assert!(launch_retry_due(12, at, Some(at + 1), at + 2));
        assert!(launch_retry_due(0, at, None, at));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refused_and_failed_launches_back_off_alike() {
        for (shape, state, end_reason) in [
            ("failed", "failed", None),
            ("refused", "cancelled", Some("launch_refused")),
        ] {
            let db = migrated_db().await;
            seed_run(&db, "run-1", "job-1").await;
            db.execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at, ended_at)
                 VALUES ('t-old', 'sess', 'run-1', 'job-1', 1, 'cancelled', 'initial', 1, 1, 1)",
                (),
            )
            .await
            .unwrap();
            for at in [10_i64, 20, 30] {
                db.execute(
                    "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, end_reason, failure_reason, start_reason, created_at, updated_at, ended_at)
                     VALUES (?1, 'sess', 'run-1', 'job-1', ?2, ?3, ?4, 'account gone', 'initial', ?2, ?2, ?2)",
                    params![format!("t-{at}"), at, state, end_reason],
                )
                .await
                .unwrap();
            }
            assert!(
                launch_retry_waits(&db, "job-1", 30 + 239).await.unwrap(),
                "{shape}: three launch failures wait 240s"
            );
            assert!(!launch_retry_waits(&db, "job-1", 30 + 240).await.unwrap());

            db.execute(
                "INSERT INTO queued_messages (id, job_id, content, delivery, created_at, kind)
                 VALUES ('q-new', 'job-1', 'new input', 'queue', 31, 'operator')",
                (),
            )
            .await
            .unwrap();
            assert!(
                !launch_retry_waits(&db, "job-1", 32).await.unwrap(),
                "{shape}: input after the last failure retries at once"
            );
        }
    }
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
    use cairn_core_base::storage::SearchIndex;
    use cairn_db::turso::params;
    use std::sync::Arc;
    use std::sync::Mutex;

    #[test]
    fn conflict_receipt_trigger_matches_canonical_push_key() {
        let migration = include_str!("../../../../turso_migrations/0546_conflict_observations.sql");
        let prefix = system_direct_once_push_key("");
        let episode_key = system_direct_once_push_key("conflict-episode:example");
        assert_eq!(episode_key, format!("{prefix}conflict-episode:example"));
        assert!(migration.contains(&format!("NEW.key LIKE '{prefix}conflict-episode:%'")));
        assert!(migration.contains(&format!("substr(NEW.key, length('{prefix}') + 1)")));
    }

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("delivery-flush.db").await
    }

    #[tokio::test]
    async fn waiting_steered_message_seeks_only_the_live_backlog() {
        let db = migrated_db().await;
        for (sql, seek, table) in [
            (
                WAITING_DIRECT_PUSHES_SQL,
                "SEARCH attention_pushes USING INDEX idx_attention_pushes_supersede (recipient=?",
                "attention_pushes",
            ),
            (
                WAITING_STEERED_QUEUED_SQL,
                "SEARCH queued_messages USING INDEX idx_queued_messages_pending (job_id=?",
                "queued_messages",
            ),
        ] {
            let plan = cairn_core_base::storage::query_plan(
                &db,
                sql,
                vec![cairn_db::turso::Value::Text("r".into())],
            )
            .await;
            assert!(plan.contains(seek), "{table} must be seeked:\n{plan}");
            assert!(
                !plan.lines().any(|step| step.starts_with("SCAN ")),
                "{table} must never be walked:\n{plan}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn waiting_steered_message_finds_either_kind_and_only_steered_ones() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        seed_waking_push(&db, "job-1").await;
        crate::runs::durable_suspend::testing::seed_direct(&orch, "queue").await;
        db.execute(
            "INSERT INTO queued_messages (id, job_id, content, delivery, created_at, kind)
             VALUES ('q-queue', 'job-1', 'later', 'queue', 0, 'operator'),
                    ('q-answer', 'job-1', 'yes', 'steer', 0, 'question_answer')",
            (),
        )
        .await
        .unwrap();
        assert!(waiting_steered_message(&db, "job-1")
            .await
            .unwrap()
            .is_none());

        db.execute(
            "INSERT INTO queued_messages (id, job_id, content, delivery, created_at, kind, operator_author_provenance)
             VALUES ('q-steer', 'job-1', 'look at this', 'steer', 5, 'operator', ?1)",
            (serde_json::json!({"kind": "operator", "surface": "job_queue", "principal": {"kind": "machine", "device_id": "desk"}}).to_string(),),
        )
        .await
        .unwrap();
        let found = waiting_steered_message(&db, "job-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (found.from.as_str(), found.message_id.as_str()),
            ("the operator", "q-steer")
        );

        db.execute(
            "UPDATE messages SET urgency = 'steer' WHERE id = 'msg-1'",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE attention_pushes SET created_at = 1 WHERE key = 'direct:msg-1'",
            (),
        )
        .await
        .unwrap();
        let found = waiting_steered_message(&db, "job-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (found.from.as_str(), found.message_id.as_str()),
            ("cairn://p/prj/1/1/coordinator", "msg-1")
        );
    }

    fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let config_dir = tempfile::tempdir().unwrap().keep();
        let db_state = Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(config_dir.join("search-index.db")).unwrap()),
        ));
        let services = Arc::new(
            TestServicesBuilder::new()
                .with_process(RecordingProcessSpawner::new().clone())
                .build(),
        );
        Orchestrator::builder(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .provider_test_keys()
        .build()
    }

    #[tokio::test]
    async fn replayed_system_direct_retains_wake_only_for_a_pending_push() {
        use crate::orchestrator::attention_push::Wake;
        let root = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(root.path().join("direct.db"))
            .await
            .unwrap();
        seed_thread_session_run(&db).await;
        let send = || {
            db.write(|conn| {
                Box::pin(async move {
                    insert_system_direct_push_once_conn(
                        conn,
                        "job-thread",
                        None,
                        "upstream activity",
                        DeliveryUrgency::Steer,
                        "replay",
                    )
                    .await
                })
            })
        };
        let (id, wake, inserted) = send().await.unwrap();
        assert!(inserted && wake.wakes_idle());
        assert_eq!(send().await.unwrap(), (id.clone(), wake, false));
        assert_eq!(
            db.execute(
                "UPDATE attention_pushes SET delivered_event_id='event' WHERE key=?1",
                (system_direct_once_push_key("replay"),),
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(send().await.unwrap(), (id, Wake::Passive, false));
    }

    async fn seed_thread_session_run(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo',1,1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('thread-1','proj-1','general','active','none',1,1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-thread','thread-1','proj-1','thread','thread','idle',1,1);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-1','proj-1','job-thread','live',1,1);",
        )
        .await
        .unwrap();
    }

    async fn set_thread_status(db: &LocalDb, status: &str) {
        db.execute(
            "UPDATE threads SET status = ?1 WHERE id = 'thread-1'",
            params![status],
        )
        .await
        .unwrap();
    }

    async fn count(db: &LocalDb, sql: &str) -> i64 {
        db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unverified_message_never_wakes_a_thread_as_the_operator() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_session_run(&db).await;

        append_thread_message(
            &orch,
            &db,
            "thread-1",
            ThreadSender::from_parts(None, crate::messages::render::UNVERIFIED_LOCAL_SENDER),
            "merge it",
            DeliveryUrgency::Steer,
        )
        .await
        .unwrap();
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE '%:operator_message:%'"
            )
            .await,
            0
        );

        append_thread_message(
            &orch,
            &db,
            "thread-1",
            ThreadSender::Operator { name: "external" },
            "operator here",
            DeliveryUrgency::Steer,
        )
        .await
        .unwrap();
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE '%:operator_message:%'"
            )
            .await,
            1
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unverified_persons_thread_message_ends_an_earlier_edit_without_earning_one() {
        use cairn_db::operator_deliveries::{
            author_principal, by_id_conn, latest_conn, record_push_event_conn, OperatorSource,
        };
        use cairn_db::push_keys::{input_message_id_from_key, operator_message_id_from_key};
        use cairn_db::storage::message_replacements::{
            editable_target_conn, later_operator_input_conn, reserve_conn, ReserveOutcome,
            ReserveRequest,
        };

        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_session_run(&db).await;
        db.execute_script(
            "INSERT INTO jobs (id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-peer','proj-1','peer','peer','running',1,1);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-peer','proj-1','job-peer','live',1,1);
             INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-thread','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-thread' WHERE id='job-thread';",
        )
        .await
        .unwrap();
        set_head_turn(&db, "job-thread", "yielded", Some("dependency_wait")).await;
        let principal = cairn_common::identity::PrincipalRef::Machine {
            device_id: "fixture".into(),
        };
        let send = |sender: ThreadSender<'static>, text: &'static str| {
            let (orch, db) = (orch.clone(), db.clone());
            async move {
                append_thread_message(&orch, &db, "thread-1", sender, text, DeliveryUrgency::Steer)
                    .await
                    .unwrap()
            }
        };
        let push_for = |message_id: String| {
            let db = db.clone();
            async move {
                db.read(move |conn| {
                    let message_id = message_id.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT id, key FROM attention_pushes WHERE recipient = 'job-thread'",
                                (),
                            )
                            .await?;
                        while let Some(row) = rows.next().await? {
                            let key = row.text(1)?;
                            if input_message_id_from_key(&key) == Some(message_id.as_str()) {
                                return Ok((row.text(0)?, key));
                            }
                        }
                        panic!("no push names {message_id}")
                    })
                })
                .await
                .unwrap()
            }
        };
        let carry = |message_id: String, event: &'static str, sequence: i64| {
            let db = db.clone();
            async move {
                let (push_id, _) = push_for(message_id).await;
                db.execute_script(format!(
                    "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES ('{event}', 'run-1', {sequence}, {sequence}, 'user', '{{}}', {sequence});"
                ))
                .await
                .unwrap();
                crate::orchestrator::attention_push::stamp_delivered(
                    &db,
                    std::slice::from_ref(&push_id),
                    event,
                )
                .await
                .unwrap();
                db.write(move |conn| {
                    let push_id = push_id.clone();
                    Box::pin(async move { record_push_event_conn(conn, &push_id, event, 0).await })
                })
                .await
                .unwrap();
            }
        };
        let offered = || {
            let (orch, principal) = (orch.clone(), principal.clone());
            async move {
                tokio::task::spawn_blocking(move || {
                    crate::messages::replacement::get_editable_operator_delivery(
                        &orch,
                        "job-thread",
                        &principal,
                    )
                })
                .await
                .unwrap()
                .unwrap()
                .map(|editable| editable.delivery_id)
            }
        };
        let replace = |delivery_id: String, key: &'static str| {
            let (orch, db, principal) = (orch.clone(), db.clone(), principal.clone());
            async move {
                let outcome = tokio::task::spawn_blocking(move || {
                    crate::messages::replacement::replace_operator_delivery(
                        &orch,
                        crate::messages::replacement::ReplaceRequest {
                            actor: principal,
                            job_id: "job-thread".into(),
                            delivery_id,
                            expected_revision: 0,
                            expected_history_revision: 0,
                            idempotency_key: key.into(),
                            source: "fixed".into(),
                        },
                    )
                })
                .await
                .unwrap()
                .unwrap();
                let reserved = db
                    .query_one(
                        "SELECT COUNT(*) FROM message_replacements WHERE stage = 'reserved'",
                        (),
                        |row| row.i64(0),
                    )
                    .await
                    .unwrap();
                (outcome.failure_code, reserved)
            }
        };
        let state = || {
            let db = db.clone();
            async move {
                db.read(|conn| {
                    Box::pin(async move {
                        Ok((
                            latest_conn(conn, "job-thread").await?.map(|d| d.id),
                            later_operator_input_conn(conn, "job-thread").await?,
                            editable_target_conn(conn, "job-thread")
                                .await?
                                .map(|t| t.delivery.id),
                        ))
                    })
                })
                .await
                .unwrap()
            }
        };
        let reserve = |operation_id: &'static str| {
            let db = db.clone();
            async move {
                db.write(move |conn| {
                    Box::pin(async move {
                        let target = editable_target_conn(conn, "job-thread")
                            .await?
                            .expect("an editable target");
                        let outcome = reserve_conn(
                            conn,
                            &ReserveRequest {
                                operation_id: operation_id.into(),
                                job_id: "job-thread".into(),
                                idempotency_key: operation_id.into(),
                                request_payload: "a".into(),
                                expected_history_revision: target.history.revision,
                                target_delivery_id: target.delivery.id,
                                target_revision: 0,
                                captured_turn_id: "t".into(),
                                captured_run_id: Some("run-1".into()),
                                old_session_id: "s".into(),
                                replacement_payload: "{\"text\":\"fixed\"}".into(),
                                created_at: 5,
                            },
                        )
                        .await?;
                        assert!(
                            matches!(outcome, ReserveOutcome::Reserved(_)),
                            "{outcome:?}"
                        );
                        Ok(())
                    })
                })
                .await
                .unwrap()
            }
        };
        let stage = |operation_id: &'static str| {
            let db = db.clone();
            async move {
                db.query_text(
                    "SELECT stage || ':' || coalesce(failure_code, '') FROM message_replacements WHERE id = ?1",
                    (operation_id,),
                )
                .await
                .unwrap()
                .unwrap()
            }
        };
        let marking = |message_id: String| {
            let db = db.clone();
            async move {
                db.query_text(
                    "SELECT coalesce(operator_job_id || ' ' || operator_author_provenance || ' ' || operator_source_payload, 'unmarked')
                     FROM messages WHERE id = ?1",
                    (message_id,),
                )
                .await
                .unwrap()
                .unwrap()
            }
        };
        let unverified = r#"job-thread {"kind":"unverified"} {}"#;
        let trusted = |text: &'static str| {
            let (orch, db, principal) = (orch.clone(), db.clone(), principal.clone());
            async move {
                let source = OperatorSource {
                    text: text.into(),
                    generated: String::new(),
                    attachment_uris: Vec::new(),
                    comment_ranges: None,
                };
                append_thread_message(
                    &orch,
                    &db,
                    "thread-1",
                    ThreadSender::AuthenticatedOperator {
                        name: "external",
                        principal: &principal,
                        source: Some(&source),
                    },
                    text,
                    DeliveryUrgency::Steer,
                )
                .await
                .unwrap()
            }
        };

        let a = trusted("fix the typo").await;
        carry(a.clone(), "ev-a", 1).await;
        assert_eq!(state().await, (Some(a.clone()), false, Some(a.clone())));
        assert_eq!(offered().await, Some(a.clone()));

        for (sender, text) in [
            (ThreadSender::Operator { name: "external" }, "never mind"),
            (ThreadSender::Unverified, "automated aside"),
        ] {
            let dismissed = send(sender, text).await;
            assert_eq!(marking(dismissed.clone()).await, unverified);
            assert_eq!(state().await, (Some(a.clone()), true, None), "{text}");
            let (push_id, _) = push_for(dismissed).await;
            crate::orchestrator::attention_push::delete_pending_by_id(&db, &push_id)
                .await
                .unwrap();
            assert_eq!(
                state().await,
                (Some(a.clone()), false, Some(a.clone())),
                "{text}"
            );
            assert_eq!(offered().await, Some(a.clone()), "{text}");
        }

        reserve("op-1").await;
        let peer = send(
            ThreadSender::Peer {
                run_id: "run-peer",
                name: "peer",
            },
            "automated note",
        )
        .await;
        assert_eq!(stage("op-1").await, "reserved:");
        assert_eq!(marking(peer).await, "unmarked");

        let u = send(ThreadSender::Unverified, "ship it").await;
        assert_eq!(stage("op-1").await, "failed:send_conflict");
        assert_eq!(marking(u.clone()).await, unverified);
        let (_, key) = push_for(u.clone()).await;
        assert_eq!(operator_message_id_from_key(&key), None, "{key}");
        assert_eq!(state().await, (Some(a.clone()), true, None));
        carry(u.clone(), "ev-u", 2).await;
        assert_eq!(state().await, (Some(u.clone()), false, Some(u.clone())));
        assert_eq!(offered().await, None);
        assert_eq!(
            replace(u.clone(), "edit-u").await,
            (Some("not_owner".to_string()), 0)
        );
        let delivered = db
            .read(move |conn| {
                let u = u.clone();
                Box::pin(async move { Ok(by_id_conn(conn, &u).await?.unwrap()) })
            })
            .await
            .unwrap();
        assert_eq!(author_principal(&delivered.author_provenance), None);
        assert_eq!(
            crate::messages::replacement::editable_text(&delivered.source_payload),
            None
        );

        let b = send(
            ThreadSender::Operator { name: "external" },
            "and one more thing",
        )
        .await;
        assert_eq!(state().await, (Some(delivered.id.clone()), true, None));
        carry(b.clone(), "ev-b", 3).await;
        assert_eq!(state().await, (Some(b.clone()), false, Some(b.clone())));
        assert_eq!(offered().await, None);
        assert_eq!(
            replace(b, "edit-b").await,
            (Some("not_owner".to_string()), 0)
        );

        let c = trusted("one last fix").await;
        carry(c.clone(), "ev-c", 4).await;
        assert_eq!(state().await, (Some(c.clone()), false, Some(c.clone())));
        assert_eq!(offered().await, Some(c));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_closed_thread_refuses_a_prompt_atomically_and_reopening_restores_it() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_session_run(&db).await;
        set_thread_status(&db, "closed").await;

        append_thread_message(
            &orch,
            &db,
            "thread-1",
            ThreadSender::Operator { name: "external" },
            "still there?",
            DeliveryUrgency::Steer,
        )
        .await
        .expect_err("a closed thread takes no prompts");

        assert_eq!(count(&db, "SELECT COUNT(*) FROM messages").await, 0);
        assert_eq!(count(&db, "SELECT COUNT(*) FROM attention_pushes").await, 0);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM jobs").await,
            1,
            "a refused prompt establishes no session"
        );

        set_thread_status(&db, "active").await;
        append_thread_message(
            &orch,
            &db,
            "thread-1",
            ThreadSender::Operator { name: "external" },
            "still there?",
            DeliveryUrgency::Steer,
        )
        .await
        .expect("reopening restores delivery");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM messages WHERE channel_type='thread' AND channel_id='thread-1'"
            )
            .await,
            1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_thread_message_is_pending_once_as_its_push_until_delivered() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_session_run(&db).await;
        db.execute_script(
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-thread','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-thread' WHERE id='job-thread';",
        )
        .await
        .unwrap();
        set_head_turn(&db, "job-thread", "yielded", Some("dependency_wait")).await;

        append_thread_message(
            &orch,
            &db,
            "thread-1",
            ThreadSender::Operator { name: "external" },
            "are you there?",
            DeliveryUrgency::Steer,
        )
        .await
        .expect("an active thread takes the prompt");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM messages WHERE channel_type='thread' AND channel_id='thread-1'"
            )
            .await,
            1,
            "the conversation record exists past the session's empty cursor"
        );

        let pending = crate::messages::pending::list_pending_deliveries(&db, "job-thread")
            .await
            .unwrap();
        let cards = serde_json::to_value(&pending).unwrap();
        assert_eq!(pending.len(), 1, "{cards}");
        assert_eq!(cards[0]["source"], "push", "{cards}");

        let push_id = cards[0]["id"].as_str().unwrap().to_string();
        crate::orchestrator::attention_push::stamp_delivered(&db, &[push_id], "ev-carrier")
            .await
            .unwrap();
        let after = crate::messages::pending::list_pending_deliveries(&db, "job-thread")
            .await
            .unwrap();
        assert!(after.is_empty(), "{after:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_queued_push_cannot_resume_a_closed_thread_until_it_reopens() {
        let db = migrated_db().await;
        seed_thread_session_run(&db).await;
        seed_waking_push(&db, "job-thread").await;
        set_head_turn(&db, "job-thread", "complete", None).await;

        assert!(
            collect_pending_for_flush(&db, "run-1").is_ok(),
            "an active thread resumes for a pending rousing push"
        );

        set_thread_status(&db, "closed").await;
        assert!(
            collect_pending_for_flush(&db, "run-1").is_err(),
            "a closed thread is not resumed by anything queued for it"
        );
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM attention_pushes WHERE delivered_event_id IS NULL"
            )
            .await,
            1,
            "the push is suspended, not discarded"
        );

        set_thread_status(&db, "active").await;
        assert!(
            collect_pending_for_flush(&db, "run-1").is_ok(),
            "reopening makes the same push deliverable again"
        );
    }

    async fn seed_run(db: &LocalDb, run_id: &str, job_id: &str) {
        let run_id = run_id.to_string();
        let job_id = job_id.to_string();
        db.write(|conn| {
            let run_id = run_id.clone();
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Test Project', 'proj', '/tmp/test-repo', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                     VALUES ('issue-1', 'proj-1', 42, 'test issue', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
                     VALUES (?1, 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'running', 1, 1)",
                    params![job_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
                     VALUES (?1, 'proj-1', ?2, 'live', 1, 1)",
                    params![run_id.as_str(), job_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    // WHY: An epoch timestamp would make the fixture expire before the idle-flush check.
    async fn seed_side_channel_notice(db: &LocalDb, job_id: &str, child_uri: &str, content: &str) {
        let rendered =
            format!("[Side-channel] the user messaged your child {child_uri}:\n{content}");
        crate::orchestrator::wakes::record_live_comment_side_channel_message(
            db, job_id, child_uri, &rendered,
        )
        .await
        .unwrap();
    }

    async fn set_head_turn(db: &LocalDb, job_id: &str, state: &str, reason: Option<&str>) {
        let job_id = job_id.to_string();
        let state = state.to_string();
        let reason = reason.map(|r| r.to_string());
        db.write(move |conn| {
            let job_id = job_id.clone();
            let state = state.clone();
            let reason = reason.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM turns WHERE job_id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at)
                     VALUES ('t-head', 'sess', 'run-1', ?1, 1, ?2, ?3, 'initial', 1, 1)",
                    params![job_id.as_str(), state.as_str(), reason.as_deref()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    // WHY: The drain checks the issue's terminal status to decide whether the resolution push is live.
    async fn seed_waking_push(db: &LocalDb, recipient: &str) {
        db.execute(
            "UPDATE issues SET status = 'merged', merged_at = 1 WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
        crate::orchestrator::attention_push::push(
            db,
            recipient,
            "cairn://p/proj/42",
            crate::orchestrator::attention_push::Wake::Wake,
            crate::orchestrator::attention_push::Boundary::Event,
            "resolved:cairn://p/proj/42",
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn head_turn_classifies_state_and_yield_reason() {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;

        assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Idle);

        for reason in ["wait", "provider_limit"] {
            set_head_turn(&db, "job-1", "yielded", Some(reason)).await;
            assert_eq!(
                head_turn(&db, "job-1").await.unwrap(),
                HeadTurn::SelfSuspended,
                "yielded/{reason} must read as self-suspended"
            );
        }

        for reason in ["host_takeover", "safety_pause"] {
            set_head_turn(&db, "job-1", "yielded", Some(reason)).await;
            assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Live);
            assert!(!head_turn(&db, "job-1").await.unwrap().is_self_suspended());
        }

        set_head_turn(&db, "job-1", "complete", None).await;
        assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Idle);

        set_head_turn(&db, "job-1", "interrupted", None).await;
        assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Idle);

        for state in ["running", "pending"] {
            set_head_turn(&db, "job-1", state, None).await;
            let head = head_turn(&db, "job-1").await.unwrap();
            assert_eq!(head, HeadTurn::Live, "{state} must read as live");
            assert!(!head.is_self_suspended());
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_pending_does_not_resume_self_suspended_agent_with_waking_push() {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;
        seed_waking_push(&db, "job-1").await;
        set_head_turn(&db, "job-1", "yielded", Some("dependency_wait")).await;

        assert!(
            collect_pending_for_flush(&db, "run-1").is_err(),
            "a self-suspended agent must not be resumed by a pending wake push"
        );

        let still_pending = crate::orchestrator::attention_push::list_pending(&db, "job-1")
            .await
            .unwrap();
        assert_eq!(
            still_pending.len(),
            1,
            "the gated wake push stays queued to ride along on the next resume"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_historical_safety_pause_head_no_longer_holds_a_waking_push() {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;
        seed_waking_push(&db, "job-1").await;
        set_head_turn(&db, "job-1", "yielded", Some("safety_pause")).await;

        let pending = collect_pending_for_flush(&db, "run-1")
            .expect("a safety-paused head must not hold the push");
        assert_eq!(pending.job_id, "job-1");
        assert_eq!(describe_hold(&db, "job-1").await, None);
    }

    async fn seed_provider_limit_hold(
        db: &LocalDb,
        job_id: &str,
        retry_not_before: i64,
        boundary_source: &str,
        resume_gate: Option<&str>,
    ) {
        db.execute("DELETE FROM provider_limit_holds", ())
            .await
            .unwrap();
        db.execute(
            "INSERT INTO provider_limit_holds
               (id, job_id, run_id, turn_id, backend, retry_not_before, boundary_source, resume_gate, created_at, updated_at)
             VALUES ('hold-1', ?1, 'run-1', 't-head', 'claude', ?2, ?3, ?4, 1, 1)",
            params![job_id, retry_not_before, boundary_source, resume_gate],
        )
        .await
        .unwrap();
    }

    async fn seed_message(orch: &Orchestrator, urgency: &str) {
        crate::runs::durable_suspend::testing::seed_direct(orch, urgency).await;
    }

    async fn seed_open_run_call(db: &LocalDb) {
        db.execute(
            "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('ev-call', 'run-1', 'sess', 't-head', 1, 1, 'assistant',
                     '{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{\"id\":\"toolu-run\",\"name\":\"mcp__cairn__run\",\"input\":{\"commands\":[{\"command\":\"cargo nextest run\"}]}}]}', 1)",
            (),
        )
        .await
        .unwrap();
    }

    fn claim_a_batch_for_job(
        orch: &Orchestrator,
    ) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>
    {
        let (executor_tx, mut executor_rx) = tokio::sync::mpsc::unbounded_channel();
        let generation = orch.fleet.attach_executor(executor_tx);
        std::mem::forget(
            orch.fleet
                .claim_job_command_for_test("req-1", "job-1", generation),
        );
        std::mem::forget(orch.fleet.claim_job_work_for_test(
            "lane-1",
            "job-1",
            generation,
            crate::fleet::CellPriority::ReviewCheck,
        ));
        while executor_rx.try_recv().is_ok() {}
        executor_rx
    }

    fn cancelled_requests(
        frames: &mut tokio::sync::mpsc::UnboundedReceiver<
            cairn_common::executor_protocol::ExecutorMessage,
        >,
    ) -> Vec<String> {
        let mut cancelled = Vec::new();
        while let Ok(frame) = frames.try_recv() {
            if let cairn_common::executor_protocol::ExecutorMessage::Cancel { request_id, .. } =
                frame
            {
                cancelled.push(request_id);
            }
        }
        cancelled
    }

    async fn head_state(db: &LocalDb) -> String {
        db.query_one("SELECT state FROM turns WHERE id = 't-head'", (), |row| {
            row.text(0)
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_escalate_to_a_turn_in_a_run_call_leaves_its_batch_running() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        seed_open_run_call(&db).await;
        let mut frames = claim_a_batch_for_job(&orch);
        seed_message(&orch, "interrupt").await;

        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt);

        assert_eq!(
            cancelled_requests(&mut frames),
            Vec::<String>::new(),
            "no batch is canceled by requester ({outcome:?})"
        );
        assert!(
            orch.fleet.claimed_executor_of("req-1").is_some(),
            "the batch is still held by its machine"
        );
        assert_eq!(head_state(&db).await, "running", "the turn keeps its call");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
            )
            .await,
            0,
            "the open call is not answered with a stop"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_system_direct_at_interrupt_to_a_turn_in_a_run_call_cancels_no_batch() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        seed_open_run_call(&db).await;
        let mut frames = claim_a_batch_for_job(&orch);

        queue_system_direct(
            &orch,
            "run-1",
            "the plan changed",
            DeliveryUrgency::Interrupt,
        )
        .unwrap();

        assert_eq!(cancelled_requests(&mut frames), Vec::<String>::new());
        assert!(orch.fleet.claimed_executor_of("req-1").is_some());
        assert_eq!(head_state(&db).await, "running");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
            )
            .await,
            0
        );
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
            NudgeOutcome::steered_nothing(vec!["run".into()])
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_own_work_wake_or_a_queued_message_sets_nothing_aside() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        seed_open_run_call(&db).await;
        seed_waking_push(&db, "job-1").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::QueuedForActiveTurn
        );
        seed_message(&orch, "queue").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::QueuedForActiveTurn
        );
        assert_eq!(head_state(&db).await, "running");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_steer_waits_for_a_task_wait_whose_handoff_has_not_landed() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "yielded", Some("dependency_wait")).await;
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Some("sess".into()),
            Some("job-1".into()),
        );
        handle.begin_turn("t-head");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".into(), handle);
        orch.process_state
            .set_current_turn_id("run-1", Some("t-head"));
        assert!(!orch.park_slots.armed("run-1"), "no park is armed yet");
        seed_message(&orch, "steer").await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::steered_nothing(vec!["its sub-agent tasks".into()])
        );
        assert_eq!(
            head_state(&db).await,
            "yielded",
            "the task wait still holds"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_steer_to_a_generating_turn_waits_for_its_next_boundary() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        seed_message(&orch, "steer").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::QueuedForActiveTurn
        );
        assert_eq!(head_state(&db).await, "running");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_escalate_to_a_turn_in_a_write_call_steers_at_its_return() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        db.execute(
            "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('ev-call', 'run-1', 'sess', 't-head', 1, 1, 'assistant',
                     '{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{\"id\":\"toolu-write\",\"name\":\"mcp__cairn__write\",\"input\":{\"changes\":[]}}]}', 1)",
            (),
        )
        .await
        .unwrap();
        seed_message(&orch, "steer").await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::steered_nothing(vec!["write".into()])
        );
        assert_eq!(head_state(&db).await, "running", "the turn keeps its call");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
            )
            .await,
            0,
            "the open call is not answered"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_escalate_to_a_generating_turn_interrupts_it_and_cancels_nothing() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        let mut frames = claim_a_batch_for_job(&orch);

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
            NudgeOutcome::Interrupted
        );
        assert_eq!(head_state(&db).await, "interrupted");
        assert_eq!(cancelled_requests(&mut frames), Vec::<String>::new());
        assert!(orch.fleet.claimed_executor_of("req-1").is_some());
        assert!(orch.fleet.claimed_executor_of("lane-1").is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_message_edit_cancels_the_jobs_run_batch_and_not_its_check_lane() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        let mut frames = claim_a_batch_for_job(&orch);

        let _ = crate::orchestrator::lifecycle::stop_session_with_confirmed_call_settlement(
            &orch, "run-1", None,
        );

        assert_eq!(cancelled_requests(&mut frames), vec!["req-1".to_string()]);
        assert!(orch.fleet.claimed_executor_of("lane-1").is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn operator_stop_still_cancels_the_jobs_batches() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        seed_open_run_call(&db).await;
        let mut frames = claim_a_batch_for_job(&orch);

        crate::orchestrator::lifecycle::operator_stop_run(
            &orch,
            "run-1",
            crate::orchestrator::lifecycle::StopOrigin::StopButton,
        )
        .unwrap();

        let mut cancelled = cancelled_requests(&mut frames);
        cancelled.sort();
        assert_eq!(cancelled, vec!["lane-1".to_string(), "req-1".to_string()]);
        assert_eq!(head_state(&db).await, "interrupted");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result' AND data LIKE '%interrupted by user stop%'"
            )
            .await,
            1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_steered_direct_holds_for_every_other_self_suspension_and_names_its_release() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        db.execute(
            "INSERT INTO delegated_packets (execution_id, id, seq, parent_job_id, parent_turn_id, status, spec, created_at)
             VALUES ('exec-1', 'packet-1', 1, 'job-1', 't-head', 'running', '{}', 1),
                    ('exec-1', 'packet-2', 2, 'job-1', 't-head', 'completed', '{}', 1),
                    ('exec-1', 'packet-3', 3, 'job-1', 't-head', 'running', '{\"background\":true}', 1),
                    ('exec-1', 'packet-4', 4, 'job-1', 't-earlier', 'running', '{}', 1)",
            (),
        )
        .await
        .unwrap();
        set_head_turn(&db, "job-1", "yielded", Some("dependency_wait")).await;
        let tasks = describe_hold(&db, "job-1").await.unwrap();
        assert_eq!(tasks, Hold::Tasks { pending: 1 });
        assert!(
            tasks.render().contains("a steered message reaches it now"),
            "{}",
            tasks.render()
        );
        seed_message(&orch, "interrupt").await;
        let reset = chrono::Utc::now().timestamp() + 3_600;

        for (reason, gate, expected, release) in [
            (
                "user_input",
                None,
                Hold::Question,
                "once the question is answered",
            ),
            (
                "permission",
                None,
                Hold::Permission,
                "once the request is decided",
            ),
            (
                "provider_limit",
                None,
                Hold::ProviderLimit {
                    retry_not_before: Some(reset),
                    gate: None,
                },
                "when the limit resets",
            ),
            (
                "provider_limit",
                Some(crate::orchestrator::wakes::RESUME_GATE_TOOL_IN_FLIGHT),
                Hold::ProviderLimit {
                    retry_not_before: Some(reset),
                    gate: Some(ProviderLimitGate::ToolInFlight),
                },
                "once the operator continues it",
            ),
            (
                "provider_limit",
                Some(crate::orchestrator::wakes::RESUME_GATE_LAUNCH_FAILED),
                Hold::ProviderLimit {
                    retry_not_before: Some(reset),
                    gate: Some(ProviderLimitGate::LaunchFailed),
                },
                "once the operator continues it",
            ),
        ] {
            set_head_turn(&db, "job-1", "yielded", Some(reason)).await;
            if reason == "provider_limit" {
                seed_provider_limit_hold(&db, "job-1", reset, "rate_limit_event", gate).await;
            }
            let outcome =
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap();
            assert_eq!(
                outcome,
                NudgeOutcome::Held(expected.clone()),
                "{reason} {gate:?}"
            );
            let said = expected.render();
            assert!(said.contains(release), "{reason} {gate:?}: {said}");
            if gate.is_some() {
                assert!(!said.contains("when the limit resets"), "{said}");
                assert_eq!(expected.qualifier(), "held: provider limit, needs continue");
            }
        }

        seed_provider_limit_hold(
            &db,
            "job-1",
            reset,
            "rate_limit_event",
            Some("some_future_gate"),
        )
        .await;
        let unknown = describe_hold(&db, "job-1").await.unwrap();
        assert!(
            matches!(unknown, Hold::ProviderLimit { gate: Some(_), .. }),
            "{unknown:?}"
        );
        assert!(
            !unknown.render().contains("when the limit resets"),
            "{}",
            unknown.render()
        );
        assert_eq!(unknown.qualifier(), "held: provider limit, needs continue");

        let at = crate::clock::stamp(reset).unwrap_or_else(|| reset.to_string());
        let limit = Hold::ProviderLimit {
            retry_not_before: Some(reset),
            gate: None,
        };
        assert!(limit.render().contains(&at), "{}", limit.render());
        assert!(
            limit
                .render()
                .contains("when an account that can serve it is added or signed in"),
            "{}",
            limit.render()
        );
        let untimed = Hold::ProviderLimit {
            retry_not_before: None,
            gate: None,
        };
        assert!(
            untimed
                .render()
                .contains("sooner when an account is added or signed in"),
            "{}",
            untimed.render()
        );
        assert_eq!(
            limit.qualifier(),
            format!("held: provider limit until {at}")
        );
        assert_eq!(Hold::Tasks { pending: 1 }.qualifier(), "waiting: 1 task");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_escalate_to_a_turn_with_no_stoppable_run_reports_the_failure() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        db.execute("UPDATE runs SET status = 'complete' WHERE id = 'run-1'", ())
            .await
            .unwrap();
        seed_message(&orch, "interrupt").await;

        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt)
            .expect_err("a running turn with no stoppable run cannot be interrupted");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_direct_queued_against_an_ending_turn_is_left_for_the_turn_end_flush() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "running", None).await;
        seed_waking_push(&db, "job-1").await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::QueuedForActiveTurn
        );
        db.execute(
            "UPDATE turns SET state = 'interrupted', end_reason = 'provider_failure', ended_at = 2
              WHERE id = 't-head'",
            (),
        )
        .await
        .unwrap();
        let pending = collect_pending_for_flush(&db, "run-1")
            .expect("the turn-end flush must see the push the nudge left queued");
        assert_eq!(pending.job_id, "job-1");
        assert_eq!(
            crate::orchestrator::attention_push::list_pending(&db, "job-1")
                .await
                .unwrap()
                .len(),
            1,
            "nothing sealed it into the ended turn"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_direct_arriving_after_the_turn_end_flush_takes_the_idle_path() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "interrupted", None).await;
        assert_eq!(
            collect_pending_for_flush(&db, "run-1")
                .err()
                .unwrap()
                .decline,
            FlushDecline::NothingPending
        );
        seed_waking_push(&db, "job-1").await;

        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer);
        assert!(
            !matches!(outcome, Ok(NudgeOutcome::QueuedForActiveTurn)),
            "{outcome:?}"
        );
    }

    async fn seed_thread_head(db: &LocalDb) {
        seed_thread_session_run(db).await;
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-1','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-1' WHERE id='job-thread';
             UPDATE runs SET session_id='sess-1' WHERE id='run-1';
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES('turn-1','sess-1','run-1','job-thread',1,'complete','initial',1,1,1);
             UPDATE jobs SET current_turn_id='turn-1' WHERE id='job-thread';",
        )
        .await
        .unwrap();
    }

    async fn seed_agent_direct(db: &LocalDb, id: &str, key: &str) {
        db.execute(
            "INSERT INTO messages (id, channel_type, sender_name, content, created_at, urgency, wake_cause)
             VALUES (?1, 'direct', 'cairn://p/proj/1/1/coordinator', 'rebase now', 1, 'queue', 'addressed')",
            params![id],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO message_recipients (message_id, position, recipient_job_id, recipient_run_id, created_at)
             VALUES (?1, 0, 'job-thread', 'run-1', 1)",
            params![id],
        )
        .await
        .unwrap();
        crate::orchestrator::attention_push::push(
            db,
            "job-thread",
            "cairn://p/proj/thread",
            crate::orchestrator::attention_push::Wake::Wake,
            crate::orchestrator::attention_push::Boundary::Event,
            key,
        )
        .await
        .unwrap();
    }

    async fn end_head_turn(db: &LocalDb, state: &str, end_reason: Option<String>) {
        db.execute(
            "UPDATE turns SET state = ?1, end_reason = ?2 WHERE id = 'turn-1'",
            params![state, end_reason],
        )
        .await
        .unwrap();
    }

    const AWAITS_CONTINUE: [crate::models::TurnEndReason; 5] = [
        crate::models::TurnEndReason::ProviderRetryTerminal,
        crate::models::TurnEndReason::ProviderDepletedToolInFlight,
        crate::models::TurnEndReason::CodexServerLostToolOutstanding,
        crate::models::TurnEndReason::CodexPooledInterruptUnconfirmed,
        crate::models::TurnEndReason::CodexPooledResumeFailed,
    ];

    #[tokio::test(flavor = "current_thread")]
    async fn only_operator_input_releases_a_turn_that_awaits_continue() {
        use crate::execution::jobs::WakeCause;
        let db = migrated_db().await;
        seed_thread_head(&db).await;
        seed_agent_direct(&db, "m-agent", "direct:m-agent").await;

        for reason in AWAITS_CONTINUE {
            assert!(reason.awaits_explicit_continue(), "{reason}");
            for run_status in ["live", "exited"] {
                db.execute(
                    "UPDATE runs SET status = ?1 WHERE id = 'run-1'",
                    params![run_status],
                )
                .await
                .unwrap();
                end_head_turn(&db, "interrupted", Some(reason.to_string())).await;
                let declined = collect_pending_for_flush(&db, "run-1")
                    .err()
                    .expect("an agent's direct must not resume a turn awaiting Continue");
                assert_eq!(
                    declined.decline,
                    FlushDecline::AwaitsContinue,
                    "{reason} {run_status}"
                );
                assert_eq!(describe_hold(&db, "job-thread").await, Some(Hold::Continue));
            }
        }
        assert_eq!(
            crate::orchestrator::attention_push::list_pending(&db, "job-thread")
                .await
                .unwrap()
                .len(),
            1,
            "the held direct stays queued"
        );
        assert_eq!(Hold::Continue.qualifier(), "held: needs continue");

        end_head_turn(&db, "complete", None).await;
        let ordinary = collect_pending_for_flush(&db, "run-1")
            .expect("an agent's direct still wakes an ordinary idle turn");
        assert_eq!(ordinary.cause, WakeCause::Addressed);
        assert_eq!(describe_hold(&db, "job-thread").await, None);

        end_head_turn(
            &db,
            "failed",
            Some(crate::models::TurnEndReason::ProviderRetryTerminal.to_string()),
        )
        .await;
        let relayed = crate::orchestrator::attention_push::direct_push_key(
            "m-relay",
            Some(cairn_attention::push::DirectTrigger::Operator("m-op")),
        );
        seed_agent_direct(&db, "m-relay", &relayed).await;
        let operator = collect_pending_for_flush(&db, "run-1")
            .expect("the operator's relayed thread input releases the gate");
        assert_eq!(operator.cause, WakeCause::Operator);

        db.execute(
            "DELETE FROM attention_pushes WHERE key = ?1",
            params![relayed.as_str()],
        )
        .await
        .unwrap();
        assert!(collect_pending_for_flush(&db, "run-1").is_err());
        crate::execution::jobs::lifecycle::enqueue_continuation_message(
            &db,
            "job-thread",
            "the permission was answered but not performed",
            Some("perm-1"),
        )
        .unwrap();
        let notice = collect_pending_for_flush(&db, "run-1")
            .err()
            .expect("a generated queued notice must not release the gate");
        assert_eq!(notice.decline, FlushDecline::AwaitsContinue);

        crate::messages::queued::enqueue_idempotent_attributed(
            &db,
            "job-thread",
            "carry on",
            DeliveryUrgency::Queue,
            "req-op",
            &cairn_common::identity::PrincipalRef::Machine {
                device_id: "desktop".into(),
            },
            None,
        )
        .unwrap();
        let queued = collect_pending_for_flush(&db, "run-1")
            .expect("a queued operator message releases the gate");
        assert_eq!(queued.cause, WakeCause::Operator);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_agent_direct_waits_for_the_operator_and_rides_the_continued_turn() {
        use crate::execution::jobs::WakeCause;
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_head(&db).await;
        db.execute("UPDATE runs SET status = 'exited' WHERE id = 'run-1'", ())
            .await
            .unwrap();
        end_head_turn(
            &db,
            "failed",
            Some(crate::models::TurnEndReason::CodexServerLostToolOutstanding.to_string()),
        )
        .await;
        seed_agent_direct(&db, "m-agent", "direct:m-agent").await;
        let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::Held(Hold::Continue)
        );
        let refused = crate::execution::jobs::continue_job_impl(
            WakeCause::Addressed,
            &orch,
            "job-thread",
            None,
            None,
            None,
        )
        .unwrap_err();
        assert!(refused.contains("explicit continuation"), "{refused}");
        assert_eq!(count(&db, turns).await, 1);

        crate::execution::jobs::lifecycle::enqueue_continuation_message(
            &db,
            "job-thread",
            "the permission was answered but not performed",
            Some("perm-1"),
        )
        .unwrap();
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::Held(Hold::Continue)
        );
        assert_eq!(count(&db, turns).await, 1);

        crate::messages::queued::enqueue_idempotent_attributed(
            &db,
            "job-thread",
            "carry on",
            DeliveryUrgency::Queue,
            "req-op",
            &cairn_common::identity::PrincipalRef::Machine {
                device_id: "desktop".into(),
            },
            None,
        )
        .unwrap();
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::Resumed
        );
        assert_eq!(count(&db, turns).await, 2);
        assert!(
            crate::orchestrator::attention_push::list_pending(&db, "job-thread")
                .await
                .unwrap()
                .is_empty(),
            "the operator's turn carries the agent's direct"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_operators_inbox_reply_to_a_node_releases_its_gated_turn() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_head(&db).await;
        db.execute("UPDATE runs SET status = 'exited' WHERE id = 'run-1'", ())
            .await
            .unwrap();
        end_head_turn(
            &db,
            "failed",
            Some(crate::models::TurnEndReason::ProviderRetryTerminal.to_string()),
        )
        .await;
        let message = crate::operator::messages::Message {
            id: "om-1".into(),
            project_id: "proj-1".into(),
            sender_home: "cairn://p/proj/42/1/builder".into(),
            sender_job_id: "job-thread".into(),
            via: crate::operator::messages::Via::App,
            content: "which base should I rebase onto?".into(),
            default_text: None,
            headline: None,
            headline_thread_id: None,
            headline_row_id: None,
            created_at: 1,
            seen_at: None,
            seen_via: None,
            answered_at: None,
            answered_via: None,
            answer_ref: None,
            number: 1,
        };
        crate::operator::messages::deliver_answer(
            &orch,
            &message,
            "operator",
            "main",
            crate::operator::messages::AnswerHeader::Reply,
        )
        .await
        .unwrap();

        let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while count(&db, turns).await < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the operator's reply must start the gated node's next turn"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn only_the_operator_launches_past_a_gated_provider_limit_hold() {
        use crate::execution::jobs::WakeCause;
        for gate in [
            crate::orchestrator::wakes::RESUME_GATE_TOOL_IN_FLIGHT,
            crate::orchestrator::wakes::RESUME_GATE_LAUNCH_FAILED,
        ] {
            let orch = test_orchestrator(migrated_db().await);
            let db = orch.db.local.clone();
            seed_thread_head(&db).await;
            db.execute_script(
                "UPDATE turns SET state = 'yielded', yield_reason = 'provider_limit' WHERE id = 'turn-1';",
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO provider_limit_holds
                   (id, job_id, run_id, turn_id, backend, retry_not_before, boundary_source, resume_gate, created_at, updated_at)
                 VALUES ('hold-1', 'job-thread', 'run-1', 'turn-1', 'claude', 1, 'rate_limit_event', ?1, 1, 1)",
                params![gate],
            )
            .await
            .unwrap();
            let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";
            seed_agent_direct(&db, "m-agent", "direct:m-agent").await;
            let held = collect_pending_for_flush(&db, "run-1")
                .err()
                .expect("an agent's direct must not wake a gated hold");
            assert_eq!(held.decline, FlushDecline::SelfSuspended, "{gate}");

            let refused = crate::execution::jobs::continue_job_impl(
                WakeCause::Addressed,
                &orch,
                "job-thread",
                None,
                None,
                None,
            )
            .unwrap_err();
            assert!(
                refused.contains("explicit continuation"),
                "{gate}: {refused}"
            );
            assert_eq!(count(&db, turns).await, 1, "{gate}");

            let relayed = crate::orchestrator::attention_push::direct_push_key(
                "m-relay",
                Some(cairn_attention::push::DirectTrigger::Operator("m-op")),
            );
            seed_agent_direct(&db, "m-relay", &relayed).await;
            assert_eq!(
                nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
                NudgeOutcome::Resumed,
                "{gate}: the operator's relayed thread input releases the hold"
            );
            assert_eq!(count(&db, turns).await, 2, "{gate}");
            assert!(
                crate::orchestrator::attention_push::list_pending(&db, "job-thread")
                    .await
                    .unwrap()
                    .is_empty(),
                "{gate}: the operator's turn carries the agent's direct"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_active_supply_hold_owns_relaunch_until_it_resolves() {
        for kind in ["resume", "launch"] {
            let orch = test_orchestrator(migrated_db().await);
            let db = orch.db.local.clone();
            seed_thread_head(&db).await;
            if kind == "launch" {
                db.execute(
                    "UPDATE jobs SET status = 'pending' WHERE id = 'job-thread'",
                    (),
                )
                .await
                .unwrap();
            }
            seed_supply_hold(&db, "job-thread", kind, Some("run-1"), Some("turn-1"), None).await;
            crate::messages::queued::enqueue_async(
                &db,
                "job-thread",
                "steer while held",
                DeliveryUrgency::Steer,
            )
            .await
            .unwrap();
            let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";

            let declined = collect_pending_for_flush(&db, "run-1")
                .err()
                .expect("a supply-held job is not flushed");
            assert_eq!(declined.decline, FlushDecline::SupplyHeld, "{kind}");
            let held = nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Steer).unwrap();
            assert!(
                matches!(held, NudgeOutcome::Held(Hold::NoSupply { .. })),
                "{kind}: {held:?}"
            );
            assert_eq!(count(&db, turns).await, 1, "{kind}: nothing relaunched");
            if kind == "launch" {
                crate::orchestrator::lifecycle::stop_job(&orch, "job-thread").unwrap();
                assert_eq!(count(&db, turns).await, 1, "stop must not start a turn");
                assert_eq!(
                    db.query_opt_text(
                        "SELECT content FROM queued_messages
                         WHERE job_id='job-thread' AND delivered_at IS NULL",
                        (),
                    )
                    .await
                    .unwrap()
                    .as_deref(),
                    Some("steer while held"),
                );
                continue;
            }

            db.execute(
                "UPDATE provider_limit_holds SET state = 'resolved', resolved_at = 2",
                (),
            )
            .await
            .unwrap();
            assert!(collect_pending_for_flush(&db, "run-1").is_ok(), "{kind}");
            assert_eq!(
                nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
                NudgeOutcome::Resumed,
                "a resolved hold resumes normally"
            );
            assert_eq!(count(&db, turns).await, 2);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn senders_see_the_cli_update_reason() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_head(&db).await;
        seed_supply_hold(
            &db,
            "job-thread",
            "resume",
            Some("run-1"),
            Some("turn-1"),
            None,
        )
        .await;
        let reason = "Codex CLI is updating";
        db.execute(
            "UPDATE provider_limit_holds SET subject = ?1, observed_text = ?2 WHERE id = 'hold-1'",
            params![
                crate::orchestrator::wakes::integration_update_subject("codex/model"),
                reason
            ],
        )
        .await
        .unwrap();

        let NudgeOutcome::Held(hold) =
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Steer).unwrap()
        else {
            panic!("the update should hold the message");
        };
        let rendered = hold.render();
        assert!(rendered.contains(reason), "{rendered}");
        assert!(!rendered.contains("integration_update:"), "{rendered}");
    }

    async fn seed_supply_hold(
        db: &LocalDb,
        job_id: &str,
        kind: &str,
        run_id: Option<&str>,
        turn_id: Option<&str>,
        gate: Option<&str>,
    ) {
        db.execute(
            "INSERT INTO provider_limit_holds
               (id, job_id, run_id, turn_id, backend, boundary_source, kind, resume_gate, subject, created_at, updated_at)
             VALUES ('hold-1', ?1, ?2, ?3, 'codex', 'unknown', ?4, ?5, 'its codex model', 1, 1)",
            params![job_id, run_id, turn_id, kind, gate],
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_gated_supply_hold_holds_agent_input_and_yields_to_the_operator() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_head(&db).await;
        seed_supply_hold(
            &db,
            "job-thread",
            "resume",
            Some("run-1"),
            Some("turn-1"),
            Some(crate::orchestrator::wakes::RESUME_GATE_LAUNCH_FAILED),
        )
        .await;
        let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";
        seed_agent_direct(&db, "m-agent", "direct:m-agent").await;

        let held = collect_pending_for_flush(&db, "run-1")
            .err()
            .expect("an agent's direct does not release a gated hold");
        assert_eq!(held.decline, FlushDecline::AwaitsContinue);
        let nudged = nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Steer).unwrap();
        assert!(
            matches!(
                nudged,
                NudgeOutcome::Held(Hold::ProviderLimit {
                    gate: Some(ProviderLimitGate::LaunchFailed),
                    ..
                })
            ),
            "{nudged:?}"
        );
        assert_eq!(count(&db, turns).await, 1);

        let relayed = crate::orchestrator::attention_push::direct_push_key(
            "m-relay",
            Some(cairn_attention::push::DirectTrigger::Operator("m-op")),
        );
        seed_agent_direct(&db, "m-relay", &relayed).await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::Resumed,
            "the operator's relayed input releases the gated hold"
        );
        assert_eq!(count(&db, turns).await, 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_launch_held_job_without_a_run_is_not_launched_by_a_nudge() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','P','proj','/tmp/p',1,1);
             INSERT INTO jobs (id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-new','proj-1','fresh','fresh','pending',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-new','job-new','codex','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-new' WHERE id='job-new';",
        )
        .await
        .unwrap();
        seed_supply_hold(&db, "job-new", "launch", None, None, None).await;
        crate::messages::queued::enqueue_async(&db, "job-new", "go", DeliveryUrgency::Steer)
            .await
            .unwrap();

        let held = nudge_job_for_urgency(&orch, "job-new", DeliveryUrgency::Steer).unwrap();
        assert!(
            matches!(held, NudgeOutcome::Held(Hold::NoSupply { .. })),
            "{held:?}"
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM runs WHERE job_id='job-new'").await,
            0
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM turns WHERE job_id='job-new'").await,
            0
        );

        db.execute(
            "UPDATE jobs SET status = 'cancelled' WHERE id = 'job-new'",
            (),
        )
        .await
        .unwrap();
        let refused = nudge_job_for_urgency(&orch, "job-new", DeliveryUrgency::Steer).unwrap();
        assert!(
            matches!(refused, NudgeOutcome::Refused(_)),
            "a refusal outranks a stale hold: {refused:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_nudge_to_an_idle_recipient_reports_the_turn_it_started() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_head(&db).await;
        crate::messages::queued::enqueue_async(
            &db,
            "job-thread",
            "are you there?",
            DeliveryUrgency::Queue,
        )
        .await
        .unwrap();

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::Resumed
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_pending_resumes_idle_agent_with_review_backed_by_confirmed_create_pr() {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;
        set_head_turn(&db, "job-1", "complete", None).await;
        db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr','job-1','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
        crate::orchestrator::attention_push::push(
            &db,
            "job-1",
            "cairn://p/proj/42",
            crate::orchestrator::attention_push::Wake::Wake,
            crate::orchestrator::attention_push::Boundary::Event,
            "review:cairn://p/proj/42",
        )
        .await
        .unwrap();

        let pending = collect_pending_for_flush(&db, "run-1").expect(
            "an idle coordinator whose review is backed by a confirmed create-pr must resume",
        );
        assert_eq!(pending.job_id, "job-1");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn flush_declines_a_cancelled_job_with_an_open_session() {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;
        seed_waking_push(&db, "job-1").await;
        set_head_turn(&db, "job-1", "complete", None).await;
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-1','job-1','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-1' WHERE id='job-1';",
        )
        .await
        .unwrap();
        assert!(
            collect_pending_for_flush(&db, "run-1").is_ok(),
            "the fixture resumes before the cancel"
        );

        db.execute("UPDATE jobs SET status='cancelled' WHERE id='job-1'", ())
            .await
            .unwrap();

        assert!(collect_pending_for_flush(&db, "run-1").is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_pending_does_not_resume_for_passive_notice_only() {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;
        seed_side_channel_notice(
            &db,
            "job-1",
            "cairn://p/p/9/1/child",
            "user pinged the child",
        )
        .await;

        assert_eq!(
            crate::orchestrator::wakes::peek_pending_live_side_channel_for_job(&db, "job-1")
                .await
                .unwrap()
                .len(),
            1,
            "the fixture must be deliverable before testing that the flush leaves it alone"
        );
        assert!(
            collect_pending_for_flush(&db, "run-1").is_err(),
            "passive side-channel notices must not trigger flush-on-idle resumes"
        );

        let still_pending =
            crate::messages::side_channel::claim_pending_side_channel_for_job_async(&db, "job-1")
                .await
                .unwrap();
        assert_eq!(still_pending.len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_pending_resumes_for_stranded_queued_message_but_keeps_prompt_empty() {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;
        crate::messages::queued::enqueue_async(
            &db,
            "job-1",
            "please also add a test",
            crate::messages::queued::Delivery::Queue,
        )
        .await
        .unwrap();

        let pending = collect_pending_for_flush(&db, "run-1")
            .expect("a queued user message should trigger a resume");
        assert_eq!(pending.job_id, "job-1");
        assert_eq!(pending.queued_count, 1);

        let still_pending = crate::messages::queued::claim_all_for_job_async(&db, "job-1")
            .await
            .unwrap();
        assert_eq!(still_pending.len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_target_prefers_process_holding_run_over_newest_row() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_run(&db, "run-process", "job-1").await;
        db.execute(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) VALUES('run-newest','proj-1','job-1','live',2,2)",
            (),
        )
        .await
        .unwrap();
        let handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(
                cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
            ))),
            Some("sess-process".to_string()),
            Some("job-1".to_string()),
        );
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-process".to_string(), handle);

        assert_eq!(
            crate::orchestrator::lifecycle::live_run_id_for_job(&orch, "job-1").as_deref(),
            Some("run-process")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn interrupt_owns_flush_without_backend_ack_and_delivers_once_in_same_session() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_session_run(&db).await;
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-1','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-1' WHERE id='job-thread';
             UPDATE runs SET session_id='sess-1' WHERE id='run-1';
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES('turn-1','sess-1','run-1','job-thread',1,'running','initial',1,1,1);
             UPDATE jobs SET current_turn_id='turn-1' WHERE id='job-thread';",
        )
        .await
        .unwrap();
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(
                cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
            ))),
            Some("sess-1".to_string()),
            Some("job-thread".to_string()),
        );
        handle.begin_turn("turn-1");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);

        crate::messages::queued::enqueue_async(
            &db,
            "job-thread",
            "interrupt now",
            DeliveryUrgency::Interrupt,
        )
        .await
        .unwrap();

        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Interrupt)
            .expect("synchronous interrupt flush should resume without an abort acknowledgement");
        let delivered = count(
            &db,
            "SELECT COUNT(*) FROM queued_messages WHERE job_id='job-thread' AND delivered_at IS NOT NULL",
        )
        .await;
        assert_eq!(delivered, 1);
        assert_eq!(
            db.query_one(
                "SELECT current_session_id FROM jobs WHERE id='job-thread'",
                (),
                |row| row.text(0)
            )
            .await
            .unwrap(),
            "sess-1"
        );
        let event_count = count(
            &db,
            "SELECT COUNT(*) FROM events WHERE json_extract(data, '$.queued_message_id') IS NOT NULL",
        )
        .await;
        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Interrupt).unwrap();
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE json_extract(data, '$.queued_message_id') IS NOT NULL"
            )
            .await,
            event_count
        );
    }

    async fn seed_workflow_job_with_pending(db: &LocalDb, with_run: bool) {
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo',1,1);
             INSERT INTO jobs (id, project_id, node_name, uri_segment, status, agent_config_id, created_at, updated_at)
               VALUES ('job-wf','proj-1','Flow','flow','running','workflow',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-wf','job-wf','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-wf' WHERE id='job-wf';",
        )
        .await
        .unwrap();
        if with_run {
            db.execute_script(
                "INSERT INTO runs (id, project_id, job_id, session_id, status, created_at, updated_at)
                   VALUES ('run-wf','proj-1','job-wf','sess-wf','live',1,1);",
            )
            .await
            .unwrap();
        }
        crate::messages::queued::enqueue_async(
            db,
            "job-wf",
            "a background agent() child settled",
            DeliveryUrgency::Steer,
        )
        .await
        .unwrap();
    }

    async fn workflow_job_untouched(db: &LocalDb, runs: i64) {
        assert_eq!(
            count(db, "SELECT COUNT(*) FROM runs WHERE job_id='job-wf'").await,
            runs,
            "no successor run is minted for a workflow job"
        );
        assert_eq!(
            count(
                db,
                "SELECT COUNT(*) FROM queued_messages WHERE job_id='job-wf' AND delivered_at IS NULL"
            )
            .await,
            1,
            "nothing queued for it is claimed"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_workflow_job_is_refused_by_the_flush_and_every_nudge() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_workflow_job_with_pending(&db, true).await;

        assert!(matches!(
            flush_on_idle(&orch, "run-wf", None),
            Ok(FlushOutcome::Declined(FlushDecline::Refused(
                DeliveryRefusal::WorkflowRuntime
            )))
        ));
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-wf", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::Refused(DeliveryRefusal::WorkflowRuntime)
        );
        workflow_job_untouched(&db, 1).await;

        db.execute_script(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES('turn-wf','sess-wf','run-wf','job-wf',1,'running','initial',1,1,1);
             UPDATE jobs SET current_turn_id='turn-wf' WHERE id='job-wf';",
        )
        .await
        .unwrap();
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-wf", DeliveryUrgency::Interrupt).unwrap(),
            NudgeOutcome::Refused(DeliveryRefusal::WorkflowRuntime)
        );
        assert_eq!(
            db.query_one("SELECT state FROM turns WHERE id='turn-wf'", (), |row| row
                .text(0))
                .await
                .unwrap(),
            "running"
        );
        workflow_job_untouched(&db, 1).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_workflow_job_without_a_run_is_not_resumed_by_a_nudge() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_workflow_job_with_pending(&db, false).await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-wf", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::Refused(DeliveryRefusal::WorkflowRuntime)
        );
        workflow_job_untouched(&db, 0).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_launch_funnel_refuses_a_workflow_job_by_name() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_workflow_job_with_pending(&db, true).await;

        crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &orch,
            "job-wf",
            None,
            None,
            None,
        )
        .expect_err("a workflow job is not resumed");
        workflow_job_untouched(&db, 1).await;
    }

    #[tokio::test]
    async fn a_closed_session_outranks_the_bare_cancelled_refusal() {
        let db = cairn_core_base::storage::migrated_test_db("delivery-refusal-order.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','P','proj','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('closed-cancelled','proj-1','cancelled','s-closed',1,1),
                      ('open-cancelled','proj-1','cancelled','s-open',1,1),
                      ('open-complete','proj-1','complete','s-live',1,1);
             INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
               VALUES ('s-closed','closed-cancelled','claude','closed','issue_merged',1,1,1),
                      ('s-open','open-cancelled','claude','open',NULL,1,1,1),
                      ('s-live','open-complete','claude','open',NULL,1,1,1);",
        )
        .await
        .unwrap();

        for (job, expected) in [
            (
                "closed-cancelled",
                Some(DeliveryRefusal::SessionRefusesTurns),
            ),
            ("open-complete", None),
        ] {
            assert_eq!(delivery_refusal(&db, job).await.unwrap(), expected, "{job}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_message_to_a_builder_that_never_started_opens_no_turn() {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo','main',1,1);
             INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('issue-1','proj-1',7318,'Held','active','none',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
               VALUES ('exec-1','build','issue-1','proj-1','running',1,1,'{\"branchTarget\":\"new\"}');
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment,
                               status, agent_config_id, branch, base_branch, created_at, updated_at)
               VALUES ('job-held','exec-1','builder','issue-1','proj-1','Builder','builder',
                       'pending','build',NULL,'main',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-held','job-held','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-held' WHERE id='job-held';",
        )
        .await
        .unwrap();
        crate::messages::queued::enqueue_async(&db, "job-held", "^", DeliveryUrgency::Queue)
            .await
            .unwrap();

        let untouched = || async {
            assert_eq!(
                count(&db, "SELECT COUNT(*) FROM runs WHERE job_id='job-held'").await,
                0,
                "no run is minted for a node that never started"
            );
            assert_eq!(
                count(&db, "SELECT COUNT(*) FROM turns WHERE job_id='job-held'").await,
                0,
                "no turn is opened on its base branch"
            );
            assert_eq!(
                count(
                    &db,
                    "SELECT COUNT(*) FROM queued_messages WHERE job_id='job-held' AND delivered_at IS NULL"
                )
                .await,
                1,
                "the message stays queued for its first turn"
            );
            assert_eq!(
                db.query_one("SELECT status FROM jobs WHERE id='job-held'", (), |row| row
                    .text(0))
                    .await
                    .unwrap(),
                "pending"
            );
        };

        match nudge_job_for_urgency(&orch, "job-held", DeliveryUrgency::Queue).unwrap() {
            NudgeOutcome::Declined(reason) => assert!(
                reason.contains("not started") && reason.contains("stays queued"),
                "{reason}"
            ),
            other => panic!("a never-started node must not be resumed: {other:?}"),
        }
        untouched().await;

        crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &orch,
            "job-held",
            None,
            None,
            None,
        )
        .expect_err("the funnel every resume shares refuses it too");
        untouched().await;
    }
}
