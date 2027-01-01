pub use cairn_attention::direct::{
    direct_wake_for_urgency, insert_system_direct_push_conn,
    insert_system_direct_push_with_key_conn,
};

use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_checks::status::settlement::HeadTurn;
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
    if !cairn_core_base::threads::address::thread_is_active(db, thread_id).await? {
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
                stored_message_id: Some(message_id.clone()),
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

pub async fn head_turn_active(db: &LocalDb, job_id: &str) -> Result<bool, String> {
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
    BranchCarrier,
}

impl DeliveryRefusal {
    pub fn describe(self) -> &'static str {
        match self {
            Self::WorkflowRuntime => "it is a workflow script, which takes no turns",
            Self::DormantThread => "its thread is closed",
            Self::Superseded => "its execution was superseded",
            Self::Cancelled => "it is cancelled",
            Self::BranchCarrier => "it only carries a pull request's branch and has no agent",
            Self::SessionRefusesTurns => "its session is closed",
        }
    }
}

pub(crate) async fn is_branch_carrier(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let id = job_id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move { cairn_db::db_records::is_branch_carrier_conn(conn, &id).await })
    })
    .await
    .map_err(|error| format!("failed to read job {job_id}: {error}"))
}

#[doc(hidden)]
pub async fn delivery_refusal(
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
    if is_branch_carrier(db, job_id).await? {
        return Ok(Some(DeliveryRefusal::BranchCarrier));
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

#[doc(hidden)]
pub fn head_turn_active_sync(db: &LocalDb, job_id: &str) -> bool {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { head_turn_active(db, &job_id).await }).unwrap_or(false)
}

#[doc(hidden)]
pub const SELF_SUSPEND_REASONS: [&str; 5] = [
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

#[doc(hidden)]
pub async fn head_turn(db: &LocalDb, job_id: &str) -> Result<HeadTurn, String> {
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
    Batched {
        sealed: bool,
    },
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
        use cairn_attention::wakes::provider_limits::{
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
            Hold::Batched { sealed } => format!(
                "its pull request is {}, so it takes no turn until that ends; `cancel_merge` on the pull request releases it, and it reads this when it next starts",
                if *sealed {
                    "sealed into a batch that is being merged"
                } else {
                    "waiting in a batch to be merged"
                }
            ),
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
                cairn_attention::wakes::provider_limits::SUPPLY_RECHECK_SECS / 60
            ),
            Hold::Continue => {
                "its last turn stopped with a tool call that may already have run (or its retries ended); it waits for the operator's Continue, and this message stays queued until then".into()
            }
            Hold::NoSupply { subject, .. }
                if subject.starts_with(cairn_attention::wakes::provider_limits::THREAD_OWNERSHIP_HOLD_PREFIX) =>
            {
                "it is waiting for its Codex thread to become available, and reads this once it resumes".into()
            }
            Hold::NoSupply { subject, .. }
                if cairn_attention::wakes::provider_limits::sign_in_wait_model_ref(subject).is_some() =>
            {
                "it is held because sign-ins are temporarily unavailable; it resumes by itself when they can be read, and reads this then".into()
            }
            Hold::NoSupply { subject, .. }
                if cairn_attention::wakes::provider_limits::pooled_recovery_model_ref(subject).is_some() =>
            {
                "it lost its shared Codex server and is reconnecting; it resumes by itself and reads this then".into()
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
                        cairn_attention::wakes::provider_limits::SUPPLY_RECHECK_SECS / 60,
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

    pub(crate) fn no_supply(
        hold: &cairn_attention::wakes::provider_limits::ProviderLimitHold,
    ) -> Option<Self> {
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
            match cairn_attention::wakes::provider_limits::integration_update_model_ref(&subject) {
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
                if subject.starts_with(
                    cairn_attention::wakes::provider_limits::THREAD_OWNERSHIP_HOLD_PREFIX,
                ) =>
            {
                "held: waiting for Codex thread".into()
            }
            Hold::NoSupply { subject, .. }
                if cairn_attention::wakes::provider_limits::sign_in_wait_model_ref(subject)
                    .is_some() =>
            {
                "held: sign-ins temporarily unavailable".into()
            }
            Hold::NoSupply { subject, .. }
                if cairn_attention::wakes::provider_limits::pooled_recovery_model_ref(subject)
                    .is_some() =>
            {
                "held: reconnecting to Codex".into()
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
            Hold::Batched { sealed: false } => "held: in a merge batch".into(),
            Hold::Batched { sealed: true } => "held: in a sealed merge batch".into(),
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

async fn queue_hold(db: &LocalDb, job_id: &str) -> Hold {
    use cairn_core_base::batch_merge_members::MemberStatus;
    match crate::execution::queue::batched::holder_of_job(db, job_id).await {
        Ok(Some(status)) => Hold::Batched {
            sealed: status == MemberStatus::Sealed,
        },
        Ok(None) => Hold::Queue,
        Err(error) => {
            log::warn!("could not read whether job {job_id} waits in a merge batch: {error}");
            Hold::Queue
        }
    }
}

pub async fn describe_hold(db: &LocalDb, job_id: &str) -> Option<Hold> {
    use crate::models::TurnYieldReason;
    if let Some(hold) = cairn_attention::wakes::provider_limits::active_supply_hold(db, job_id)
        .await
        .ok()
        .flatten()
    {
        return match Hold::no_supply(&hold) {
            Some(Hold::Queue) => Some(queue_hold(db, job_id).await),
            other => other,
        };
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
                queue_hold(db, job_id).await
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

#[doc(hidden)]
pub async fn head_turn_for_job_async(orch: &Orchestrator, job_id: &str) -> HeadTurn {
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

#[doc(hidden)]
pub fn system_direct_once_push_key(idempotency_key: &str) -> String {
    crate::orchestrator::attention_push::direct_push_key(
        &system_direct_once_message_id(idempotency_key),
        None,
    )
}

#[doc(hidden)]
pub async fn insert_system_direct_push_once_conn(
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

#[doc(hidden)]
pub async fn insert_latest_system_direct_push_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipient_job_id: &str,
    recipient_run_id: Option<&str>,
    content: &str,
    urgency: DeliveryUrgency,
    family: &str,
    member: &str,
) -> Result<(String, crate::orchestrator::attention_push::Wake, bool), DbError> {
    let key = format!("{family}{member}");
    let queued = insert_system_direct_push_once_conn(
        conn,
        recipient_job_id,
        recipient_run_id,
        content,
        urgency,
        &key,
    )
    .await?;
    if queued.2 {
        conn.execute(
            "DELETE FROM attention_pushes
              WHERE recipient=?1 AND delivered_event_id IS NULL AND retired_at IS NULL
                AND substr(\"key\", 1, length(?2))=?2 AND \"key\"<>?3",
            params![
                recipient_job_id,
                system_direct_once_push_key(family),
                system_direct_once_push_key(&key)
            ],
        )
        .await?;
    }
    Ok(queued)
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

#[doc(hidden)]
pub fn queue_system_direct(
    orch: &Orchestrator,
    recipient_run_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
) -> Result<(), String> {
    queue_system_direct_impl(
        orch,
        recipient_run_id,
        content,
        urgency,
        SystemDirectKey::Unkeyed,
    )
    .map(|_| ())
}

#[derive(Clone, Copy)]
enum SystemDirectKey<'a> {
    Unkeyed,
    Once(&'a str),
    Latest { family: &'a str, member: &'a str },
}

pub(crate) fn queue_latest_system_direct(
    orch: &Orchestrator,
    recipient_run_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
    family: &str,
    member: &str,
) -> Result<(), String> {
    queue_system_direct_impl(
        orch,
        recipient_run_id,
        content,
        urgency,
        SystemDirectKey::Latest { family, member },
    )
    .map(|_| ())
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
        SystemDirectKey::Once(idempotency_key),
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
        SystemDirectKey::Once(idempotency_key),
    )
    .map(|_| ())
}

fn queue_system_direct_impl(
    orch: &Orchestrator,
    recipient_run_id: &str,
    content: &str,
    urgency: DeliveryUrgency,
    key: SystemDirectKey<'_>,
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
        key,
    )
}

fn insert_and_announce_system_direct(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    job_id: &str,
    run_id: Option<&str>,
    content: &str,
    urgency: DeliveryUrgency,
    key: SystemDirectKey<'_>,
) -> Result<DirectQueueDisposition, String> {
    let (message_id, effective, inserted) = run_db_blocking({
        let db = db.clone();
        let job_id = job_id.to_string();
        let run_id = run_id.map(str::to_string);
        let content = content.to_string();
        let (once, latest) = match key {
            SystemDirectKey::Unkeyed => (None, None),
            SystemDirectKey::Once(key) => (Some(key.to_string()), None),
            SystemDirectKey::Latest { family, member } => {
                (None, Some((family.to_string(), member.to_string())))
            }
        };
        move || async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                let run_id = run_id.clone();
                let content = content.clone();
                let (once, latest) = (once.clone(), latest.clone());
                Box::pin(async move {
                    if let Some((family, member)) = &latest {
                        return insert_latest_system_direct_push_conn(
                            conn,
                            &job_id,
                            run_id.as_deref(),
                            &content,
                            urgency,
                            family,
                            member,
                        )
                        .await;
                    }
                    match (once.as_deref(), run_id.as_deref()) {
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

#[doc(hidden)]
pub struct PendingFlush {
    #[doc(hidden)]
    pub cause: crate::execution::jobs::WakeCause,
    #[doc(hidden)]
    pub job_id: String,
    notice_count: usize,
    #[doc(hidden)]
    pub queued_count: usize,
}

#[doc(hidden)]
pub fn collect_pending_for_flush(
    db: &LocalDb,
    run_id: &str,
) -> Result<PendingFlush, DeclinedFlush> {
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
    pending_for_job(db, job_id, false)
}

pub(crate) enum HeldDelivery {
    Ready(crate::execution::jobs::WakeCause),
    Nothing,
    Unreadable(String),
}

pub(crate) fn held_delivery(db: &LocalDb, job_id: &str) -> HeldDelivery {
    match pending_for_job(db, job_id.to_string(), true) {
        Ok(pending) => HeldDelivery::Ready(pending.cause),
        Err(DeclinedFlush {
            decline: FlushDecline::Unknown(error),
            ..
        }) => HeldDelivery::Unreadable(error),
        Err(_) => HeldDelivery::Nothing,
    }
}

// WHY: a hold being released backs its own launches off, so neither it nor the launch backoff may
// decline the delivery it exists to make.
fn pending_for_job(
    db: &LocalDb,
    job_id: String,
    releasing_hold: bool,
) -> Result<PendingFlush, DeclinedFlush> {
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

    if !releasing_hold {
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
#[doc(hidden)]
pub enum FlushDecline {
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
    let hold = cairn_attention::wakes::provider_limits::active_supply_hold(db, job_id)
        .await?
        .filter(|hold| hold.releasable())
        .and_then(|hold| Hold::no_supply(&hold));
    if hold != Some(Hold::Queue) {
        return Ok(hold);
    }
    if crate::execution::queue::batched::operator_may_release(db, job_id).await? {
        return Ok(None);
    }
    Ok(Some(queue_hold(db, job_id).await))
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

#[doc(hidden)]
pub fn launch_retry_due(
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
#[doc(hidden)]
pub async fn launch_retry_waits(db: &LocalDb, job_id: &str, now: i64) -> Result<bool, String> {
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
            Self::Refused(DeliveryRefusal::BranchCarrier) => "refused_branch_carrier",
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
#[doc(hidden)]
pub struct DeclinedFlush {
    #[doc(hidden)]
    pub job_id: Option<String>,
    #[doc(hidden)]
    pub decline: FlushDecline,
}

#[doc(hidden)]
pub enum FlushOutcome {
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

#[doc(hidden)]
pub fn flush_on_idle(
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
    let resume = Some(crate::execution::jobs::ResumeContext {
        expected_head_turn_id: expected_head.map(str::to_string),
        delivers_queued: true,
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
        Ok(Some(
            hold @ (Hold::Queue
            | Hold::Batched { .. }
            | Hold::NoSupply { .. }
            | Hold::ProviderLimit { .. }),
        )) => Ok(NudgeOutcome::Held(hold)),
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
    #[doc(hidden)]
    pub fn steered_nothing(calls: Vec<String>) -> Self {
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
    note_wake(job_id, &outcome);
    outcome
}

fn note_wake(job_id: &str, outcome: &Result<NudgeOutcome, String>) {
    let kind = match outcome {
        Ok(NudgeOutcome::NotWaking) => "not_waking",
        Ok(NudgeOutcome::Refused(_)) => "refused",
        Ok(NudgeOutcome::QueuedForActiveTurn) => "queued_for_active_turn",
        Ok(NudgeOutcome::Interrupted) => "interrupted",
        Ok(NudgeOutcome::Steered { .. }) => "steered",
        Ok(NudgeOutcome::Resumed) => "resume_dispatched",
        Ok(NudgeOutcome::SupersededWait { .. }) => "superseded_wait",
        Ok(NudgeOutcome::SetAsideTasks { .. }) => "set_aside_tasks",
        Ok(NudgeOutcome::Held(_)) => "held",
        Ok(NudgeOutcome::Declined(_)) => "declined",
        Err(_) => "failed",
    };
    let resume_requested = matches!(
        outcome,
        Ok(NudgeOutcome::Resumed
            | NudgeOutcome::Interrupted
            | NudgeOutcome::SupersededWait { .. }
            | NudgeOutcome::SetAsideTasks { .. })
    );
    cairn_core_base::merge_requests::merge_metrics::note_wake(job_id, kind, resume_requested);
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
#[doc(hidden)]
pub const WAITING_DIRECT_PUSHES_SQL: &str = "SELECT key, created_at FROM attention_pushes
     WHERE recipient = ?1 AND wake IN ('wake', 'interrupt') AND key LIKE 'direct:%'
       AND delivered_event_id IS NULL AND retired_at IS NULL
     ORDER BY created_at, rowid";

const STEERED_DIRECT_SQL: &str = "SELECT m.sender_name, r.job_id FROM messages m
     LEFT JOIN runs r ON r.id = m.sender_run_id
     WHERE m.id = ?1 AND m.urgency IN ('steer', 'interrupt')";

#[doc(hidden)]
pub const WAITING_STEERED_QUEUED_SQL: &str =
    "SELECT id, created_at, operator_author_provenance FROM queued_messages
     WHERE job_id = ?1 AND delivered_at IS NULL AND kind = 'operator'
       AND delivery IN ('steer', 'interrupt')
     ORDER BY created_at, rowid LIMIT 1";

#[doc(hidden)]
pub async fn waiting_steered_message(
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
