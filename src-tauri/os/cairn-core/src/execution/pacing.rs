use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use cairn_db::turso::params;
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
use serde::{Deserialize, Serialize};

use super::queue::{Activity, ExecutionFact, Located, QueueState};
use crate::credentials::{
    CredentialAccess, ProviderAccount, ProviderAccountHealth, RoutedProvider,
};
use crate::models::{ExecutionSnapshot, RecipeNodeType};
use crate::orchestrator::usage_refresh::{
    UsageMeasurement, UsageRefreshTarget, USAGE_FRESHNESS_FLOOR_SECS,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

// WHY: about twice Claude's observed weekly-usage refresh cadence; an older
// reading refuses rather than guesses.
pub const SAMPLE_MAX_AGE_SECS: i64 = 45 * 60;
pub const TARGET_UNUSED_PERCENT: f64 = 5.0;
pub const DEBIT_PERCENT: f64 = 2.0;
pub const LATE_DEBIT_PERCENT: f64 = 4.0;
pub const LATE_SLICE_SECS: i64 = 6 * 3600;
// WHY: providers jitter a reported reset instant by seconds, while a real
// replacement moves it by days.
pub const SAME_WINDOW_SECS: i64 = 3600;
pub const RETRY_AFTER_SECS: i64 = 15 * 60;
#[doc(hidden)]
pub const WEEK_MINS: i32 = 7 * 24 * 60;

pub fn is_paced_shape(snapshot: &ExecutionSnapshot) -> Option<String> {
    let nodes = &snapshot.recipe.nodes;
    let contained = nodes.iter().all(|node| {
        matches!(
            node.node_type,
            RecipeNodeType::Trigger
                | RecipeNodeType::Agent
                | RecipeNodeType::Artifact
                | RecipeNodeType::Context
                | RecipeNodeType::Instruction
        )
    });
    if !contained {
        return None;
    }
    let mut agents = nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Agent);
    let agent = agents.next()?;
    if agents.next().is_some() {
        return None;
    }
    super::report_resolution::is_report_terminal(snapshot, &agent.id)?;
    Some(agent.id.clone())
}

#[derive(Debug, Clone, PartialEq)]
pub enum Refusal {
    NotSubscription,
    Unmeasured,
    Stale { age_secs: i64 },
    Blocked,
    NoWeeklyWindow,
    InvalidReading,
    Ahead { unused_at_reset: f64 },
}

impl Refusal {
    pub fn reason(&self) -> String {
        match self {
            Refusal::NotSubscription => "the account is not a subscription".into(),
            Refusal::Unmeasured => "the account has no weekly usage reading".into(),
            Refusal::Stale { age_secs } => format!(
                "the account's usage reading is {} minutes old",
                age_secs / 60
            ),
            Refusal::Blocked => "the account is blocked or held".into(),
            Refusal::NoWeeklyWindow => "the account reports no live weekly window".into(),
            Refusal::InvalidReading => "the account's weekly reading is not valid".into(),
            Refusal::Ahead { unused_at_reset } => format!(
                "the account is on pace ({unused_at_reset:.1}% projected unused after the allowance)"
            ),
        }
    }

    fn wants_reading(&self) -> bool {
        matches!(
            self,
            Refusal::Unmeasured | Refusal::Stale { .. } | Refusal::NoWeeklyWindow
        )
    }
}

#[derive(Debug)]
struct Denied {
    reason: String,
    unread: Option<Unread>,
}

#[derive(Debug)]
struct Unread {
    account_id: String,
    newer_than: i64,
}

impl From<String> for Denied {
    fn from(reason: String) -> Self {
        Self {
            reason,
            unread: None,
        }
    }
}

impl From<&str> for Denied {
    fn from(reason: &str) -> Self {
        reason.to_string().into()
    }
}

#[derive(Debug, Default)]
pub(crate) struct ReadingRequests(Mutex<HashMap<String, ReadingRequest>>);

#[derive(Debug)]
struct ReadingRequest {
    asked_at: i64,
    waiting: HashMap<String, i64>,
}

impl ReadingRequests {
    fn wait(&self, unread: &Unread, execution_id: &str, now: i64) -> bool {
        let mut requests = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut ask = false;
        let request = requests
            .entry(unread.account_id.clone())
            .or_insert_with(|| {
                ask = true;
                ReadingRequest {
                    asked_at: now,
                    waiting: HashMap::new(),
                }
            });
        request
            .waiting
            .insert(execution_id.to_string(), unread.newer_than);
        if !(0..RETRY_AFTER_SECS).contains(&(now - request.asked_at)) {
            request.asked_at = now;
            ask = true;
        }
        ask
    }

    fn take_answered(&self, account_id: &str, sample_at: i64) -> Vec<String> {
        let mut answered = Vec::new();
        if let Some(request) = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get_mut(account_id)
        {
            request.waiting.retain(|execution_id, newer_than| {
                let waits = sample_at <= *newer_than;
                if !waits {
                    answered.push(execution_id.clone());
                }
                waits
            });
        }
        answered
    }
}

fn request_reading(orch: &Orchestrator, unread: &Unread, execution_id: &str, now: i64) {
    if !orch.paced_readings.wait(unread, execution_id, now) {
        return;
    }
    let account_id = unread.account_id.as_str();
    let backend = orch.provider_metadata().ok().flatten().and_then(|store| {
        let account = store
            .store
            .accounts
            .into_iter()
            .find(|account| account.id == account_id)?;
        [
            RoutedProvider::Claude,
            RoutedProvider::Codex,
            RoutedProvider::Agy,
        ]
        .into_iter()
        .map(RoutedProvider::backend)
        .find(|backend| account.serves_backend(backend))
    });
    let Some(backend) = backend else {
        return;
    };
    log::info!("pacing asks for a new {backend} usage reading of account {account_id}");
    let (measuring, account_id) = (orch.clone(), account_id.to_string());
    orch.spawn_detached(async move { measure(&measuring, backend, &account_id).await });
}

async fn measure(orch: &Orchestrator, backend: &str, account_id: &str) {
    // WHY: readings and drains are stamped in whole seconds, and a reading from the
    // drain's own second does not count as newer.
    let mut pause = 1;
    for _ in 0..2 {
        tokio::time::sleep(std::time::Duration::from_secs(pause)).await;
        let refreshed = orch
            .refresh_provider_usage(
                backend,
                UsageRefreshTarget::Account(Some(account_id)),
                CredentialAccess::NoPrompt,
            )
            .await;
        match refreshed.first().map(|refresh| refresh.measurement) {
            Some(UsageMeasurement::Fresh { age_secs }) => {
                pause = (USAGE_FRESHNESS_FLOOR_SECS - age_secs)
                    .max(1)
                    .unsigned_abs();
            }
            _ => return,
        }
    }
}

pub(crate) fn reading_arrived(orch: &Orchestrator, account_id: &str) {
    let sample_at = orch.provider_metadata().ok().flatten().and_then(|store| {
        let account = store
            .accounts
            .iter()
            .find(|account| account.id == account_id)?;
        if pace(account, None, orch.services.clock.now())
            .is_err_and(|refusal| refusal.wants_reading())
        {
            return None;
        }
        account.health.as_ref()?.windows_captured_at
    });
    let Some(sample_at) = sample_at else {
        return;
    };
    let waiting = orch.paced_readings.take_answered(account_id, sample_at);
    if waiting.is_empty() {
        return;
    }
    let settling = orch.clone();
    orch.spawn_detached(async move {
        for execution_id in waiting {
            if let Err(error) = settling
                .db
                .local
                .execute(
                    "UPDATE run_queue SET paced_note_at = NULL WHERE execution_id = ?1",
                    (execution_id,),
                )
                .await
            {
                log::warn!("pacing could not clear a retry delay: {error}");
            }
        }
        if let Err(error) = super::queue::settle(&settling).await {
            log::warn!("Queue settle after a usage reading failed: {error}");
        }
    });
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Behind {
    pub sample_at: i64,
    pub resets_at: i64,
    pub unused_at_reset: f64,
    pub late: bool,
}

fn is_weekly(window: &ProviderUsageWindow) -> bool {
    match window.scope {
        ProviderUsageScope::Weekly => window
            .window_duration_mins
            .is_none_or(|mins| mins == WEEK_MINS),
        ProviderUsageScope::RollingWindow => window.window_duration_mins == Some(WEEK_MINS),
        _ => false,
    }
}

pub fn pace<S>(
    account: &ProviderAccount<S>,
    requested_model: Option<&str>,
    now: i64,
) -> Result<Behind, Refusal> {
    if !account.is_routed_subscription() {
        return Err(Refusal::NotSubscription);
    }
    if account.signed_in_elsewhere() {
        return Err(Refusal::Blocked);
    }
    pace_reading(
        account.health.as_ref().ok_or(Refusal::Unmeasured)?,
        requested_model,
        now,
    )
}

pub fn pace_reading(
    health: &ProviderAccountHealth,
    requested_model: Option<&str>,
    now: i64,
) -> Result<Behind, Refusal> {
    if health.held.is_some() || health.blocked_until.is_some_and(|until| until > now) {
        return Err(Refusal::Blocked);
    }
    let sample_at = health.windows_captured_at.ok_or(Refusal::Unmeasured)?;
    let age_secs = now - sample_at;
    if !(0..=SAMPLE_MAX_AGE_SECS).contains(&age_secs) {
        return Err(Refusal::Stale { age_secs });
    }
    let applicable: Vec<&ProviderUsageWindow> = health
        .windows
        .iter()
        .filter(|window| is_weekly(window))
        .filter(|window| window.matches_model(requested_model))
        .collect();
    let percent = |value: f64| value.is_finite() && (0.0..=100.0).contains(&value);
    if applicable.iter().any(|window| {
        !percent(window.used_percent)
            || !percent(window.remaining_percent)
            || window.resets_at.is_none()
    }) {
        return Err(Refusal::InvalidReading);
    }
    let live: Vec<&ProviderUsageWindow> = applicable
        .into_iter()
        .filter(|window| window.resets_at.is_some_and(|at| at > now))
        .collect();
    let resets_at = live
        .iter()
        .filter(|window| window.scope_target.is_none())
        .filter_map(|window| window.resets_at)
        .min()
        .ok_or(Refusal::NoWeeklyWindow)?;
    let late = resets_at - now <= LATE_SLICE_SECS;
    let debit = if late {
        LATE_DEBIT_PERCENT
    } else {
        DEBIT_PERCENT
    };
    let weeks_hours = f64::from(WEEK_MINS) / 60.0;
    let mut tightest = None::<f64>;
    let mut all_projected = true;
    for window in live {
        let hours_left = (window.resets_at.unwrap_or(now) - now) as f64 / 3600.0;
        let elapsed = weeks_hours - hours_left;
        if elapsed <= 0.0 {
            all_projected = false;
            continue;
        }
        let remaining = window.remaining_percent - debit;
        let burn = (window.used_percent + debit) / elapsed;
        let unused = (remaining - burn * hours_left).max(0.0);
        tightest = Some(tightest.map_or(unused, |previous| previous.min(unused)));
    }
    let unused = tightest.unwrap_or(0.0);
    if all_projected && unused > TARGET_UNUSED_PERCENT {
        Ok(Behind {
            sample_at,
            resets_at,
            unused_at_reset: unused,
            late,
        })
    } else {
        Err(Refusal::Ahead {
            unused_at_reset: unused,
        })
    }
}

pub fn same_window(a: Option<i64>, b: Option<i64>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => (a - b).abs() <= SAME_WINDOW_SECS,
        _ => true,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Grant {
    #[serde(default)]
    pub id: String,
    pub granted_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub struct Launch<'a> {
    pub execution_id: &'a str,
    pub job_id: &'a str,
}

#[derive(Debug, Default)]
struct Stored {
    grant: Option<Grant>,
    note: Option<String>,
    note_at: Option<i64>,
}

async fn load_stored(db: &LocalDb) -> Result<HashMap<String, Stored>, String> {
    let rows = db
        .query_all(
            "SELECT execution_id, paced_grant, paced_note, paced_note_at FROM run_queue
              WHERE paced_grant IS NOT NULL OR paced_note_at IS NOT NULL",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_i64(3)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows
        .into_iter()
        .map(|(id, grant, note, note_at)| {
            let grant = grant.and_then(|json| match serde_json::from_str(&json) {
                Ok(grant) => Some(grant),
                Err(error) => {
                    log::warn!("paced grant of execution {id} does not parse: {error}");
                    None
                }
            });
            (
                id,
                Stored {
                    grant,
                    note,
                    note_at,
                },
            )
        })
        .collect())
}

type Drains = HashMap<String, (Option<i64>, i64)>;

async fn load_drains(db: &LocalDb) -> Result<Drains, String> {
    let rows = db
        .query_all(
            "SELECT account_id, resets_at, drained_at FROM paced_account_drains",
            (),
            |row| Ok((row.text(0)?, row.opt_i64(1)?, row.i64(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows
        .into_iter()
        .map(|(account, resets_at, drained_at)| (account, (resets_at, drained_at)))
        .collect())
}

async fn quota_holds(orch: &Orchestrator) -> Result<Vec<(Option<String>, String)>, String> {
    let mut holds = Vec::new();
    for db in orch.db.all_dbs().await {
        holds.extend(
            db.query_all(
                "SELECT COALESCE(h.boundary_account_id, h.account_id), j.execution_id
                   FROM provider_limit_holds h JOIN jobs j ON j.id = h.job_id
                  WHERE h.state = 'active' AND h.boundary_source <> 'queue'
                    AND j.execution_id IS NOT NULL",
                (),
                |row| Ok((row.opt_text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?,
        );
    }
    Ok(holds)
}

#[derive(Debug, Clone, Default)]
struct Planned {
    execution_id: Option<String>,
    task: bool,
    account_id: Option<String>,
    model: Option<String>,
    backend: Option<String>,
}

impl Planned {
    fn unrouted(&self) -> Option<String> {
        let backend = self.backend.as_deref()?;
        crate::credentials::RoutedProvider::for_backend(backend)
            .is_none()
            .then(|| {
                format!("the work runs on {backend}, which has no subscription account to pace")
            })
    }
}

async fn planned(db: &LocalDb, job_id: &str) -> Result<Option<Planned>, String> {
    let row = db
        .query_opt(
            "SELECT j.parent_job_id IS NOT NULL, j.model, s.account_id, j.selection, j.execution_id,
                    s.backend
               FROM jobs j LEFT JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1",
            (job_id.to_string(),),
            |row| {
                Ok((
                    row.i64(0)? != 0,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                    row.opt_text(5)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((task, model, pinned, selection, execution_id, session_backend)) = row else {
        return Ok(None);
    };
    let selection: Option<serde_json::Value> =
        selection.and_then(|json| serde_json::from_str(&json).ok());
    let chosen = selection.as_ref().map(|value| &value["chosen"]);
    let backend = chosen
        .and_then(|chosen| chosen["backend"].as_str())
        .map(str::to_string)
        .or(session_backend.filter(|backend| backend != crate::threads::UNROUTED_PROVIDER));
    let routed = chosen
        .and_then(|chosen| chosen["backend"].as_str())
        .and_then(crate::credentials::RoutedProvider::for_backend)
        .is_some();
    let selected = selection
        .as_ref()
        .filter(|_| routed)
        .and_then(|value| value["account"]["id"].as_str())
        .map(str::to_string);
    Ok(Some(Planned {
        execution_id,
        task,
        account_id: pinned.or(selected),
        model: model.or_else(|| {
            chosen
                .and_then(|chosen| chosen["model"].as_str())
                .map(str::to_string)
        }),
        backend,
    }))
}

async fn probe_backend(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let probe_orch = orch.clone();
    let job = job_id.to_string();
    let probe = tokio::task::spawn_blocking(move || {
        crate::execution::jobs::probe_launch(&probe_orch, &job)
    })
    .await;
    match probe {
        Ok(Ok(probe)) => probe.backend,
        Ok(Err(error)) => {
            log::warn!("pacing could not probe job {job_id}'s backend: {error}");
            None
        }
        Err(error) => {
            log::warn!("pacing's backend probe for job {job_id} failed: {error}");
            None
        }
    }
}

async fn resolve_root(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    agent: &str,
    launching: Option<(&str, &Planned)>,
) -> Result<Option<(String, Planned)>, String> {
    let root = match launching {
        Some((job, planned)) => Some((job.to_string(), planned.clone())),
        None => match root_job(db, execution_id, agent).await? {
            Some(job) => planned(db, &job).await?.map(|planned| (job, planned)),
            None => None,
        },
    };
    let Some((job, mut planned)) = root else {
        return Ok(None);
    };
    if planned.backend.is_none() {
        planned.backend = probe_backend(orch, &job).await;
    }
    Ok(Some((job, planned)))
}

async fn family_live(db: &LocalDb, grant_id: &str) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM turns WHERE paced_grant_id = ?1 AND state IN ('running', 'pending')
          LIMIT 1",
        (grant_id.to_string(),),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

async fn root_job(db: &LocalDb, execution_id: &str, agent: &str) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT id FROM jobs WHERE execution_id = ?1 AND recipe_node_id = ?2
           AND parent_job_id IS NULL ORDER BY created_at DESC LIMIT 1",
        (execution_id.to_string(), agent.to_string()),
    )
    .await
    .map_err(|error| error.to_string())
}

static UNPACED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

async fn paced_agent(db: &LocalDb, execution_id: &str) -> Option<String> {
    if UNPACED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(execution_id)
    {
        return None;
    }
    let agent = cairn_core_base::jobs::queries::load_execution_snapshot(db, execution_id)
        .await
        .ok()
        .and_then(|snapshot| is_paced_shape(&snapshot));
    if agent.is_none() {
        let mut unpaced = UNPACED
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if unpaced.len() > 10_000 {
            unpaced.clear();
        }
        unpaced.insert(execution_id.to_string());
    }
    agent
}

struct Judge {
    now: i64,
    accounts: HashMap<String, ProviderAccount<crate::credentials::SecretRef>>,
    drains: Drains,
    holds: Vec<(Option<String>, String)>,
    host_held: bool,
}

impl Judge {
    async fn load(orch: &Orchestrator) -> Result<Self, String> {
        Ok(Self {
            now: orch.services.clock.now(),
            accounts: orch
                .provider_metadata()?
                .map(|store| {
                    store
                        .store
                        .accounts
                        .into_iter()
                        .map(|account| (account.id.clone(), account))
                        .collect()
                })
                .unwrap_or_default(),
            drains: load_drains(&orch.db.local).await?,
            holds: quota_holds(orch).await?,
            host_held: cairn_core_base::storage::launch_awaits_host(&orch.db.local)
                .await
                .map_err(|error| error.to_string())?,
        })
    }

    fn admit<'a>(
        &self,
        account_id: &str,
        model: Option<&str>,
        others: impl IntoIterator<Item = &'a Grant>,
        fresh: bool,
    ) -> Result<Grant, Denied> {
        let account = self
            .accounts
            .get(account_id)
            .ok_or("the account is no longer configured")?;
        if others
            .into_iter()
            .any(|grant| grant.account_id.as_deref() == Some(account_id))
        {
            return Err("another paced execution runs on the account".into());
        }
        if self
            .holds
            .iter()
            .any(|(held, _)| held.as_deref() == Some(account_id))
        {
            return Err("a quota hold stands on the account".into());
        }
        let behind = pace(account, model, self.now).map_err(|refusal| Denied {
            reason: refusal.reason(),
            unread: refusal.wants_reading().then(|| Unread {
                account_id: account_id.to_string(),
                newer_than: account
                    .health
                    .as_ref()
                    .and_then(|health| health.windows_captured_at)
                    .filter(|at| *at <= self.now)
                    .unwrap_or(i64::MIN),
            }),
        })?;
        if fresh {
            if let Some((resets_at, drained_at)) = self.drains.get(account_id) {
                if same_window(*resets_at, Some(behind.resets_at))
                    && *drained_at >= behind.sample_at
                {
                    return Err(Denied {
                        reason: "the account's usage reading predates paced work that ran since"
                            .into(),
                        unread: Some(Unread {
                            account_id: account_id.to_string(),
                            newer_than: *drained_at,
                        }),
                    });
                }
            }
        }
        Ok(Grant {
            id: String::new(),
            granted_at: self.now,
            account_id: Some(account_id.to_string()),
            sample_at: Some(behind.sample_at),
            resets_at: Some(behind.resets_at),
        })
    }
}

enum Write {
    Grant(String, Grant),
    Revoke(String, Option<String>),
    Note(String, String),
    Drain(String, Option<i64>),
}

async fn store(db: &LocalDb, writes: Vec<Write>, now: i64) -> Result<(), String> {
    if writes.is_empty() {
        return Ok(());
    }
    let writes: Vec<(u8, String, Option<String>, Option<i64>)> = writes
        .into_iter()
        .map(|write| match write {
            Write::Grant(id, grant) => (
                0,
                id,
                Some(serde_json::to_string(&grant).expect("a grant serializes")),
                None,
            ),
            Write::Revoke(id, note) => (1, id, note, None),
            Write::Note(id, note) => (2, id, Some(note), None),
            Write::Drain(account, resets_at) => (3, account, None, resets_at),
        })
        .collect();
    db.write(move |conn| {
        let writes = writes.clone();
        Box::pin(async move {
            for (kind, key, text, resets_at) in writes {
                match kind {
                    0 => {
                        conn.execute(
                            "UPDATE run_queue SET paced_grant = ?2, paced_note = NULL,
                               paced_note_at = NULL WHERE execution_id = ?1",
                            params![key.as_str(), text.as_deref()],
                        )
                        .await?;
                    }
                    1 => {
                        conn.execute(
                            "UPDATE run_queue SET paced_grant = NULL,
                               paced_note = COALESCE(?2, paced_note),
                               paced_note_at = CASE WHEN ?2 IS NULL THEN paced_note_at ELSE ?3 END
                             WHERE execution_id = ?1",
                            params![key.as_str(), text.as_deref(), now],
                        )
                        .await?;
                    }
                    2 => {
                        conn.execute(
                            "UPDATE run_queue SET paced_note = ?2, paced_note_at = ?3
                             WHERE execution_id = ?1",
                            params![key.as_str(), text.as_deref(), now],
                        )
                        .await?;
                    }
                    _ => {
                        conn.execute(
                            "INSERT INTO paced_account_drains (account_id, resets_at, drained_at)
                             VALUES (?1, ?2, ?3)
                             ON CONFLICT(account_id) DO UPDATE SET
                               resets_at = excluded.resets_at,
                               drained_at = MAX(paced_account_drains.drained_at, excluded.drained_at)",
                            params![key.as_str(), resets_at, now],
                        )
                        .await?;
                    }
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn revoke(writes: &mut Vec<Write>, id: &str, grant: &Grant, note: Option<String>) {
    writes.push(Write::Revoke(id.to_string(), note));
    if let Some(account) = &grant.account_id {
        writes.push(Write::Drain(account.clone(), grant.resets_at));
    }
}

pub(super) async fn settle_grants(
    orch: &Orchestrator,
    state: &mut QueueState,
    facts: &HashMap<String, ExecutionFact>,
    located: &Located,
    launch: Option<Launch<'_>>,
) -> Result<bool, String> {
    let local = orch.db.local.clone();
    let limit = usize::try_from(orch.get_settings().max_paced_executions).unwrap_or(0);
    let stored = load_stored(&local).await?;
    let mut judge = Judge::load(orch).await?;
    let now = judge.now;
    let mut writes = Vec::new();
    let mut kept: HashMap<String, Grant> = HashMap::new();
    let mut revoked: HashSet<String> = HashSet::new();
    let mut draining: HashSet<String> = HashSet::new();
    let mut unread: Vec<(Unread, String)> = Vec::new();
    let launch_planned = match launch.and_then(|launch| located.get(launch.execution_id)) {
        Some((db, _)) => planned(db, launch.expect("located").job_id).await?,
        None => None,
    };
    let launch_root = launch.zip(launch_planned.clone().filter(|planned| !planned.task));

    let mut existing: Vec<(&String, &Grant)> = stored
        .iter()
        .filter_map(|(id, stored)| stored.grant.as_ref().map(|grant| (id, grant)))
        .collect();
    existing.sort_by(|(a, x), (b, y)| (x.granted_at, a).cmp(&(y.granted_at, b)));
    for (id, grant) in existing {
        let activity = facts.get(id.as_str()).map(|fact| fact.activity);
        let item = state.item(id);
        let unseated = item.is_some_and(|item| !item.parked && !item.runs);
        if !unseated || activity.is_none_or(|activity| activity == Activity::Dormant) {
            let live = match (item, located.get(id.as_str())) {
                (Some(_), Some((db, _))) => family_live(db, &grant.id).await?,
                _ => false,
            };
            if live {
                draining.insert(id.clone());
                kept.insert(id.clone(), grant.clone());
            } else {
                revoke(&mut writes, id, grant, None);
                revoked.insert(id.clone());
            }
            continue;
        }
        let root_launch = launch_root
            .as_ref()
            .is_some_and(|(launch, _)| launch.execution_id == id.as_str());
        if activity == Some(Activity::Active) && !root_launch {
            kept.insert(id.clone(), grant.clone());
            continue;
        }
        if kept.len() >= limit {
            revoke(
                &mut writes,
                id,
                grant,
                Some("the paced bound is full".into()),
            );
            revoked.insert(id.clone());
            continue;
        }
        let pinned = launch_root
            .as_ref()
            .filter(|(launch, _)| launch.execution_id == id.as_str())
            .map(|(_, planned)| planned);
        let unrouted = match (&grant.account_id, located.get(id.as_str())) {
            (None, Some((db, _))) => match paced_agent(db, id).await {
                Some(agent) => {
                    let launching = launch_root
                        .as_ref()
                        .filter(|(launch, _)| launch.execution_id == id.as_str())
                        .map(|(launch, planned)| (launch.job_id, planned));
                    resolve_root(orch, db, id, &agent, launching)
                        .await?
                        .and_then(|(_, planned)| planned.unrouted())
                }
                None => None,
            },
            _ => None,
        };
        let judged = match (&grant.account_id, pinned, unrouted) {
            (None, _, Some(reason)) => Err(reason.into()),
            (Some(bound), Some(planned), _)
                if planned
                    .account_id
                    .as_ref()
                    .is_some_and(|account| account != bound) =>
            {
                Err("the launch would run on another account".into())
            }
            (Some(bound), planned, _) => judge
                .admit(
                    bound,
                    planned.and_then(|planned| planned.model.as_deref()),
                    kept.values(),
                    false,
                )
                .map(|fresh| Grant {
                    id: grant.id.clone(),
                    granted_at: grant.granted_at,
                    ..fresh
                }),
            (
                None,
                Some(Planned {
                    account_id: Some(account),
                    model,
                    ..
                }),
                None,
            ) => judge
                .admit(account, model.as_deref(), kept.values(), true)
                .map(|fresh| Grant {
                    id: grant.id.clone(),
                    granted_at: grant.granted_at,
                    ..fresh
                }),
            (None, _, None) => Ok(grant.clone()),
        };
        match judged {
            Ok(judged) => {
                if &judged != grant {
                    writes.push(Write::Grant(id.clone(), judged.clone()));
                }
                kept.insert(id.clone(), judged);
            }
            Err(denied) => {
                unread.extend(denied.unread.map(|missing| (missing, id.clone())));
                revoke(&mut writes, id, grant, Some(denied.reason));
                revoked.insert(id.clone());
            }
        }
    }

    for write in &writes {
        if let Write::Drain(account, resets_at) = write {
            judge.drains.insert(account.clone(), (*resets_at, now));
        }
    }
    let fleet_held = judge
        .holds
        .iter()
        .any(|(_, execution)| !kept.contains_key(execution));
    let mut granted = false;
    if !fleet_held && !judge.host_held {
        for item in &state.items {
            if kept.len() >= limit {
                break;
            }
            let id = &item.execution_id;
            if item.runs || item.parked || kept.contains_key(id) || revoked.contains(id) {
                continue;
            }
            if facts.get(id).map(|fact| fact.activity) != Some(Activity::Wanting) {
                continue;
            }
            let launching = launch.is_some_and(|launch| launch.execution_id == id.as_str());
            let cooling = stored
                .get(id)
                .and_then(|stored| stored.note_at)
                .is_some_and(|at| now - at < RETRY_AFTER_SECS);
            if cooling && !launching {
                continue;
            }
            let Some((db, _)) = located.get(id) else {
                continue;
            };
            let Some(agent) = paced_agent(db, id).await else {
                continue;
            };
            let launching = launch_root
                .as_ref()
                .filter(|(launch, _)| launch.execution_id == id.as_str())
                .map(|(launch, planned)| (launch.job_id, planned));
            let Some((_, planned)) = resolve_root(orch, db, id, &agent, launching).await? else {
                continue;
            };
            if cooling && planned.account_id.is_none() {
                continue;
            }
            let decided = match (planned.unrouted(), planned) {
                (Some(reason), _) => Err(reason.into()),
                (
                    None,
                    Planned {
                        account_id: Some(account),
                        model,
                        ..
                    },
                ) => judge
                    .admit(&account, model.as_deref(), kept.values(), true)
                    .map(|fresh| Grant {
                        id: new_grant_id(),
                        ..fresh
                    }),
                (
                    None,
                    Planned {
                        backend: Some(_), ..
                    },
                ) => Ok(Grant {
                    id: new_grant_id(),
                    granted_at: now,
                    account_id: None,
                    sample_at: None,
                    resets_at: None,
                }),
                (None, Planned { backend: None, .. }) => continue,
            };
            match decided {
                Ok(grant) => {
                    writes.push(Write::Grant(id.clone(), grant.clone()));
                    kept.insert(id.clone(), grant);
                    granted = true;
                }
                Err(Denied {
                    reason,
                    unread: missing,
                }) => {
                    unread.extend(missing.map(|missing| (missing, id.clone())));
                    let unchanged = stored.get(id).is_some_and(|stored| {
                        stored.note.as_deref() == Some(reason.as_str()) && cooling
                    });
                    if !unchanged {
                        writes.push(Write::Note(id.clone(), reason));
                    }
                }
            }
        }
    }
    store(&local, writes, now).await?;
    for (missing, execution) in &unread {
        request_reading(orch, missing, execution, now);
    }
    let mut by_age: Vec<(i64, &String)> = kept
        .iter()
        .map(|(id, grant)| (grant.granted_at, id))
        .collect();
    by_age.sort();
    let admitted: HashSet<&String> = by_age.into_iter().take(limit).map(|(_, id)| id).collect();
    let task_launch = launch
        .filter(|launch| {
            launch_planned.as_ref().is_some_and(|planned| {
                planned.task && planned.execution_id.as_deref() == Some(launch.execution_id)
            })
        })
        .map(|launch| launch.execution_id);
    let task_filed = match (task_launch, launch) {
        (Some(id), Some(launch)) => match (kept.get(id), located.get(id)) {
            (Some(grant), Some((db, _))) => task_filed_under(db, launch.job_id, &grant.id).await?,
            _ => false,
        },
        _ => false,
    };
    let paced: HashSet<String> = kept
        .iter()
        .filter(|(id, _)| !draining.contains(*id))
        .filter(|(id, grant)| {
            task_launch != Some(id.as_str())
                || (task_filed && grant.account_id.is_some() && admitted.contains(id))
        })
        .map(|(id, _)| id.clone())
        .collect();
    for item in &mut state.items {
        item.paced = paced.contains(&item.execution_id);
    }
    Ok(granted)
}

pub(super) async fn mark_stored(orch: &Orchestrator, state: &mut QueueState) {
    match load_stored(&orch.db.local).await {
        Ok(stored) => {
            for item in &mut state.items {
                item.paced = !item.runs
                    && !item.parked
                    && stored
                        .get(&item.execution_id)
                        .is_some_and(|stored| stored.grant.is_some());
            }
        }
        Err(error) => log::warn!("run queue could not read paced grants: {error}"),
    }
}

fn within_bound(stored: &HashMap<String, Stored>, execution_id: &str, limit: usize) -> bool {
    let mut grants: Vec<(i64, &String)> = stored
        .iter()
        .filter_map(|(id, stored)| stored.grant.as_ref().map(|grant| (grant.granted_at, id)))
        .collect();
    grants.sort();
    grants
        .iter()
        .take(limit)
        .any(|(_, id)| id.as_str() == execution_id)
}

fn new_grant_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Admitted {
    Seat,
    Unlisted,
    Unseated,
    Paced,
}

pub(crate) async fn fence(
    orch: &Orchestrator,
    execution_id: &str,
    job_id: &str,
    turn_id: Option<&str>,
    account_id: Option<&str>,
) -> Result<Admitted, String> {
    let admitted = fence_grant(orch, execution_id, job_id, turn_id, account_id).await?;
    if let (Some(turn_id), false) = (turn_id, admitted == Admitted::Paced) {
        let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
            .await
            .map_err(|error| error.to_string())?;
        db.execute(
            "UPDATE turns SET paced_grant_id = NULL WHERE id = ?1 AND state = 'pending'",
            (turn_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    Ok(admitted)
}

async fn fence_grant(
    orch: &Orchestrator,
    execution_id: &str,
    job_id: &str,
    turn_id: Option<&str>,
    account_id: Option<&str>,
) -> Result<Admitted, String> {
    let refusal = |reason: &str| {
        format!(
            "{}: not paced, {reason}",
            cairn_attention::wakes::provider_limits::QUEUED
        )
    };
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    if let Some(held) = super::queue::batched::fenced(&db, execution_id).await? {
        return Err(format!(
            "{}: {held}",
            cairn_attention::wakes::provider_limits::QUEUED
        ));
    }
    let local = orch.db.local.clone();
    let row = local
        .query_opt(
            "SELECT seat_place, paced_grant, parked_at IS NOT NULL FROM run_queue
              WHERE execution_id = ?1",
            (execution_id.to_string(),),
            |row| Ok((row.i64(0)?, row.opt_text(1)?, row.i64(2)? != 0)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((seat_place, grant, parked)) = row else {
        return Ok(Admitted::Unlisted);
    };
    if parked {
        return Ok(Admitted::Unseated);
    }
    if seat_place > 0 {
        return Ok(Admitted::Seat);
    }
    let Some(grant) = grant else {
        return Ok(Admitted::Unseated);
    };
    let grant: Grant = serde_json::from_str(&grant).map_err(|error| error.to_string())?;
    let planned = planned(&db, job_id).await?.unwrap_or_default();
    if planned.execution_id.as_deref() != Some(execution_id) {
        return Err(refusal("the launch is not this execution's work"));
    }
    let stored = load_stored(&local).await?;
    let limit = usize::try_from(orch.get_settings().max_paced_executions).unwrap_or(0);
    if planned.task {
        if grant.account_id.is_none() {
            return Err(refusal(
                "its parent's paced grant is not bound to an account yet",
            ));
        }
        if !within_bound(&stored, execution_id, limit) {
            return Err(refusal("the paced bound no longer admits new work"));
        }
        if !task_filed_under(&db, job_id, &grant.id).await? {
            return Err(refusal("the task was not filed under this paced grant"));
        }
        if let Some(turn_id) = turn_id {
            stamp(&db, turn_id, &grant.id).await?;
        }
        return Ok(Admitted::Paced);
    }
    let judge = Judge::load(orch).await?;
    let others: Vec<Grant> = stored
        .iter()
        .filter(|(id, _)| id.as_str() != execution_id)
        .filter_map(|(_, stored)| stored.grant.clone())
        .collect();
    let model = planned.model.as_deref();
    let decided = if !within_bound(&stored, execution_id, limit) {
        Err(Denied::from("the paced bound no longer admits it"))
    } else {
        match (&grant.account_id, account_id, planned.unrouted()) {
            (Some(bound), Some(pinned), _) if bound == pinned => {
                judge.admit(bound, model, &others, false)
            }
            (Some(_), _, _) => Err("the launch pinned another account".into()),
            (None, _, Some(reason)) => Err(reason.into()),
            (None, Some(pinned), None) => judge.admit(pinned, model, &others, true),
            (None, None, None) => Err("the launch has no subscription account".into()),
        }
        .map(|fresh| Grant {
            id: grant.id.clone(),
            granted_at: grant.granted_at,
            ..fresh
        })
    };
    let mut writes = Vec::new();
    let admitted = match decided {
        Ok(judged) => {
            if judged != grant {
                writes.push(Write::Grant(execution_id.to_string(), judged.clone()));
            }
            Ok(judged)
        }
        Err(denied) => {
            revoke(
                &mut writes,
                execution_id,
                &grant,
                Some(denied.reason.clone()),
            );
            Err(denied)
        }
    };
    store(&local, writes, judge.now).await?;
    match admitted {
        Ok(judged) => {
            if let Some(turn_id) = turn_id {
                stamp(&db, turn_id, &judged.id).await?;
            }
            Ok(Admitted::Paced)
        }
        Err(denied) => {
            if let Some(missing) = &denied.unread {
                request_reading(orch, missing, execution_id, judge.now);
            }
            Err(refusal(&denied.reason))
        }
    }
}

pub(crate) async fn grant_id(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Option<String>, String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT json_extract(paced_grant, '$.id') FROM run_queue
              WHERE execution_id = ?1 AND paced_grant IS NOT NULL",
            (execution_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())
}

pub(crate) async fn granted_without_seat(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<bool, String> {
    orch.db
        .local
        .query_opt_i64(
            "SELECT 1 FROM run_queue WHERE execution_id = ?1 AND seat_place = 0
               AND parked_at IS NULL AND paced_grant IS NOT NULL",
            (execution_id.to_string(),),
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| error.to_string())
}

async fn task_filed_under(db: &LocalDb, job_id: &str, grant_id: &str) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM jobs t
           JOIN delegated_packets p ON p.execution_id = t.execution_id
            AND (p.result_artifact_job_id = t.id
                 OR t.recipe_node_id = 'delegated-' || p.id || '-agent')
           JOIN turns pt ON pt.id = p.parent_turn_id
          WHERE t.id = ?1 AND pt.paced_grant_id = ?2
            AND NOT EXISTS (SELECT 1 FROM turns own WHERE own.job_id = t.id
                              AND own.paced_grant_id IS NOT NULL
                              AND own.paced_grant_id <> ?2
                              AND own.state <> 'pending')
          LIMIT 1",
        (job_id.to_string(), grant_id.to_string()),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

async fn stamp(db: &LocalDb, turn_id: &str, grant_id: &str) -> Result<(), String> {
    let stamped = db
        .execute(
            "UPDATE turns SET paced_grant_id = ?2 WHERE id = ?1
               AND (paced_grant_id IS NULL OR paced_grant_id = ?2 OR state = 'pending')",
            (turn_id.to_string(), grant_id.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    if stamped == 0 {
        return Err(format!("turn {turn_id} already ran on another paced grant"));
    }
    Ok(())
}

#[doc(hidden)]
pub async fn fence_continuation(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let addressed = db
        .query_opt_i64(
            "SELECT 1 FROM queued_messages WHERE job_id = ?1 AND kind = 'operator'
               AND delivered_at IS NULL LIMIT 1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    if addressed.is_some() {
        return Ok(false);
    }
    let Some(planned) = planned(&db, job_id).await? else {
        return Ok(false);
    };
    let Some(execution_id) = planned.execution_id else {
        return Ok(false);
    };
    let Some(account) = planned.account_id else {
        return Ok(false);
    };
    match crate::execution::queue::paced_delivery_fence(
        orch,
        &execution_id,
        job_id,
        None,
        Some(&account),
    )
    .await?
    {
        Admitted::Paced => Ok(true),
        Admitted::Unseated => Err(format!(
            "{}: no seat and no paced grant",
            cairn_attention::wakes::provider_limits::QUEUED
        )),
        Admitted::Seat | Admitted::Unlisted => Ok(false),
    }
}

pub async fn run_paced_origin(orch: &Orchestrator, run_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_opt_i64(
        "SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
           JOIN turns t ON t.id = j.current_turn_id AND t.run_id = r.id
          WHERE r.id = ?1 AND t.paced_grant_id IS NOT NULL",
        (run_id.to_string(),),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

pub async fn refuse_paced_actor(orch: &Orchestrator, run_id: Option<&str>) -> Result<(), String> {
    let Some(run_id) = run_id else {
        return Ok(());
    };
    if run_paced_origin(orch, run_id).await? {
        return Err(PUBLICATION_REFUSED.to_string());
    }
    Ok(())
}

pub const PUBLICATION_REFUSED: &str = "This turn runs paced above the run queue's seats (tenet 1533), and paced work never publishes. Commit to the branch and report; publishing a pull request needs an ordinary shipping execution.";
