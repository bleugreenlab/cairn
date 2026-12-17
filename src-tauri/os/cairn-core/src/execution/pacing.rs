//! Paced admission above the run queue's seats (tenet 1533).
//!
//! A subscription's weekly allowance expires at its reset whether or not it
//! was spent, while work waits behind the fleet cap. A paced grant lets a whole
//! report-shaped execution start above the seats on an account that is behind
//! pace on its weekly window, without changing who holds a seat or in what
//! order.
//!
//! - **Which work** ([`is_paced_shape`]): the execution's effective graph has
//!   exactly one agent node, that agent ends the recipe in a report
//!   ([`super::report_resolution::is_report_terminal`]), and the graph holds no
//!   action, PR, checkpoint, condition or decision node. The agent's own tasks
//!   share its grant; no other execution or node does.
//! - **Which account**: the one the work runs on, the root job's session pin
//!   or else the account its job's selection named. Only work whose backend
//!   draws on a subscription (`RoutedProvider`) is ever granted; the backend
//!   is the stored selection's, else the session's, else what the same
//!   no-store probe a held launch asks would choose now
//!   ([`crate::execution::jobs::probe_launch`]). Work on any other backend,
//!   or whose backend nothing can answer yet, waits for a seat. A settle may
//!   grant subscription work whose launch has no account yet, unbound, so its
//!   held launch re-drives; the launch gate binds it, and the pin point in
//!   ordinary admission ([`confirm_pin`]) revalidates it before any provider
//!   work. A grant never moves work to another account.
//! - **Behind pace** ([`pace`]): a subscription account whose weekly usage was
//!   measured at most [`SAMPLE_MAX_AGE_SECS`] ago, debited by the candidate's
//!   fixed allowance, still projects strictly more than
//!   [`TARGET_UNUSED_PERCENT`] unused at its reset, through the one projection
//!   routing ranks accounts by (`cairn_models::types::supply::account_cost`).
//! - **Bounds**: `maxPacedExecutions` grants across the runner and one per
//!   account. A new grant on an account needs a reading taken after the last
//!   paced work on that account and week drained (`paced_account_drains`). A
//!   quota hold on the account, or on any work that is not paced, stops new
//!   grants, and so does a launch already waiting on this host's runtime
//!   admission gates.
//! - **Delivery** ([`fence`]): re-judged under the queue lock at the pin and
//!   again when a queued launch is promoted, and the turn delivered is
//!   stamped with its grant's id (`turns.paced_grant_id`). That stamp, never the
//!   queue's later state, seats the turn's write checks at the deferred seat
//!   and refuses its publication.
//!
//! A grant is not a seat: `QueueItem::runs`, ranks, moves and seat epochs
//! never see it. Ordinary seating is decided first; a granted execution that
//! wins a seat drops its grant. Lowering the bound, an account moving ahead of
//! pace or a stale reading stops new starts and resumes, and work already
//! running drains rather than being stopped.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use cairn_db::turso::params;
use cairn_models::types::supply::{account_cost, projected_unused, Cost};
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
use serde::{Deserialize, Serialize};

use super::queue::{Activity, ExecutionFact, Located, QueueState};
use crate::credentials::{ProviderAccount, ProviderAccountHealth};
use crate::models::{ExecutionSnapshot, RecipeNodeType};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

/// The oldest weekly reading a grant is judged on: about twice Claude's
/// observed refresh cadence. Older readings refuse rather than guess.
pub const SAMPLE_MAX_AGE_SECS: i64 = 45 * 60;
/// The share of the week a paced start must leave projected unused at reset.
pub const TARGET_UNUSED_PERCENT: f64 = 5.0;
/// The fixed allowance a candidate is debited before its account is judged.
pub const DEBIT_PERCENT: f64 = 2.0;
/// The allowance in the last [`LATE_SLICE_SECS`] of a week, when landing on
/// the limit holds whatever is running.
pub const LATE_DEBIT_PERCENT: f64 = 4.0;
pub const LATE_SLICE_SECS: i64 = 6 * 3600;
/// Resets within this of each other are the same week: providers jitter the
/// reported instant by seconds, while a real replacement moves it by days.
pub const SAME_WINDOW_SECS: i64 = 3600;
/// How long a refused entry waits before a settle tries it again unprompted.
pub const RETRY_AFTER_SECS: i64 = 15 * 60;
const WEEK_MINS: i32 = 7 * 24 * 60;

/// The agent node of a paced-shaped graph, or `None` when the graph is not
/// one. Judged on the effective snapshot, so a branch-target launch whose PR
/// was pruned is judged on what actually runs, and a recipe qualifies by its
/// shape whatever it or its agents are called.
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

/// Why an account cannot take a paced start now.
#[derive(Debug, Clone, PartialEq)]
pub enum Refusal {
    NotSubscription,
    Unmeasured,
    Stale { age_secs: i64 },
    Blocked,
    NoWeeklyWindow,
    InvalidReading,
    Ahead { projected_unused: f64 },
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
            Refusal::Ahead { projected_unused } => format!(
                "the account is on pace ({projected_unused:.1}% projected unused after the allowance)"
            ),
        }
    }
}

/// An account behind pace, and the reading that says so.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Behind {
    pub sample_at: i64,
    pub resets_at: i64,
    pub projected_unused: f64,
    pub late: bool,
}

/// A seven-day window: Claude's `weekly` scope, or a seven-day rolling one
/// (Codex `primary`).
fn is_weekly(window: &ProviderUsageWindow) -> bool {
    match window.scope {
        ProviderUsageScope::Weekly => window
            .window_duration_mins
            .is_none_or(|mins| mins == WEEK_MINS),
        ProviderUsageScope::RollingWindow => window.window_duration_mins == Some(WEEK_MINS),
        _ => false,
    }
}

/// Whether `account` can take a paced start of `requested_model` at `now`.
pub fn pace(
    account: &ProviderAccount,
    requested_model: Option<&str>,
    now: i64,
) -> Result<Behind, Refusal> {
    if !account.is_routed_subscription() {
        return Err(Refusal::NotSubscription);
    }
    pace_reading(
        account.health.as_ref().ok_or(Refusal::Unmeasured)?,
        requested_model,
        now,
    )
}

/// [`pace`] on the account's stored health. Only the weekly windows that
/// apply to the model are projected; a session window never sets pace,
/// though a block it caused refuses like any other.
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
    let debited: Vec<ProviderUsageWindow> = live
        .into_iter()
        .map(|window| {
            let mut window = window.clone();
            window.window_duration_mins = Some(WEEK_MINS);
            window.used_percent += debit;
            window.remaining_percent -= debit;
            window
        })
        .collect();
    match account_cost(Some((debited.as_slice(), sample_at)), requested_model, now) {
        Some(Cost::Expiring { percent, .. }) if percent > TARGET_UNUSED_PERCENT => Ok(Behind {
            sample_at,
            resets_at,
            projected_unused: percent,
            late,
        }),
        _ => Err(Refusal::Ahead {
            projected_unused: debited
                .iter()
                .filter_map(|window| projected_unused(window, now))
                .reduce(f64::min)
                .unwrap_or(0.0),
        }),
    }
}

/// Whether two reported resets name the same week. An unknown reset is
/// treated as the same, so a missing number never lifts a guard.
pub fn same_window(a: Option<i64>, b: Option<i64>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => (a - b).abs() <= SAME_WINDOW_SECS,
        _ => true,
    }
}

/// One execution's live paced grant, as `run_queue.paced_grant` holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Grant {
    /// This grant instance: kept when it binds or is judged again, new when
    /// an execution is granted afresh. Turns record it (`turns.paced_grant_id`)
    /// and a task proves its lineage by it.
    #[serde(default)]
    pub id: String,
    pub granted_at: i64,
    /// `None` until a launch binds it to the account the work runs on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
}

/// The launch a queue pass answers, when one asks.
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

/// Every active hold a provider's limit armed (any hold the queue did not),
/// with the account it names and the execution whose work it holds.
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

/// The account, model and backend a job's launch runs on, as far as is known
/// before it starts: its session's pin, else the account its selection named.
#[derive(Debug, Clone, Default)]
struct Planned {
    execution_id: Option<String>,
    task: bool,
    account_id: Option<String>,
    model: Option<String>,
    /// The selection's backend, else the session's.
    backend: Option<String>,
}

impl Planned {
    /// Why this launch is never paced whatever its account: its backend is
    /// known and draws on no subscription. `None` for a subscription backend
    /// or one not known yet.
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
        .or(session_backend);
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

/// The backend `job_id`'s launch would run on when nothing stored says: the
/// same no-store probe a held launch asks. `None` when selection cannot
/// answer now (misconfigured, or held for supply).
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

/// The root job of `execution_id`'s `agent` and what its launch runs on:
/// `launching`'s when the root is the launch this pass is for, else what is
/// stored, and the backend from [`probe_backend`] when nothing stored names
/// it. `None` while the execution has no root job.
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

/// Whether a turn grant `grant_id` admitted is running or about to start.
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

/// The newest job of the execution's agent node.
async fn root_job(db: &LocalDb, execution_id: &str, agent: &str) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT id FROM jobs WHERE execution_id = ?1 AND recipe_node_id = ?2
           AND parent_job_id IS NULL ORDER BY created_at DESC LIMIT 1",
        (execution_id.to_string(), agent.to_string()),
    )
    .await
    .map_err(|error| error.to_string())
}

/// Executions already judged not paced-shaped. A snapshot is frozen, so only
/// the negative is cached; a positive is read again when it is granted.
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

/// What one pass decides about accounts, and the facts it judges by.
struct Judge {
    now: i64,
    accounts: HashMap<String, ProviderAccount>,
    drains: Drains,
    holds: Vec<(Option<String>, String)>,
    /// A launch already waits in a runtime admission lane: this host's
    /// memory, pipe-floor or boot-ramp gates are holding work back, and paced
    /// work would only queue behind it holding a grant.
    host_held: bool,
}

impl Judge {
    async fn load(orch: &Orchestrator) -> Result<Self, String> {
        Ok(Self {
            now: orch.services.clock.now(),
            accounts: orch
                .get_credential_store()
                .map(|store| {
                    store
                        .accounts
                        .into_iter()
                        .map(|account| (account.id.clone(), account))
                        .collect()
                })
                .unwrap_or_default(),
            drains: load_drains(&orch.db.local).await?,
            holds: quota_holds(orch).await?,
            host_held: orch
                .db
                .local
                .query_opt_i64(
                    "SELECT 1 FROM runtime_admission_requests WHERE state = 'queued' LIMIT 1",
                    (),
                )
                .await
                .map_err(|error| error.to_string())?
                .is_some(),
        })
    }

    /// A grant on `account_id`, or why not. `fresh` is a new start, which
    /// also needs a reading newer than the last paced work on the account
    /// and week; a grant continuing its own work is judged on pace alone.
    fn admit<'a>(
        &self,
        account_id: &str,
        model: Option<&str>,
        others: impl IntoIterator<Item = &'a Grant>,
        fresh: bool,
    ) -> Result<Grant, String> {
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
        let behind = pace(account, model, self.now).map_err(|refusal| refusal.reason())?;
        if fresh {
            if let Some((resets_at, drained_at)) = self.drains.get(account_id) {
                if same_window(*resets_at, Some(behind.resets_at))
                    && *drained_at >= behind.sample_at
                {
                    return Err(
                        "the account's usage reading predates paced work that ran since".into(),
                    );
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

/// Under the queue lock, after the ordinary decision: keep, bind and revoke
/// the stored grants, grant new ones in the list's order while the bound
/// allows, and mark `state`'s paced entries. Returns whether any execution
/// was newly granted.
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
    // Grants that admit nothing new but still count, while turns they
    // admitted run.
    let mut draining: HashSet<String> = HashSet::new();
    let launch_planned = match launch.and_then(|launch| located.get(launch.execution_id)) {
        Some((db, _)) => planned(db, launch.expect("located").job_id).await?,
        None => None,
    };
    // The launching job's own account, when it is the root's: a task keeps
    // its own routing and never binds or moves its parent's grant.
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
            // No longer admitted on the grant (seated, parked, idle or gone),
            // but a turn it admitted may still be running or about to: the
            // grant keeps its place in the bound and on its account until
            // that family drains, and only then records the drain.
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
            // Running work drains whatever the bound or the account says now;
            // a new root turn is a new start, judged below.
            kept.insert(id.clone(), grant.clone());
            continue;
        }
        // Due to start or resume: a new start, judged again.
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
        // An unbound grant is upheld only for subscription work: one stored
        // for work that turns out to run elsewhere is released before its
        // launch is driven onto a refusal.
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
            (None, _, Some(reason)) => Err(reason),
            (Some(bound), Some(planned), _)
                if planned
                    .account_id
                    .as_ref()
                    .is_some_and(|account| account != bound) =>
            {
                Err("the launch would run on another account".to_string())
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
            Err(reason) => {
                revoke(&mut writes, id, grant, Some(reason));
                revoked.insert(id.clone());
            }
        }
    }

    // A grant this pass released has drained now: a new grant on its account
    // in this same pass needs a reading newer than that too.
    for write in &writes {
        if let Write::Drain(account, resets_at) = write {
            judge.drains.insert(account.clone(), (*resets_at, now));
        }
    }
    // Work a provider's limit holds and that is not paced: the fleet is short
    // of supply, and paced work would compete with it.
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
            // No root job yet: nothing to pace, and the next pass asks again.
            let Some((_, planned)) = resolve_root(orch, db, id, &agent, launching).await? else {
                continue;
            };
            let decided = match (planned.unrouted(), planned) {
                (Some(reason), _) => Err(reason),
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
                // Subscription work with no account yet: grant unbound, so
                // the held launch is driven to the point that picks one,
                // which binds or refuses it.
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
                // Nothing says what the work runs on yet (misconfigured, or
                // held for supply): a grant would only drive its launch onto
                // a refusal, so it waits, and the next pass asks again.
                (None, Planned { backend: None, .. }) => continue,
            };
            match decided {
                Ok(grant) => {
                    writes.push(Write::Grant(id.clone(), grant.clone()));
                    kept.insert(id.clone(), grant);
                    granted = true;
                }
                Err(reason) => {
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
    // A task launch is a new start on its parent's grant: it is admitted only
    // while that grant is bound and within the bound. Otherwise it is held
    // like any unseated work, while tasks already running drain.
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
    let paced: HashSet<String> = kept
        .iter()
        .filter(|(id, _)| !draining.contains(*id))
        .filter(|(id, grant)| {
            task_launch != Some(id.as_str())
                || (grant.account_id.is_some() && admitted.contains(id))
        })
        .map(|(id, _)| id.clone())
        .collect();
    for item in &mut state.items {
        item.paced = paced.contains(&item.execution_id);
    }
    Ok(granted)
}

/// Mark `state`'s paced entries from the stored grants alone, when a pass
/// could not judge them: a grant is never lost to a failed read.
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

/// Whether `execution_id`'s grant is among the oldest `limit` grants, the
/// ones the bound still admits.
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

/// How the queue admits a launch at the delivery fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admitted {
    /// The execution holds a seat.
    Seat,
    /// The queue does not hold the execution (a thread's own work, another
    /// runner's): not the queue's to answer.
    Unlisted,
    /// Unseated (or parked) with no grant: ordinary admission's own boundary
    /// holds it.
    Unseated,
    /// On the execution's exact paced grant, which the fence judged and the
    /// launched turn records.
    Paced,
}

/// The delivery fence: the last check before a launch's provider work, under
/// the queue lock, at the pin point of ordinary admission and again when a
/// queued launch is promoted (and, for a continuation, at its launch gate).
/// It answers how the queue admits the launch ([`Admitted`]) and refuses only
/// a launch that would run on a grant the fence cannot uphold.
///
/// A granted root launch must still be within the bound, pinned to the
/// grant's account (an unbound grant binds to the pin here), and that account
/// still behind pace on a fresh reading. Anything else revokes the grant and
/// refuses, so a launch that waited in a runtime lane while the reading aged
/// or the operator turned pacing off never starts on it. A task keeps its own
/// routing but needs the exact grant its parent ran on: a parent turn stamped
/// with this grant before the task was filed, and no turn of its own on
/// another.
///
/// An admitted launch stamps `turn_id` with the grant's id: the turn's
/// immutable paced origin.
pub(crate) async fn fence(
    orch: &Orchestrator,
    execution_id: &str,
    job_id: &str,
    turn_id: Option<&str>,
    account_id: Option<&str>,
) -> Result<Admitted, String> {
    let admitted = fence_grant(orch, execution_id, job_id, turn_id, account_id).await?;
    // An undelivered turn stamped on an earlier attempt that is now admitted
    // otherwise carries no paced origin: it runs on what admits it now.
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
    let refusal = |reason: &str| {
        format!(
            "{}: not paced, {reason}",
            crate::orchestrator::wakes::QUEUED
        )
    };
    let grant: Grant = serde_json::from_str(&grant).map_err(|error| error.to_string())?;
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let planned = planned(&db, job_id).await?.unwrap_or_default();
    if planned.execution_id.as_deref() != Some(execution_id) {
        return Err(refusal("the launch is not this execution's work"));
    }
    let stored = load_stored(&local).await?;
    let limit = usize::try_from(orch.get_settings().max_paced_executions).unwrap_or(0);
    if planned.task {
        // A task's own launch or resume is a new start on its parent's grant;
        // a task already running is not asked again and drains.
        if grant.account_id.is_none() {
            return Err(refusal(
                "its parent's paced grant is not bound to an account yet",
            ));
        }
        if !within_bound(&stored, execution_id, limit) {
            return Err(refusal("the paced bound no longer admits new work"));
        }
        // The exact turn that filed the task is its packet's `parent_turn_id`,
        // recorded when the task was spawned; it must have run on this grant.
        let owned = db
            .query_opt_i64(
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
                (job_id.to_string(), grant.id.clone()),
            )
            .await
            .map_err(|error| error.to_string())?;
        if owned.is_none() {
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
        Err("the paced bound no longer admits it".to_string())
    } else {
        match (&grant.account_id, account_id, planned.unrouted()) {
            (Some(bound), Some(pinned), _) if bound == pinned => {
                judge.admit(bound, model, &others, false)
            }
            (Some(_), _, _) => Err("the launch pinned another account".to_string()),
            (None, _, Some(reason)) => Err(reason),
            (None, Some(pinned), None) => judge.admit(pinned, model, &others, true),
            (None, None, None) => Err("the launch has no subscription account".to_string()),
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
        Err(reason) => {
            revoke(&mut writes, execution_id, &grant, Some(reason.clone()));
            Err(reason)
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
        Err(reason) => Err(refusal(&reason)),
    }
}

/// Record that `turn_id` runs on grant `grant_id`. An undelivered (`pending`)
/// turn takes the grant this claim admits it on, replacing one an earlier,
/// refused attempt recorded; a turn that already ran keeps its origin, and a
/// claim on another grant for it is refused.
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

/// The fence for a continuation of `job_id`, at its launch gate, before any
/// delivery is claimed. `Ok(true)` when it is admitted only on a paced grant:
/// such a continuation never takes the inline warm delivery, and goes through
/// durable admission, whose pin and promotion fences (the latter at the final
/// claim, which hands a warm process its prompt) stamp the exact grant on the
/// turn. Unseated with no grant, it is refused like any unseated work.
/// `Ok(false)` for seated, unlisted, operator-addressed and not-yet-pinned
/// continuations, which ordinary admission answers as it always has.
pub(crate) async fn fence_continuation(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    // The operator's own message runs the addressed agent wherever it is,
    // exactly as the queue's gate lets it.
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
        // Not pinned yet: it goes cold, and meets the fence at the pin.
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
            crate::orchestrator::wakes::QUEUED
        )),
        Admitted::Seat | Admitted::Unlisted => Ok(false),
    }
}

/// Whether the turn run `run_id` is serving now was delivered on a paced
/// grant (`turns.paced_grant_id`): the origin of whatever that run does in
/// its current call, whatever the queue has said about the execution since.
/// Asked while the call is in flight, the job's head is the run's own turn
/// (`t.run_id`), never a successor's.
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

/// Refuse a publication act (a create-pr version, a merge) when its actor is
/// a run serving a paced turn. An act with no run is the operator's or the
/// system's own and is never refused here; a read that fails refuses.
pub async fn refuse_paced_actor(orch: &Orchestrator, run_id: Option<&str>) -> Result<(), String> {
    let Some(run_id) = run_id else {
        return Ok(());
    };
    if run_paced_origin(orch, run_id).await? {
        return Err(PUBLICATION_REFUSED.to_string());
    }
    Ok(())
}

/// What publication says to a paced turn: work admitted above the seats
/// never ships, so its result reaches a branch only through an ordinary
/// execution.
pub const PUBLICATION_REFUSED: &str = "This turn runs paced above the run queue's seats (tenet 1533), and paced work never publishes. Commit to the branch and report; publishing a pull request needs an ordinary shipping execution.";

#[cfg(test)]
#[path = "pacing_tests.rs"]
mod tests;
