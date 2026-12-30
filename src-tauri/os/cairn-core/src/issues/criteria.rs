pub mod payload;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use cairn_db::storage::criteria::{
    self as store, Baseline, Criterion, CriterionSpec, CriterionState, Freeze, Frozen,
    NewCriterion, StartKind, Starts, Verdict, JUDGE_GRACE_MS, START_BOUND_MS,
};
use cairn_db::storage::metrics::{
    self as metrics_store, Metric, MetricStatus, Reading, ReadingStatus, SourceKind,
    WindowAggregate,
};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use crate::config::project_settings::LiveAt;
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::wakes::metrics::{deliver_to_thread_conn, format_value, nudge_all};
use crate::orchestrator::wakes::{
    boot_containment, unstamped_build_wait, BootContainment, Containment, RunnerBoot,
    StoreContainment, STAMPED_BOOT_SOURCE, UNSTAMPED_BUILD_CAUSE,
};
use crate::orchestrator::Orchestrator;
use crate::transitions::Resolution;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
pub use payload::{describe_within, CriterionEdit, CriterionInput};

pub type Nudge = (String, DeliveryUrgency);

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

fn date_of(ms: i64) -> String {
    crate::clock::date(ms.div_euclid(1_000)).unwrap_or_else(|| ms.to_string())
}

fn month_day(ms: i64) -> String {
    date_of(ms).get(5..).map(str::to_string).unwrap_or_default()
}

#[doc(hidden)]
pub fn within_words(seconds: i64) -> String {
    match seconds {
        s if s % 86_400 == 0 => plural(s / 86_400, "day"),
        s if s % 3_600 == 0 => plural(s / 3_600, "hour"),
        s => plural(s / 60, "minute"),
    }
}

fn plural(count: i64, unit: &str) -> String {
    if count == 1 {
        format!("1 {unit}")
    } else {
        format!("{count} {unit}s")
    }
}

pub fn describe_prediction(metric: &str, spec: &CriterionSpec) -> String {
    format!(
        "{metric} {} {} within {} from {}",
        spec.comparison.as_str(),
        format_value(spec.threshold),
        describe_within(spec.within_seconds),
        spec.starts.as_str()
    )
}

#[derive(Debug, Clone, Default)]
pub struct Filer {
    pub created_by: String,
    pub recipe: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
}

pub async fn filer_of(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
) -> Filer {
    let Some(run_id) = request.run_id.clone() else {
        return Filer {
            created_by: serde_json::json!({"kind": "operator"}).to_string(),
            ..Filer::default()
        };
    };
    let home = cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
        .await
        .ok();
    let created_by =
        serde_json::json!({"kind": "agent", "node": home, "run_id": run_id}).to_string();
    let execution = orch
        .db
        .local
        .query_opt(
            "SELECT NULLIF(e.recipe_id, 'declarative'), j.model, j.selection FROM runs r JOIN jobs j ON j.id = r.job_id \
             LEFT JOIN executions e ON e.id = j.execution_id WHERE r.id = ?1",
            (run_id,),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .ok()
        .flatten();
    let (recipe, model, selection) = execution.unwrap_or_default();
    let effort = selection
        .and_then(|json| serde_json::from_str::<serde_json::Value>(&json).ok())
        .and_then(|selection| {
            selection
                .pointer("/requirement/effort")
                .and_then(|effort| effort.as_str().map(str::to_string))
        });
    Filer {
        created_by,
        recipe,
        model,
        effort,
    }
}

struct IssueRow {
    id: String,
    project_id: String,
    status: String,
    resolved_at: Option<i64>,
    author_principal_json: Option<String>,
    parent_thread_id: Option<String>,
}

async fn load_issue(db: &LocalDb, project_id: &str, number: i32) -> Result<IssueRow, String> {
    db.query_opt(
        "SELECT id, project_id, status, COALESCE(merged_at, closed_at, done_at), \
         author_principal_json, parent_thread_id FROM issues WHERE project_id = ?1 AND number = ?2",
        (project_id.to_string(), i64::from(number)),
        |row| {
            Ok(IssueRow {
                id: row.text(0)?,
                project_id: row.text(1)?,
                status: row.text(2)?,
                resolved_at: row.opt_i64(3)?,
                author_principal_json: row.opt_text(4)?,
                parent_thread_id: row.opt_text(5)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "no such issue".to_string())
}

fn resolved_refusal(label: &str, status: &str, resolved_at: Option<i64>) -> String {
    let when = resolved_at
        .and_then(crate::clock::stamp)
        .map(|at| format!(" ({at})"))
        .unwrap_or_default();
    match status {
        "merged" => format!(
            "the success criteria on {label} froze at merge{when}; a prediction cannot change after its result is knowable"
        ),
        other => format!(
            "{label} was resolved {other}{when}, which settled its success criteria; a prediction cannot change after its result is knowable (reopen it to add new ones)"
        ),
    }
}

fn is_resolved(status: &str) -> bool {
    matches!(status, "merged" | "closed" | "done")
}

async fn recipient_for(db: &LocalDb, issue: &IssueRow) -> Option<String> {
    let filer_thread = async {
        let author: serde_json::Value =
            serde_json::from_str(issue.author_principal_json.as_deref()?).ok()?;
        let node = author.get("node")?.as_str()?;
        let node = cairn_uri::canonical_home(node);
        let (_, home) = cairn_uri::thread_root(&cairn_uri::parse_uri(&node)?)?;
        cairn_core_base::threads::address::thread_id_in_project(db, &issue.project_id, &home)
            .await
            .ok()
            .flatten()
    };
    match filer_thread.await {
        Some(thread) => Some(thread),
        None => issue.parent_thread_id.clone(),
    }
}

async fn baseline_at_conn(
    conn: &TrackedConnection,
    metric_name: &str,
    metric: Option<&Metric>,
    spec: &CriterionSpec,
    now: i64,
) -> DbResult<(CriterionState, Option<Baseline>, Option<String>)> {
    let Some(metric) = metric else {
        return Ok((
            CriterionState::PendingBaseline,
            None,
            Some(format!(
                "metric {metric_name} is not defined yet; its baseline waits for its first reading"
            )),
        ));
    };
    let from = now - spec.within_seconds * 1_000;
    let window = metrics_store::window_conn(conn, metric.id, from, now, spec.min_n).await?;
    if window.evidence == 0 {
        return Ok((
            CriterionState::PendingBaseline,
            None,
            Some(format!(
                "{metric_name} has no evidence readings in the last {}; its baseline waits for its next reading",
                describe_within(spec.within_seconds)
            )),
        ));
    }
    Ok((
        CriterionState::Open,
        Some(Baseline::of(&window, from, now, now)),
        None,
    ))
}

fn baseline_phrase(criterion: &Criterion) -> String {
    match (&criterion.baseline, criterion.state) {
        (Some(baseline), _) => match baseline.value {
            Some(value) => format!(
                "baseline {} ({} readings, {}..{})",
                format_value(value),
                baseline.readings,
                month_day(baseline.from_ms),
                month_day(baseline.to_ms)
            ),
            None => "baseline none: no readings before merge".to_string(),
        },
        (None, _) if criterion.spec.starts == Starts::Revision => {
            "baseline: read at the merge's base commit when judged".to_string()
        }
        (None, _) => format!(
            "baseline pending: {}",
            criterion.reason.as_deref().unwrap_or("no readings yet")
        ),
    }
}

pub async fn check_metric_names(
    orch: &Orchestrator,
    project_key: &str,
    edits: &[CriterionEdit],
) -> Result<(), String> {
    if !edits
        .iter()
        .any(|edit| matches!(edit, CriterionEdit::Upsert(_)))
    {
        return Ok(());
    }
    let db = orch.db.for_project(project_key).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project_key).await?;
    let names = db
        .read(move |conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT name FROM metrics WHERE project_id = ?1 ORDER BY name",
                        params![project_id.as_str()],
                    )
                    .await?;
                let mut names = Vec::new();
                while let Some(row) = rows.next().await? {
                    names.push(row.text(0)?);
                }
                Ok(names)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    for edit in edits {
        let CriterionEdit::Upsert(input) = edit else {
            continue;
        };
        if names.contains(&input.metric) {
            continue;
        }
        let mut close: Vec<_> = names
            .iter()
            .map(|name| {
                (
                    cairn_common::adjustment::edit_distance(&input.metric, name),
                    name.as_str(),
                )
            })
            .collect();
        close.sort_unstable();
        let suggestions: Vec<_> = close
            .into_iter()
            .take(3)
            .map(|(_, name)| format!("`{name}`"))
            .collect();
        let nearby = if suggestions.is_empty() {
            String::new()
        } else {
            format!("; nearest metric names: {}", suggestions.join(", "))
        };
        return Err(format!(
            "success.metric: unknown metric {:?}{nearby}; see cairn://p/{}/metrics",
            input.metric,
            cairn_uri::canonical_project(project_key),
        ));
    }
    Ok(())
}

const REQUIRED_ON_NEW: &str =
    "a new criterion needs comparison, threshold and within (e.g. {metric:\"m\", comparison:\"<=\", threshold:0, within:\"14d\"})";

fn refuse_revision_on_sql(
    metric_name: &str,
    metric: Option<&Metric>,
    starts: Starts,
) -> Result<(), String> {
    if starts == Starts::Revision && metric.is_some_and(|metric| metric.source == SourceKind::Sql) {
        return Err(format!(
            "{metric_name} is read from SQL, and an SQL reading never carries a revision; starts:\"revision\" needs a push metric whose readings name their commit"
        ));
    }
    Ok(())
}

pub async fn precheck_create(
    orch: &Orchestrator,
    project_key: &str,
    edits: &[CriterionEdit],
) -> Result<(), String> {
    let db = orch.db.for_project(project_key).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project_key).await?;
    for edit in edits {
        let input = match edit {
            CriterionEdit::Withdraw { metric } => {
                return Err(format!(
                    "success: a new issue has no criterion on {metric} to withdraw"
                ))
            }
            CriterionEdit::Upsert(input) => input,
        };
        if input.comparison.is_none() || input.threshold.is_none() || input.within_seconds.is_none()
        {
            return Err(format!(
                "the criterion on {}: {REQUIRED_ON_NEW}",
                input.metric
            ));
        }
        let (project_id, name) = (project_id.clone(), input.metric.clone());
        let metric = db
            .read(move |conn| {
                let (project_id, name) = (project_id.clone(), name.clone());
                Box::pin(async move {
                    metrics_store::metric_by_name_conn(conn, &project_id, &name).await
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        refuse_revision_on_sql(
            &input.metric,
            metric.as_ref(),
            input.starts.unwrap_or(Starts::Live),
        )?;
    }
    Ok(())
}

pub async fn apply(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    project_key: &str,
    number: i32,
    edits: Vec<CriterionEdit>,
    dry_run: bool,
) -> Result<Vec<String>, String> {
    let db = orch.db.for_project(project_key).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project_key).await?;
    let label = format!("{}/{number}", cairn_uri::canonical_project(project_key));
    let issue = load_issue(&db, &project_id, number)
        .await
        .map_err(|why| format!("{label}: {why}"))?;
    if is_resolved(&issue.status) {
        return Err(resolved_refusal(&label, &issue.status, issue.resolved_at));
    }
    if dry_run {
        return Ok(edits
            .iter()
            .map(|edit| match edit {
                CriterionEdit::Withdraw { metric } => {
                    format!("Would withdraw the criterion on {metric}")
                }
                CriterionEdit::Upsert(input) => {
                    format!("Would file a criterion on {}", input.metric)
                }
            })
            .collect());
    }
    let recipient = recipient_for(&db, &issue).await;
    let filer = filer_of(orch, request).await;
    let now = now_ms();
    let issue_id = issue.id.clone();
    let lines = db
        .write(move |conn| {
            let (edits, filer, recipient, issue_id, project_id, label) = (
                edits.clone(),
                filer.clone(),
                recipient.clone(),
                issue_id.clone(),
                project_id.clone(),
                label.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status, COALESCE(merged_at, closed_at, done_at) FROM issues WHERE id = ?1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                let (status, resolved_at) = match rows.next().await? {
                    Some(row) => (row.text(0)?, row.opt_i64(1)?),
                    None => return Ok(Err(format!("{label} no longer exists"))),
                };
                drop(rows);
                if is_resolved(&status) {
                    return Ok(Err(resolved_refusal(&label, &status, resolved_at)));
                }
                // WHY: The refusal path commits; validate all edits before applying any.
                for write in [false, true] {
                    let mut lines = Vec::new();
                    for edit in &edits {
                        let line = match apply_one_conn(
                            conn, &project_id, &issue_id, &label, edit, &filer, recipient.as_deref(), now, write,
                        )
                        .await?
                        {
                            Ok(line) => line,
                            Err(refusal) => return Ok(Err(refusal)),
                        };
                        lines.push(line);
                    }
                    if write {
                        return Ok(Ok(lines));
                    }
                }
                unreachable!("the second pass returns")
            })
        })
        .await
        .map_err(|error| error.to_string())??;
    crate::orchestrator::wakes::metrics::wake_scheduler();
    announce(orch, &issue.project_id);
    Ok(lines)
}

#[allow(clippy::too_many_arguments)]
async fn apply_one_conn(
    conn: &TrackedConnection,
    project_id: &str,
    issue_id: &str,
    label: &str,
    edit: &CriterionEdit,
    filer: &Filer,
    recipient: Option<&str>,
    now: i64,
    write: bool,
) -> DbResult<Result<String, String>> {
    let name = edit.metric();
    let existing = store::issue_metric_conn(conn, issue_id, name).await?;
    let metric = metrics_store::metric_by_name_conn(conn, project_id, name).await?;
    match edit {
        CriterionEdit::Withdraw { metric } => {
            let Some(existing) = existing.filter(|c| c.state.is_editable()) else {
                return Ok(Err(format!(
                    "{label} has no open criterion on {metric} to withdraw"
                )));
            };
            if write {
                store::withdraw_conn(conn, existing.id, "withdrawn before merge", now).await?;
            }
            Ok(Ok(format!("Withdrew the criterion on {metric}; its row is kept")))
        }
        CriterionEdit::Upsert(input) => match existing {
            Some(criterion) if !criterion.state.is_editable() => Ok(Err(format!(
                "{label}'s criterion on {name} is {} ({}), and is kept as the record; a criterion is filed once per metric",
                criterion.state.as_str(),
                criterion.reason.as_deref().unwrap_or("no reason recorded")
            ))),
            Some(mut criterion) => {
                let before = criterion.spec;
                let spec = &mut criterion.spec;
                spec.comparison = input.comparison.unwrap_or(spec.comparison);
                spec.threshold = input.threshold.unwrap_or(spec.threshold);
                spec.within_seconds = input.within_seconds.unwrap_or(spec.within_seconds);
                spec.starts = input.starts.unwrap_or(spec.starts);
                if let Some(min_n) = input.min_n {
                    spec.min_n = min_n;
                }
                if let Some(confidence) = input.confidence {
                    spec.confidence = confidence;
                }
                if let Err(refusal) = refuse_revision_on_sql(name, metric.as_ref(), criterion.spec.starts) {
                    return Ok(Err(refusal));
                }
                if criterion.spec == before {
                    return Ok(Ok(format!("The criterion on {name} is unchanged")));
                }
                if criterion.spec.within_seconds != before.within_seconds
                    || criterion.spec.min_n != before.min_n
                {
                    let (state, baseline, reason) =
                        baseline_at_conn(conn, name, metric.as_ref(), &criterion.spec, now).await?;
                    criterion.state = state;
                    criterion.baseline = baseline;
                    criterion.reason = reason;
                }
                criterion.metric_id = metric.as_ref().map(|metric| metric.id);
                if write {
                    store::save_edit_conn(conn, &criterion, now).await?;
                }
                Ok(Ok(format!(
                    "Updated the criterion: {}; {}",
                    describe_prediction(name, &criterion.spec),
                    baseline_phrase(&criterion)
                )))
            }
            None => {
                let (Some(comparison), Some(threshold), Some(within_seconds)) =
                    (input.comparison, input.threshold, input.within_seconds)
                else {
                    return Ok(Err(format!("the criterion on {name}: {REQUIRED_ON_NEW}")));
                };
                let spec = CriterionSpec {
                    comparison,
                    threshold,
                    within_seconds,
                    starts: input.starts.unwrap_or(Starts::Live),
                    min_n: input.min_n.flatten(),
                    confidence: input.confidence.flatten(),
                };
                if let Err(refusal) = refuse_revision_on_sql(name, metric.as_ref(), spec.starts) {
                    return Ok(Err(refusal));
                }
                let (state, baseline, reason) =
                    baseline_at_conn(conn, name, metric.as_ref(), &spec, now).await?;
                let new = NewCriterion {
                    project_id: project_id.to_string(),
                    issue_id: issue_id.to_string(),
                    metric_name: name.to_string(),
                    metric_id: metric.as_ref().map(|metric| metric.id),
                    recipient_thread_id: recipient.map(str::to_string),
                    created_by: filer.created_by.clone(),
                    filed_recipe: filer.recipe.clone(),
                    filed_model: filer.model.clone(),
                    filed_effort: filer.effort.clone(),
                    spec,
                    state,
                    reason,
                    baseline,
                };
                if !write {
                    return Ok(Ok(String::new()));
                }
                let id = store::insert_conn(conn, &new, now).await?;
                let criterion = store::criterion_conn(conn, id)
                    .await?
                    .expect("the criterion was just inserted");
                Ok(Ok(format!(
                    "Filed the criterion: {}; {}",
                    describe_prediction(name, &spec),
                    baseline_phrase(&criterion)
                )))
            }
        },
    }
}

fn announce(orch: &Orchestrator, project_id: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "issue_criteria", "action": "update", "projectId": project_id}),
    );
}

fn is_evidence(reading: &Reading, min_n: Option<i64>) -> bool {
    reading.status == ReadingStatus::Ok
        && reading.value.is_some()
        && reading.n.is_none_or(|n| n >= min_n.unwrap_or(1).max(1))
}

pub(crate) async fn on_reading_conn(
    conn: &TrackedConnection,
    metric: &Metric,
    reading: &Reading,
    now: i64,
) -> DbResult<Vec<Nudge>> {
    let mut nudges = Vec::new();
    for criterion in store::waiting_conn(conn, &metric.project_id, &metric.name).await? {
        match criterion.state {
            CriterionState::PendingBaseline
            | CriterionState::AwaitingStart
            | CriterionState::Judging
                if criterion.baseline.is_none() && criterion.spec.starts != Starts::Revision =>
            {
                if !is_evidence(reading, criterion.spec.min_n) {
                    continue;
                }
                let at = reading.at_ms;
                let from = at - criterion.spec.within_seconds * 1_000;
                let window =
                    metrics_store::window_conn(conn, metric.id, from, at + 1, criterion.spec.min_n)
                        .await?;
                store::capture_baseline_conn(
                    conn,
                    criterion.id,
                    metric.id,
                    &Baseline::of(&window, from, at + 1, now),
                )
                .await?;
            }
            CriterionState::AwaitingStart
                if criterion.freeze.as_ref().and_then(|f| f.start_kind)
                    == Some(StartKind::Revision)
                    && reading.revision.is_some() =>
            {
                nudges.extend(judge_revision_conn(conn, &criterion, metric, now, false).await?);
            }
            _ => {}
        }
    }
    Ok(nudges)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAtRead {
    pub kind: Option<LiveAt>,
    pub raw: Option<String>,
}

impl Default for LiveAtRead {
    fn default() -> Self {
        Self {
            kind: Some(LiveAt::Merge),
            raw: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum BootStart {
    Contains {
        booted_at_ms: i64,
    },
    NotContained,
    Unstamped,
    #[default]
    NoBoot,
    Unanswered(String),
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct StartInputs {
    pub base_commit: Option<String>,
    pub live_at: LiveAtRead,
    pub boot: BootStart,
}

pub trait StartSource: Send + Sync + 'static {
    fn read(
        &self,
        project_id: String,
        merge_commit: Option<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<StartInputs, String>>;
}

pub struct StoreStartSource {
    orch: Orchestrator,
}

impl StoreStartSource {
    pub fn new(orch: &Orchestrator) -> Self {
        Self { orch: orch.clone() }
    }
}

impl StartSource for StoreStartSource {
    fn read(
        &self,
        project_id: String,
        merge_commit: Option<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<StartInputs, String>> {
        let orch = self.orch.clone();
        Box::pin(async move {
            let db = orch.db.local.clone();
            let (project_key, repo_path) = db
                .query_opt(
                    "SELECT key, repo_path FROM projects WHERE id = ?1",
                    (project_id.clone(),),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("project {project_id} not found"))?;
            let config = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
                &db,
                &orch.config_dir,
                &project_id,
            )
            .await;
            let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
            let store_dir =
                cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
            let merge = merge_commit.clone();
            let config_dir = orch.config_dir.clone();
            let (base_commit, live_at) = tokio::task::spawn_blocking(move || {
                let base_commit = merge.as_deref().and_then(|merge| {
                    cairn_core_base::jj::revset_commit_checked(
                        &jj,
                        &store_dir,
                        &format!("first_ancestors({merge}, 2) ~ {merge}"),
                    )
                    .ok()
                    .flatten()
                });
                let live_at = match &config {
                    Ok(config) if base_commit.is_none() && merge.is_none() => {
                        let read = config
                            .live_config(&config_dir)
                            .and_then(|live| live.settings())
                            .map(|settings| settings.live_at);
                        live_at_from_declaration(read, "the effective project configuration")
                    }
                    Ok(config)
                        if base_commit.is_none()
                            && !matches!(config.has_origin(&config_dir), Ok(false)) =>
                    {
                        live_at_from_declaration(
                            Err("the merge parent could not be resolved".into()),
                            "the merge parent",
                        )
                    }
                    Ok(config) => live_at_at(
                        &config.source(),
                        &cairn_core_base::tree_readers::JjStoreTree {
                            jj: &jj,
                            store: &store_dir,
                        },
                        base_commit.as_deref(),
                    ),
                    Err(error) => LiveAtRead {
                        kind: None,
                        raw: Some(format!(
                            "the project's config source could not be selected: {error}"
                        )),
                    },
                };
                (base_commit, live_at)
            })
            .await
            .map_err(|error| format!("the store read stopped: {error}"))?;
            let boot = match (&merge_commit, live_at.kind) {
                (Some(merge), Some(LiveAt::RunnerBoot)) => {
                    boot_start(
                        crate::orchestrator::wakes::current_boot(),
                        &StoreContainment::new(&orch),
                        &project_key,
                        merge,
                    )
                    .await
                }
                _ => BootStart::NoBoot,
            };
            Ok(StartInputs {
                base_commit,
                live_at,
                boot,
            })
        })
    }
}

pub const START_READ_BOUND: std::time::Duration = std::time::Duration::from_secs(30);
pub const START_RETRY_MS: i64 = 60_000;

static RESOLVER_IN_FLIGHT: AtomicBool = AtomicBool::new(false);
static START_RETRY_AT_MS: AtomicI64 = AtomicI64::new(0);

struct ResolverSlot;

impl Drop for ResolverSlot {
    fn drop(&mut self) {
        RESOLVER_IN_FLIGHT.store(false, Ordering::Release);
        crate::orchestrator::wakes::metrics::wake_scheduler();
    }
}

#[doc(hidden)]
pub fn resolver_in_flight() -> bool {
    RESOLVER_IN_FLIGHT.load(Ordering::Acquire)
}

pub fn kick_start_resolution(
    orch: &Orchestrator,
    source: Arc<dyn StartSource>,
    bound: std::time::Duration,
    now: i64,
) -> bool {
    if START_RETRY_AT_MS.load(Ordering::Acquire) > now {
        return false;
    }
    if RESOLVER_IN_FLIGHT.swap(true, Ordering::AcqRel) {
        return false;
    }
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let _slot = ResolverSlot;
        if let Err(error) = resolve_pending_starts(&orch, &*source, bound).await {
            log::warn!("pending criterion starts were not resolved: {error}");
        }
    });
    true
}

pub async fn resolve_pending_starts(
    orch: &Orchestrator,
    source: &dyn StartSource,
    bound: std::time::Duration,
) -> Result<usize, String> {
    let mut resolved = 0;
    let mut answers: std::collections::HashMap<
        (String, Option<String>),
        Result<StartInputs, String>,
    > = Default::default();
    for db in orch.db.all_dbs().await {
        let pending = db
            .read(|conn| Box::pin(async move { store::pending_start_conn(conn).await }))
            .await
            .map_err(|error| error.to_string())?;
        for criterion in pending {
            let merge = criterion
                .freeze
                .as_ref()
                .and_then(|freeze| freeze.merge_commit.clone());
            let key = (criterion.project_id.clone(), merge.clone());
            if !answers.contains_key(&key) {
                let mut read = source.read(criterion.project_id.clone(), merge.clone());
                let answer = match tokio::time::timeout(bound, &mut read).await {
                    Ok(answer) => answer,
                    Err(_) => {
                        let why = format!(
                            "the store did not answer within {}s",
                            bound.as_secs().max(1)
                        );
                        note_unresolved(&db, criterion.id, &why).await;
                        read.await
                    }
                };
                answers.insert(key.clone(), answer);
            }
            let id = criterion.id;
            match answers[&key].clone() {
                Ok(inputs) => {
                    let now = now_ms();
                    let nudges = db
                        .write(move |conn| {
                            let inputs = inputs.clone();
                            Box::pin(async move { apply_start_conn(conn, id, &inputs, now).await })
                        })
                        .await
                        .map_err(|error| error.to_string())?;
                    resolved += 1;
                    nudge_all(orch, nudges);
                }
                Err(why) => note_unresolved(&db, id, &why).await,
            }
        }
    }
    if resolved > 0 {
        crate::execution::gates::sweep::notify_gate_evidence_changed();
    }
    Ok(resolved)
}

async fn note_unresolved(db: &LocalDb, id: i64, why: &str) {
    START_RETRY_AT_MS.store(now_ms() + START_RETRY_MS, Ordering::Release);
    let reason = format!("start not yet resolved: {why}; asked again in a minute");
    if let Err(error) = db
        .write(move |conn| {
            let reason = reason.clone();
            Box::pin(async move { store::set_waiting_reason_conn(conn, id, &reason).await })
        })
        .await
    {
        log::warn!("criterion {id}: could not record why its start is unresolved: {error}");
    }
}

pub fn live_at_at(
    config: &crate::config::project_source::ProjectConfigSource<'_>,
    reader: &dyn crate::config::project_source::TreeReader,
    rev: Option<&str>,
) -> LiveAtRead {
    use crate::config::project_source::{resolve, Revision};
    let at = rev.map(short).unwrap_or("the live config").to_string();
    let revision = match rev {
        Some(commit) => Revision::At { commit, reader },
        None => Revision::Live,
    };
    let unreadable = |reason: String| LiveAtRead {
        kind: None,
        raw: Some(format!("config unreadable at {at}: {reason}")),
    };
    let text = match resolve(config, revision) {
        Ok(resolved) => match resolved.bytes.map(String::from_utf8).transpose() {
            Ok(text) => text,
            Err(error) => return unreadable(error.to_string()),
        },
        Err(error) => return unreadable(error.to_string()),
    };
    let Some(text) = text else {
        return LiveAtRead::default();
    };
    live_at_from_declaration(
        crate::config::project_settings::parse_project_settings(&text)
            .map(|(settings, _)| settings.live_at),
        &at,
    )
}

fn live_at_from_declaration(declaration: Result<Option<String>, String>, at: &str) -> LiveAtRead {
    match declaration {
        Ok(declared) => match LiveAt::parse(declared.as_deref()) {
            Ok(kind) => LiveAtRead {
                kind: Some(kind),
                raw: declared,
            },
            Err(value) => LiveAtRead {
                kind: None,
                raw: Some(format!(
                    "`liveAt` is `{value}`, which this build does not know"
                )),
            },
        },
        Err(error) => LiveAtRead {
            kind: None,
            raw: Some(format!("config unreadable at {at}: {error}")),
        },
    }
}

pub async fn boot_start(
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
    project_key: &str,
    merge_commit: &str,
) -> BootStart {
    let Some(boot) = boot else {
        return BootStart::NoBoot;
    };
    match boot_containment(boot, containment, project_key, merge_commit).await {
        BootContainment::Contains { .. } => BootStart::Contains {
            booted_at_ms: boot.booted_at * 1_000,
        },
        BootContainment::NotContained { .. } => BootStart::NotContained,
        BootContainment::Unstamped => BootStart::Unstamped,
        BootContainment::Unanswered(error) => BootStart::Unanswered(error),
    }
}

fn waiting_on_boot(boot: &BootStart, merge_commit: &str) -> String {
    match boot {
        BootStart::Unstamped => unstamped_build_wait(),
        BootStart::Unanswered(error) => format!(
            "the store could not say whether the running build contains {} ({error}); asked again at the next boot",
            short(merge_commit)
        ),
        _ => format!("waiting for a build containing {} to boot", short(merge_commit)),
    }
}

fn judged_window(metric: Option<&Metric>, start: i64, within_seconds: i64) -> (i64, i64) {
    let cadence_ms = metric
        .filter(|metric| metric.source == SourceKind::Sql)
        .and_then(|metric| metric.cadence_seconds)
        .unwrap_or(0)
        * 1_000;
    (
        start + cadence_ms,
        start + within_seconds * 1_000 + cadence_ms,
    )
}

fn deadline_for(metric: Option<&Metric>, start: i64, within_seconds: i64) -> i64 {
    judged_window(metric, start, within_seconds).1 + JUDGE_GRACE_MS
}

async fn merging_execution_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<(Option<String>, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT NULLIF(e.recipe_id, 'declarative'), (SELECT j.model FROM jobs j WHERE j.execution_id = e.id \
             AND j.parent_job_id IS NULL AND j.model IS NOT NULL ORDER BY j.created_at, j.id LIMIT 1) \
             FROM executions e WHERE e.issue_id = ?1 ORDER BY e.started_at DESC, e.id DESC LIMIT 1",
            params![issue_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => (row.opt_text(0)?, row.opt_text(1)?),
        None => (None, None),
    })
}

async fn merged_commit_conn(conn: &TrackedConnection, issue_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT merged_commit FROM merge_requests WHERE issue_id = ?1 AND status = 'merged' \
             AND merged_commit IS NOT NULL ORDER BY COALESCE(merged_at, updated_at) DESC LIMIT 1",
            params![issue_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    })
}

pub const START_PENDING: &str =
    "start not yet resolved: Cairn reads the merge's base commit and liveAt after the merge";

pub(crate) async fn freeze_for_resolution_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    resolution: Resolution,
    now: i64,
) -> DbResult<Vec<Nudge>> {
    match resolution {
        Resolution::Closed => {
            store::drop_unanswered_conn(conn, issue_id, "issue closed without merging", now)
                .await?;
            return Ok(Vec::new());
        }
        Resolution::Done => {
            store::drop_unanswered_conn(conn, issue_id, "resolved done without a merge", now)
                .await?;
            return Ok(Vec::new());
        }
        Resolution::Merged => {}
    }
    let criteria: Vec<Criterion> = store::issue_criteria_conn(conn, issue_id)
        .await?
        .into_iter()
        .filter(|criterion| criterion.state.is_editable())
        .collect();
    if criteria.is_empty() {
        return Ok(Vec::new());
    }
    let (recipe, model) = merging_execution_conn(conn, issue_id).await?;
    let merge_commit = merged_commit_conn(conn, issue_id).await?;
    let mut nudges = Vec::new();
    for criterion in criteria {
        let metric =
            metrics_store::metric_by_name_conn(conn, &criterion.project_id, &criterion.metric_name)
                .await?;
        let Some(metric) = metric else {
            let reason = format!(
                "metric {} was never defined before merge",
                criterion.metric_name
            );
            store::drop_conn(conn, criterion.id, &reason, now).await?;
            if let Some(dropped) = store::criterion_conn(conn, criterion.id).await? {
                nudges.extend(deliver_conn(conn, &dropped).await?);
            }
            continue;
        };
        let baseline = if criterion.baseline.is_none()
            && criterion.spec.starts != Starts::Revision
            && metric.validation != metrics_store::Validation::Pending
        {
            let from = now - criterion.spec.within_seconds * 1_000;
            let window =
                metrics_store::window_conn(conn, metric.id, from, now, criterion.spec.min_n)
                    .await?;
            Some(Baseline::of(&window, from, now, now))
        } else {
            None
        };
        let within = criterion.spec.within_seconds;
        let mut frozen = Frozen {
            freeze: Freeze {
                frozen_at_ms: now,
                merge_commit: merge_commit.clone(),
                base_commit: None,
                live_at_raw: None,
                start_kind: None,
                recipe: recipe.clone(),
                model: model.clone(),
            },
            state: CriterionState::AwaitingStart,
            reason: Some(START_PENDING.to_string()),
            metric_id: Some(metric.id),
            baseline,
            start_at_ms: None,
            deadline_at_ms: Some(now + START_BOUND_MS),
            metric_generation: None,
        };
        let mut insufficient = None;
        match (criterion.spec.starts, merge_commit.as_deref()) {
            (Starts::Merge, _) => {
                frozen.freeze.start_kind = Some(StartKind::Merge);
                frozen.state = CriterionState::Judging;
                frozen.reason = None;
                frozen.start_at_ms = Some(now);
                frozen.deadline_at_ms = Some(deadline_for(Some(&metric), now, within));
                frozen.metric_generation = Some(metric.generation);
            }
            (Starts::Revision, None) => {
                frozen.freeze.start_kind = Some(StartKind::Revision);
                frozen.reason = None;
                insufficient = Some("merged without a commit, so no reading can name it");
            }
            _ => {}
        }
        if !store::freeze_conn(conn, criterion.id, &frozen).await? {
            continue;
        }
        if let Some(reason) = insufficient {
            let verdict = Verdict {
                state: CriterionState::Insufficient,
                judged: None,
                reason: Some(reason.to_string()),
                baseline: None,
                at_ms: now,
            };
            nudges.extend(record_verdict_conn(conn, criterion.id, &verdict).await?);
        }
    }
    Ok(nudges)
}

pub(crate) async fn apply_start_conn(
    conn: &TrackedConnection,
    id: i64,
    inputs: &StartInputs,
    now: i64,
) -> DbResult<Vec<Nudge>> {
    let Some(criterion) = store::criterion_conn(conn, id).await? else {
        return Ok(Vec::new());
    };
    let Some(freeze) = criterion.freeze.clone() else {
        return Ok(Vec::new());
    };
    if criterion.state != CriterionState::AwaitingStart
        || freeze.start_kind.is_some()
        || freeze.live_at_raw.is_some()
    {
        return Ok(Vec::new());
    }
    let metric = match criterion.metric_id {
        Some(metric_id) => metrics_store::metric_by_id_conn(conn, metric_id).await?,
        None => None,
    };
    let frozen_at = freeze.frozen_at_ms;
    let within = criterion.spec.within_seconds;
    let mut resolved = store::ResolvedStart {
        base_commit: inputs.base_commit.clone(),
        live_at_raw: None,
        start_kind: None,
        state: CriterionState::AwaitingStart,
        reason: None,
        start_at_ms: None,
        deadline_at_ms: None,
        metric_generation: None,
    };
    let judging = |resolved: &mut store::ResolvedStart, kind: StartKind, start: i64| {
        resolved.start_kind = Some(kind);
        resolved.state = CriterionState::Judging;
        resolved.start_at_ms = Some(start);
        resolved.deadline_at_ms = Some(deadline_for(metric.as_ref(), start, within));
        resolved.metric_generation = metric.as_ref().map(|metric| metric.generation);
    };
    let kind = match criterion.spec.starts {
        Starts::Merge => Ok(StartKind::Merge),
        Starts::Revision => Ok(StartKind::Revision),
        Starts::Live => match inputs.live_at.kind {
            Some(LiveAt::Merge) => Ok(StartKind::Merge),
            Some(LiveAt::RunnerBoot) => Ok(StartKind::RunnerBoot),
            None => Err(inputs
                .live_at
                .raw
                .clone()
                .unwrap_or_else(|| "`liveAt` could not be read".to_string())),
        },
    };
    if criterion.spec.starts == Starts::Live {
        resolved.live_at_raw = inputs.live_at.raw.clone();
    }
    let mut judge_revision = false;
    match (kind, freeze.merge_commit.as_deref()) {
        (Err(why), _) => {
            resolved.reason = Some(format!("the clock did not start: {why}"));
            resolved.live_at_raw = Some(why);
        }
        (Ok(StartKind::Merge), _) => judging(&mut resolved, StartKind::Merge, frozen_at),
        (Ok(StartKind::RunnerBoot), None) => {
            judging(&mut resolved, StartKind::Merge, frozen_at);
            resolved.reason = Some(
                "merged without a recorded commit, so no boot can be shown to contain it; its clock started at merge"
                    .to_string(),
            );
        }
        (Ok(StartKind::RunnerBoot), Some(merge)) => match &inputs.boot {
            BootStart::Contains { booted_at_ms } => judging(
                &mut resolved,
                StartKind::RunnerBoot,
                (*booted_at_ms).max(frozen_at),
            ),
            other => {
                resolved.start_kind = Some(StartKind::RunnerBoot);
                resolved.reason = Some(waiting_on_boot(other, merge));
            }
        },
        (Ok(StartKind::Revision), _) => {
            resolved.start_kind = Some(StartKind::Revision);
            resolved.reason =
                Some("waiting for readings at the merge and base commits".to_string());
            resolved.deadline_at_ms = Some(frozen_at + within * 1_000);
            judge_revision = true;
        }
    }
    if !store::resolve_start_conn(conn, id, &resolved, now).await? {
        return Ok(Vec::new());
    }
    match (judge_revision, metric) {
        (true, Some(metric)) => match store::criterion_conn(conn, id).await? {
            Some(criterion) => judge_revision_conn(conn, &criterion, &metric, now, false).await,
            None => Ok(Vec::new()),
        },
        _ => Ok(Vec::new()),
    }
}

pub async fn start_awaiting_boot(
    orch: &Orchestrator,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<usize, String> {
    let Some(boot) = boot else {
        return Ok(0);
    };
    let mut started = 0;
    for db in orch.db.all_dbs().await {
        let waiting = db
            .read(|conn| Box::pin(async move { store::awaiting_boot_conn(conn).await }))
            .await
            .map_err(|error| error.to_string())?;
        for criterion in waiting {
            let Some(merge) = criterion
                .freeze
                .as_ref()
                .and_then(|freeze| freeze.merge_commit.clone())
            else {
                continue;
            };
            let project_id = criterion.project_id.clone();
            let project_key = db
                .query_opt_text("SELECT key FROM projects WHERE id = ?1", (project_id,))
                .await
                .map_err(|error| error.to_string())?
                .unwrap_or_default();
            let start = boot_start(Some(boot), containment, &project_key, &merge).await;
            let id = criterion.id;
            let now = now_ms();
            let moved = db
                .write(move |conn| {
                    let (start, merge) = (start.clone(), merge.clone());
                    Box::pin(async move {
                        let Some(criterion) = store::criterion_conn(conn, id).await? else {
                            return Ok(false);
                        };
                        match start {
                            BootStart::Contains { booted_at_ms } => {
                                let frozen_at = criterion
                                    .freeze
                                    .as_ref()
                                    .map_or(booted_at_ms, |freeze| freeze.frozen_at_ms);
                                let start = booted_at_ms.max(frozen_at);
                                let metric = match criterion.metric_id {
                                    Some(metric_id) => {
                                        metrics_store::metric_by_id_conn(conn, metric_id).await?
                                    }
                                    None => None,
                                };
                                store::start_conn(
                                    conn,
                                    id,
                                    start,
                                    deadline_for(
                                        metric.as_ref(),
                                        start,
                                        criterion.spec.within_seconds,
                                    ),
                                    metric.map(|metric| metric.generation),
                                    now,
                                )
                                .await
                            }
                            other => {
                                store::set_waiting_reason_conn(
                                    conn,
                                    id,
                                    &waiting_on_boot(&other, &merge),
                                )
                                .await?;
                                Ok(false)
                            }
                        }
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            started += usize::from(moved);
        }
    }
    if started > 0 {
        crate::orchestrator::wakes::metrics::wake_scheduler();
    }
    Ok(started)
}

pub async fn start_awaiting_boot_at_boot(orch: &Orchestrator) {
    match start_awaiting_boot(
        orch,
        crate::orchestrator::wakes::current_boot(),
        &StoreContainment::new(orch),
    )
    .await
    {
        Ok(0) => {}
        Ok(started) => log::info!("success criteria started this boot: {started}"),
        Err(error) => log::warn!("success criteria waiting on a boot were not asked: {error}"),
    }
}

async fn any_pending_start(orch: &Orchestrator) -> bool {
    let sql = format!(
        "SELECT 1 FROM issue_criteria {} LIMIT 1",
        store::PENDING_START
    );
    for db in orch.db.all_dbs().await {
        match db.query_opt_i64(sql.clone(), ()).await {
            Ok(Some(_)) => return true,
            Ok(None) => {}
            Err(error) => log::error!("Failed to look for pending criterion starts: {error}"),
        }
    }
    false
}

pub async fn next_criterion_due(orch: &Orchestrator, now: i64) -> Option<i64> {
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        match db.query_opt_i64(store::NEXT_DUE, ()).await {
            Ok(Some(due)) => soonest = Some(soonest.map_or(due, |at| at.min(due))),
            Ok(None) => {}
            Err(error) => log::error!("Failed to load the next criterion due: {error}"),
        }
    }
    if !resolver_in_flight() && any_pending_start(orch).await {
        let at = START_RETRY_AT_MS.load(Ordering::Acquire).max(now);
        soonest = Some(soonest.map_or(at, |due| due.min(at)));
    }
    soonest
}

pub async fn fire_due_criteria(orch: &Orchestrator, now: i64) -> bool {
    fire_due_criteria_with(
        orch,
        now,
        Arc::new(StoreStartSource::new(orch)),
        START_READ_BOUND,
    )
    .await
}

#[doc(hidden)]
pub async fn fire_due_criteria_with(
    orch: &Orchestrator,
    now: i64,
    source: Arc<dyn StartSource>,
    bound: std::time::Duration,
) -> bool {
    if any_pending_start(orch).await {
        kick_start_resolution(orch, source, bound, now);
    }
    let mut ok = true;
    let mut answered = false;
    for db in orch.db.all_dbs().await {
        let due = match db
            .read(move |conn| Box::pin(async move { store::due_conn(conn, now).await }))
            .await
        {
            Ok(due) => due,
            Err(error) => {
                log::error!("Failed to load due criteria: {error}");
                ok = false;
                continue;
            }
        };
        for criterion in due {
            let id = criterion.id;
            match db
                .write(move |conn| Box::pin(async move { judge_due_conn(conn, id, now).await }))
                .await
            {
                Ok(nudges) => {
                    answered = true;
                    nudge_all(orch, nudges);
                }
                Err(error) => {
                    log::error!("criterion {id} was due but not judged: {error}");
                    ok = false;
                }
            }
        }
    }
    if answered {
        crate::execution::gates::sweep::notify_gate_evidence_changed();
    }
    ok
}

#[doc(hidden)]
pub async fn judge_due_conn(conn: &TrackedConnection, id: i64, now: i64) -> DbResult<Vec<Nudge>> {
    let Some(criterion) = store::criterion_conn(conn, id).await? else {
        return Ok(Vec::new());
    };
    if criterion
        .deadline_at_ms
        .is_none_or(|deadline| deadline > now)
    {
        return Ok(Vec::new());
    }
    let metric = match criterion.metric_id {
        Some(metric_id) => metrics_store::metric_by_id_conn(conn, metric_id).await?,
        None => {
            metrics_store::metric_by_name_conn(conn, &criterion.project_id, &criterion.metric_name)
                .await?
        }
    };
    let verdict = match criterion.state {
        CriterionState::AwaitingStart => {
            let kind = criterion
                .freeze
                .as_ref()
                .and_then(|freeze| freeze.start_kind);
            if let (Some(StartKind::Revision), Some(metric)) = (kind, metric.as_ref()) {
                return judge_revision_conn(conn, &criterion, metric, now, true).await;
            }
            Verdict {
                state: CriterionState::Insufficient,
                judged: None,
                reason: Some(start_never_came(&criterion)),
                baseline: None,
                at_ms: now,
            }
        }
        CriterionState::Judging => {
            judge_window_conn(conn, &criterion, metric.as_ref(), now).await?
        }
        _ => return Ok(Vec::new()),
    };
    record_verdict_conn(conn, criterion.id, &verdict).await
}

fn start_never_came(criterion: &Criterion) -> String {
    let waited = criterion.reason.clone().unwrap_or_default();
    let kind = criterion
        .freeze
        .as_ref()
        .and_then(|freeze| freeze.start_kind);
    let merge = criterion
        .freeze
        .as_ref()
        .and_then(|freeze| freeze.merge_commit.as_deref())
        .map(short)
        .unwrap_or("the merge")
        .to_string();
    match kind {
        Some(StartKind::RunnerBoot) if waited.starts_with(UNSTAMPED_BUILD_CAUSE) => format!(
            "{UNSTAMPED_BUILD_CAUSE}, so for 30 days Cairn could not tell whether any build contained {merge}; a stamped boot comes from {STAMPED_BOOT_SOURCE}"
        ),
        Some(StartKind::RunnerBoot) => {
            format!("no build containing {merge} booted within 30 days of the merge")
        }
        Some(StartKind::Revision) => format!(
            "no readings at both {merge} and its base commit arrived within {}",
            describe_within(criterion.spec.within_seconds)
        ),
        _ if !waited.is_empty() => waited,
        _ => "its clock never started".to_string(),
    }
}

fn metric_status_note(metric: &Metric) -> &'static str {
    match metric.status {
        MetricStatus::Active => "",
        MetricStatus::Retired => " (the metric is retired)",
        MetricStatus::OwnerUnavailable => " (the metric's owner is unavailable, so it is not read)",
    }
}

async fn judge_window_conn(
    conn: &TrackedConnection,
    criterion: &Criterion,
    metric: Option<&Metric>,
    now: i64,
) -> DbResult<Verdict> {
    let insufficient = |reason: String, judged: Option<WindowAggregate>| Verdict {
        state: CriterionState::Insufficient,
        judged,
        reason: Some(reason),
        baseline: None,
        at_ms: now,
    };
    let Some(metric) = metric else {
        return Ok(insufficient(
            format!("metric {} no longer exists", criterion.metric_name),
            None,
        ));
    };
    let start = criterion.start_at_ms.unwrap_or(now);
    let (from, to) = judged_window(Some(metric), start, criterion.spec.within_seconds);
    let window =
        metrics_store::window_conn(conn, metric.id, from, to, criterion.spec.min_n).await?;
    let generations = [
        window.min_generation,
        window.max_generation,
        criterion.metric_generation,
        criterion.metric_generation.map(|_| metric.generation),
    ];
    let low = generations.iter().flatten().min();
    let high = generations.iter().flatten().max();
    if let (Some(low), Some(high)) = (low, high) {
        if low != high {
            return Ok(insufficient(
                format!("metric definition changed during the window, generation {low} to {high}"),
                Some(window),
            ));
        }
    }
    let Some(mean) = window.mean.filter(|_| window.evidence > 0) else {
        let failed = if window.failed > 0 {
            format!(" ({} failed)", window.failed)
        } else {
            String::new()
        };
        return Ok(insufficient(
            format!(
                "no evidence readings in the window{failed}{}",
                metric_status_note(metric)
            ),
            Some(window),
        ));
    };
    if let (SourceKind::Sql, Some(cadence)) = (metric.source, metric.cadence_seconds) {
        let expected = (criterion.spec.within_seconds / cadence.max(1)).max(1);
        if window.evidence * 2 < expected {
            return Ok(insufficient(
                format!(
                    "readings failed or were missing: {} of {expected} expected ({} failed){}",
                    window.evidence,
                    window.failed,
                    metric_status_note(metric)
                ),
                Some(window),
            ));
        }
    }
    Ok(Verdict {
        state: if criterion
            .spec
            .comparison
            .holds(mean, criterion.spec.threshold)
        {
            CriterionState::Met
        } else {
            CriterionState::Missed
        },
        judged: Some(window),
        reason: None,
        baseline: None,
        at_ms: now,
    })
}

async fn judge_revision_conn(
    conn: &TrackedConnection,
    criterion: &Criterion,
    metric: &Metric,
    now: i64,
    final_pass: bool,
) -> DbResult<Vec<Nudge>> {
    let freeze = criterion.freeze.clone().unwrap_or_default();
    let (Some(merge), Some(base)) = (
        freeze.merge_commit.as_deref(),
        freeze.base_commit.as_deref(),
    ) else {
        if !final_pass {
            return Ok(Vec::new());
        }
        let verdict = Verdict {
            state: CriterionState::Insufficient,
            judged: None,
            reason: Some(
                "the merge's base commit is not known, so there is nothing to compare against"
                    .to_string(),
            ),
            baseline: None,
            at_ms: now,
        };
        return record_verdict_conn(conn, criterion.id, &verdict).await;
    };
    let at_merge =
        metrics_store::at_revision_conn(conn, metric.id, merge, criterion.spec.min_n).await?;
    let at_base =
        metrics_store::at_revision_conn(conn, metric.id, base, criterion.spec.min_n).await?;
    let ready = at_merge.evidence > 0 && at_base.evidence > 0;
    if !ready {
        if !final_pass {
            return Ok(Vec::new());
        }
        let verdict = Verdict {
            state: CriterionState::Insufficient,
            judged: Some(at_merge),
            reason: Some(start_never_came(criterion)),
            baseline: None,
            at_ms: now,
        };
        return record_verdict_conn(conn, criterion.id, &verdict).await;
    }
    let baseline = Some(Baseline {
        from_ms: now,
        to_ms: now,
        value: at_base.mean,
        readings: at_base.evidence,
        failed: at_base.failed,
        at_ms: now,
    });
    let verdict = if at_merge.min_generation != at_merge.max_generation {
        Verdict {
            state: CriterionState::Insufficient,
            judged: Some(at_merge),
            reason: Some(format!(
                "metric definition changed between the readings at {}, generation {} to {}",
                short(merge),
                at_merge.min_generation.unwrap_or_default(),
                at_merge.max_generation.unwrap_or_default()
            )),
            baseline,
            at_ms: now,
        }
    } else {
        let mean = at_merge.mean.unwrap_or_default();
        Verdict {
            state: if criterion
                .spec
                .comparison
                .holds(mean, criterion.spec.threshold)
            {
                CriterionState::Met
            } else {
                CriterionState::Missed
            },
            judged: Some(at_merge),
            reason: None,
            baseline,
            at_ms: now,
        }
    };
    record_verdict_conn(conn, criterion.id, &verdict).await
}

async fn record_verdict_conn(
    conn: &TrackedConnection,
    id: i64,
    verdict: &Verdict,
) -> DbResult<Vec<Nudge>> {
    if !store::verdict_conn(conn, id, verdict).await? {
        return Ok(Vec::new());
    }
    match store::criterion_conn(conn, id).await? {
        Some(criterion) => deliver_conn(conn, &criterion).await,
        None => Ok(Vec::new()),
    }
}

pub fn verdict_message(criterion: &Criterion, label: &str, uri: &str) -> String {
    let spec = &criterion.spec;
    let relation = format!(
        "{} {}",
        spec.comparison.as_str(),
        format_value(spec.threshold)
    );
    let revision = criterion
        .freeze
        .as_ref()
        .and_then(|freeze| freeze.start_kind)
        == Some(StartKind::Revision);
    let baseline = match criterion
        .baseline
        .as_ref()
        .and_then(|baseline| baseline.value)
    {
        Some(value) if revision => format!("baseline {} at the base commit", format_value(value)),
        Some(value) => format!("baseline {}", format_value(value)),
        None => "no baseline readings".to_string(),
    };
    let span = if revision {
        format!(
            "at {}",
            criterion
                .freeze
                .as_ref()
                .and_then(|freeze| freeze.merge_commit.as_deref())
                .map(short)
                .unwrap_or("the merge")
        )
    } else {
        format!(
            "over {} from {}",
            within_words(spec.within_seconds),
            criterion.start_at_ms.map(date_of).unwrap_or_default()
        )
    };
    let readings = criterion.judged_readings.unwrap_or(0);
    let value = criterion.judged_value.map(format_value).unwrap_or_default();
    match criterion.state {
        CriterionState::Met => format!(
            "{label} criterion met: {} averaged {value} {span} ({}), {relation}; {baseline}. {uri}",
            criterion.metric_name,
            plural(readings, "reading")
        ),
        CriterionState::Missed => format!(
            "{label} criterion missed: {} averaged {value} {span} ({}), not {relation}; {baseline}. {uri}",
            criterion.metric_name,
            plural(readings, "reading")
        ),
        CriterionState::Insufficient => format!(
            "{label} criterion answered not enough data: {} {relation} within {}: {}; {baseline}. {uri}",
            criterion.metric_name,
            describe_within(spec.within_seconds),
            criterion.reason.as_deref().unwrap_or("no evidence")
        ),
        _ => format!(
            "{label} criterion dropped: {}, so {} {relation} cannot be judged. {uri}",
            criterion.reason.as_deref().unwrap_or("it was dropped"),
            criterion.metric_name
        ),
    }
}

async fn deliver_conn(conn: &TrackedConnection, criterion: &Criterion) -> DbResult<Vec<Nudge>> {
    let Some(thread_id) = criterion.recipient_thread_id.as_deref() else {
        return Ok(Vec::new());
    };
    let mut rows = conn
        .query(
            "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id \
             WHERE i.id = ?1",
            params![criterion.issue_id.as_str()],
        )
        .await?;
    let Some((key, number)) = (match rows.next().await? {
        Some(row) => Some((row.text(0)?, row.i64(1)? as i32)),
        None => None,
    }) else {
        return Ok(Vec::new());
    };
    drop(rows);
    let label = format!("{}/{number}", cairn_uri::canonical_project(&key));
    let uri = cairn_uri::build_issue_uri(&key, number);
    let content = verdict_message(criterion, &label, &uri);
    let wake = criterion.state != CriterionState::Met;
    let nudge = deliver_to_thread_conn(
        conn,
        thread_id,
        &content,
        wake,
        &format!("criterion:{}:{}", criterion.id, criterion.state.as_str()),
    )
    .await?;
    Ok(nudge.into_iter().collect())
}

fn render_one(criterion: &Criterion) -> String {
    let spec = &criterion.spec;
    let mut head = format!("- {}", describe_prediction(&criterion.metric_name, spec));
    if let (Starts::Live, Some(kind)) = (
        spec.starts,
        criterion
            .freeze
            .as_ref()
            .and_then(|freeze| freeze.start_kind),
    ) {
        head.push_str(match kind {
            StartKind::RunnerBoot => " (runner boot)",
            StartKind::Merge => " (merge)",
            StartKind::Revision => " (revision)",
        });
    }
    if let Some(min_n) = spec.min_n {
        head.push_str(&format!(", min_n {min_n}"));
    }
    if let Some(confidence) = spec.confidence {
        head.push_str(&format!(", confidence {}", format_value(confidence)));
    }
    let mut parts = Vec::new();
    if criterion.state != CriterionState::Dropped || criterion.baseline.is_some() {
        parts.push(baseline_phrase(criterion));
    }
    let judged = |state: &str| {
        let failed = criterion
            .judged_failed
            .filter(|failed| *failed > 0)
            .map(|failed| format!(", {failed} failed"))
            .unwrap_or_default();
        format!(
            "{state}: {} ({}{failed}), judged {}",
            criterion.judged_value.map(format_value).unwrap_or_default(),
            plural(criterion.judged_readings.unwrap_or(0), "reading"),
            criterion.verdict_at_ms.map(date_of).unwrap_or_default()
        )
    };
    match criterion.state {
        CriterionState::PendingBaseline => parts.push("open until merge".to_string()),
        CriterionState::Open => parts.push("open until merge".to_string()),
        CriterionState::AwaitingStart => parts.push(format!(
            "waiting: {}",
            criterion.reason.as_deref().unwrap_or("for its start")
        )),
        CriterionState::Judging => parts.push(format!(
            "judging from {}, answered by {}",
            criterion.start_at_ms.map(date_of).unwrap_or_default(),
            criterion.deadline_at_ms.map(date_of).unwrap_or_default()
        )),
        CriterionState::Met => parts.push(judged("met")),
        CriterionState::Missed => parts.push(judged("missed")),
        CriterionState::Insufficient => parts.push(format!(
            "not enough data: {}, judged {}",
            criterion.reason.as_deref().unwrap_or("no evidence"),
            criterion.verdict_at_ms.map(date_of).unwrap_or_default()
        )),
        CriterionState::Dropped => parts.push(format!(
            "dropped: {}",
            criterion.reason.as_deref().unwrap_or("no reason recorded")
        )),
        CriterionState::Withdrawn => parts.push(format!(
            "withdrawn: {}",
            criterion.reason.as_deref().unwrap_or("no reason recorded")
        )),
    }
    if criterion.moved_since_filing() {
        parts.push(format!(
            "first filed: {} {} within {}",
            criterion.first_comparison.as_str(),
            format_value(criterion.first_threshold),
            describe_within(criterion.first_within_seconds)
        ));
    }
    format!("{head}\n  {}", parts.join(" · "))
}

pub async fn render_section_conn(conn: &TrackedConnection, issue_id: &str) -> DbResult<String> {
    let criteria = store::issue_criteria_for_display_conn(conn, issue_id).await?;
    if criteria.is_empty() {
        return Ok(String::new());
    }
    let mut out = String::from("## Success criteria\n\n");
    for criterion in &criteria {
        out.push_str(&render_one(criterion));
        out.push('\n');
    }
    out.push('\n');
    Ok(out)
}

pub(crate) async fn judging_on_metric_conn(
    conn: &TrackedConnection,
    project_id: &str,
    metric_name: &str,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM issue_criteria WHERE state IN ('awaiting_start','judging') \
             AND deadline_at_ms IS NOT NULL AND project_id = ?1 AND metric_name = ?2",
            params![project_id, metric_name],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.i64(0)?,
        None => 0,
    })
}
