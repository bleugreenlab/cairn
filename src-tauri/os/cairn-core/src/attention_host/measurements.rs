use super::{CoreAttentionHost, CoreRecipients};
use crate::models::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_attention::runtime::BoxFuture;
use cairn_attention::wakes::measurement_host::{MeasurementHost, MeasurementRuntime, ReadingHost};
use cairn_attention::wakes::measures::{MeasureResult, MergePatch, APP_DB_SOURCE};
use cairn_attention::wakes::rebuild::{BuildChange, Containment};
use cairn_common::protocol::CallbackRequest;
use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use cairn_db::storage::metrics::{Metric, Reading};
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection, TypedRows};
use cairn_db::turso::params;
use cairn_domain::commit_refusal::CommitRefusal;
use std::sync::Arc;

const RESULT_TOKEN_BUDGET: u32 = 4_000;

pub fn measurements(orch: &Orchestrator) -> MeasurementRuntime {
    MeasurementRuntime::new(
        orch.db.local.clone(),
        Arc::new(CoreAttentionHost(orch.clone())),
    )
}

impl ReadingHost for CoreRecipients {
    fn insert_system_push_once<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        job_id: &'a str,
        run_id: Option<&'a str>,
        content: &'a str,
        urgency: DeliveryUrgency,
        key: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        Box::pin(async move {
            let (_, _, inserted) = crate::messages::delivery::insert_system_direct_push_once_conn(
                conn, job_id, run_id, content, urgency, key,
            )
            .await?;
            Ok(inserted)
        })
    }
    fn reading_recorded<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        metric: &'a Metric,
        reading: &'a Reading,
        now: i64,
    ) -> BoxFuture<'a, DbResult<Vec<(String, DeliveryUrgency)>>> {
        Box::pin(crate::issues::criteria::on_reading_conn(
            conn, metric, reading, now,
        ))
    }
}

impl ReadingHost for CoreAttentionHost {
    fn insert_system_push_once<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        job_id: &'a str,
        run_id: Option<&'a str>,
        content: &'a str,
        urgency: DeliveryUrgency,
        key: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        CoreRecipients.insert_system_push_once(conn, job_id, run_id, content, urgency, key)
    }
    fn reading_recorded<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        metric: &'a Metric,
        reading: &'a Reading,
        now: i64,
    ) -> BoxFuture<'a, DbResult<Vec<(String, DeliveryUrgency)>>> {
        CoreRecipients.reading_recorded(conn, metric, reading, now)
    }
}

impl MeasurementHost for CoreAttentionHost {
    fn all_databases<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>> {
        Box::pin(self.0.db.all_dbs())
    }
    fn project_id<'a>(
        &'a self,
        db: &'a LocalDb,
        project_key: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(cairn_core_base::run_context::project_id_by_key(
            db,
            project_key,
        ))
    }
    fn thread_id<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        home: &'a cairn_uri::ThreadHome,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(cairn_core_base::threads::address::thread_id_in_project(
            db, project_id, home,
        ))
    }
    fn containment<'a>(&'a self) -> Box<dyn Containment + 'a> {
        Box::new(StoreContainment::new(&self.0))
    }
    fn merge_patches<'a>(&'a self) -> Box<dyn MergePatch + 'a> {
        Box::new(StoreMergePatch::new(&self.0))
    }
    fn validate_statement(&self, source: &str, statement: &str) -> Result<(), String> {
        if source != APP_DB_SOURCE {
            return cairn_core_base::resource_support::search_sql::validate(statement);
        }
        cairn_core_base::resource_support::sql_policy::validate_read_only_sql(statement)
    }
    fn read_measure<'a>(
        &'a self,
        request: &'a CallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, MeasureResult> {
        Box::pin(run_measure_read(&self.0, request, uri))
    }
    fn read_metric_rows<'a>(
        &'a self,
        request: &'a CallbackRequest,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<TypedRows, String>> {
        Box::pin(read_metric_rows(&self.0, request, sql))
    }
    fn comment_on_issue<'a>(
        &'a self,
        request: &'a CallbackRequest,
        project: &'a str,
        number: i32,
        content: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            crate::issues::comments::append_issue_comment(
                &self.0, request, project, number, content,
            )
            .await
            .map(drop)
        })
    }
    fn emit_db_change(&self, change: serde_json::Value) {
        let _ = self.0.services.emitter.emit("db-change", change);
    }
    fn notify_fact_log(&self) {
        self.0.fact_log.notify.notify_one();
    }
    fn announce_build_change<'a>(
        &'a self,
        change: &'a BuildChange,
        project_id: &'a str,
        project_key: &'a str,
    ) -> BoxFuture<'a, Result<Option<i64>, String>> {
        Box::pin(crate::orchestrator::build_change::announce_project(
            &self.0,
            change,
            project_id,
            project_key,
        ))
    }
}

pub struct StoreContainment {
    orch: Orchestrator,
}

impl StoreContainment {
    pub fn new(orch: &Orchestrator) -> Self {
        Self { orch: orch.clone() }
    }
}

impl Containment for StoreContainment {
    fn contains<'a>(
        &'a self,
        project: &'a str,
        target_commit: &'a str,
        boot_commit: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            let db = self.orch.db.for_project(project).await;
            let project_id = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
            let store =
                crate::runs::branch::resolve_for_project_read(&self.orch, &project_id, "main")
                    .await?
                    .repository_path;
            cairn_vcs::history::contains(&store, target_commit, boot_commit)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn resolve_commit<'a>(
        &'a self,
        project: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<String, CommitRefusal>> {
        Box::pin(async move {
            let db = self.orch.db.for_project(project).await;
            let project_id = cairn_core_base::run_context::project_id_by_key(&db, project)
                .await
                .map_err(CommitRefusal::Unresolvable)?;
            crate::runs::branch::resolve_project_commit(&self.orch, &project_id, revision).await
        })
    }
}

pub struct StoreMergePatch<'a> {
    orch: &'a Orchestrator,
}

impl<'a> StoreMergePatch<'a> {
    pub fn new(orch: &'a Orchestrator) -> Self {
        Self { orch }
    }
}

impl MergePatch for StoreMergePatch<'_> {
    fn open_patch<'a>(
        &'a self,
        project: &'a str,
        number: i32,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            let db = self.orch.db.for_project(project).await;
            let project_key = project.to_owned();
            let (repo, branch, base) = db.read(move |conn| {
                let project = project_key.clone();
                Box::pin(async move {
                    let mut rows = conn.query(
                        "SELECT p.repo_path, j.branch, COALESCE(j.base_branch, p.default_branch, 'main')
                         FROM jobs j JOIN executions e ON e.id = j.execution_id
                           JOIN issues i ON i.id = j.issue_id JOIN projects p ON p.id = i.project_id
                         WHERE lower(p.key) = lower(?1) AND i.number = ?2
                           AND j.branch IS NOT NULL AND j.parent_job_id IS NULL
                           AND COALESCE(e.lifecycle, '') <> 'superseded'
                         ORDER BY e.seq DESC, j.updated_at DESC, j.id LIMIT 1",
                        params![project, i64::from(number)],
                    ).await?;
                    rows.next().await?.map(|row| Ok((row.text(0)?, row.text(1)?, row.text(2)?))).transpose()
                })
            }).await.map_err(|error| error.to_string())?
              .ok_or_else(|| "the open issue has no recorded branch".to_string())?;
            let repo = std::path::PathBuf::from(repo);
            let range = cairn_core_base::diff::live_branch_range(
                "",
                &self.orch.config_dir,
                &repo,
                &branch,
                &base,
            )
            .await?;
            tokio::task::spawn_blocking(move || {
                let store = cairn_codec::objects::ObjectStore::new(&repo, None)?;
                cairn_codec::diff::render_range_patch(&store, &range.base, &range.tip, &|_| true)
                    .map(|range| range.patch)
            })
            .await
            .map_err(|error| format!("rendering the branch's diff failed: {error}"))?
        })
    }

    fn patch<'a>(
        &'a self,
        project: &'a str,
        commit: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            let db = self.orch.db.for_project(project).await;
            let project_id = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
            let objects =
                crate::runs::branch::resolve_for_project_read(self.orch, &project_id, "main")
                    .await?
                    .object_repository_path;
            let commit = commit.to_string();
            tokio::task::spawn_blocking(move || {
                let store = cairn_codec::objects::ObjectStore::new(&objects, None)?;
                cairn_codec::diff::render_commit_diff(&store, &commit)
            })
            .await
            .map_err(|error| format!("rendering the merge's diff failed: {error}"))?
        })
    }
}

async fn run_measure_read(
    orch: &Orchestrator,
    request: &CallbackRequest,
    uri: &str,
) -> MeasureResult {
    let rendered = orch.resources().produce_resource(orch, request, uri).await;
    if rendered.failed || rendered.natural_unit != NaturalUnit::Record {
        return MeasureResult {
            failed: true,
            text: rendered.content.trim().to_string(),
        };
    }
    let mut meta = SegmentMeta::new(
        uri,
        SegmentKind::Resource,
        rendered.natural_unit,
        rendered.body_format,
    );
    meta.total_units = rendered.total_units;
    meta.shown_units = rendered.shown_units.unwrap_or(0);
    meta.offset = rendered.offset.unwrap_or(0).max(0) as usize;
    meta.limit = rendered.limit;
    meta.unit_noun = rendered.unit_noun.map(str::to_string);
    meta.record_prelude_lines = rendered.record_prelude_lines;
    meta.more_records = rendered.more_records;
    meta.unit_ends = rendered.unit_ends;
    let text = cairn_core_base::storage::render::render_segment(
        ReadSegment::text(rendered.content, meta),
        RESULT_TOKEN_BUDGET,
        &crate::token_meters::O200K_TOKEN_METER,
    )
    .text;
    MeasureResult {
        failed: false,
        text: text.trim_end().to_string(),
    }
}

async fn read_metric_rows(
    orch: &Orchestrator,
    request: &CallbackRequest,
    sql: &str,
) -> Result<TypedRows, String> {
    let statement = sql.trim().trim_end_matches(';').trim().to_string();
    cairn_core_base::resource_support::sql_policy::refuse_retired_rulings(&statement)?;
    cairn_core_base::resource_support::sql_policy::validate_read_only_sql(&statement)?;
    let params = [cairn_common::query::QueryParam {
        key: "sql".to_string(),
        value: statement.clone(),
    }];
    let read = orch
        .resources()
        .agent_sql_read(orch, request, &params)
        .await;
    cairn_core_base::resource_support::sql_values::read_typed_rows(
        &orch.db.local,
        read,
        &statement,
        1,
    )
    .await
    .map_err(|error| match error {
        DbError::ReadBoundExceeded { bound, elapsed, .. } => format!(
            "the query was cut after {elapsed:.1?}: cairn://db reads are bounded at {bound:?}"
        ),
        DbError::ReadInterruptedForMaintenance {
            elapsed,
            attempts,
            still_closed_after,
            ..
        } => cairn_core_base::resource_support::sql_values::maintenance_interruption(
            elapsed,
            attempts,
            still_closed_after,
        ),
        other => format!("SQL query failed: {other}"),
    })
}
