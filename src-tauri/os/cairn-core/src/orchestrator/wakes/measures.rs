use super::rebuild::{
    boot_containment, current_boot, issue_merge_commit, unstamped_build_wait, BootContainment,
    Containment, RunnerBoot, StoreContainment, STAMPED_BOOT_SOURCE, UNSTAMPED_BUILD_CAUSE,
};
use crate::callback::types::McpCallbackRequest;
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_common::adjustment::edit_distance;
use cairn_common::query::QueryParam;
use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use cairn_core_base::storage::{AdHocRead, DbError, LocalDb, RowExt};
use cairn_core_base::threads::db_schema::{quote_identifier, CATALOG_TABLE_PREDICATE};
use cairn_db::turso::params;
use cairn_uri::CairnResource;
use futures_util::future::BoxFuture;

pub const MAX_MEASURE_DELAY_SECS: i64 = 180 * 24 * 60 * 60;

pub const APP_DB_SOURCE: &str = "cairn://db";

const PREPARE_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

const RESULT_TOKEN_BUDGET: u32 = 4_000;

const DUE_PAGE: i64 = 32;

const SOURCE_EXPECTED: &str = "measure source must be cairn://db (the application database), \
     cairn:@/search (this project's search corpus) or cairn://search (every project's)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeMeasure {
    pub id: String,
    pub home_id: String,
    pub due_at: i64,
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
    pub state: String,
    pub outcome: Option<String>,
    pub fired_at: Option<i64>,
    pub created_by: String,
    pub created_at: i64,
    pub validation: MeasureValidation,
    pub validation_error: Option<String>,
    pub live_target: Option<String>,
    pub live_project: Option<String>,
    pub live_delay_secs: Option<i64>,
    pub live_at: Option<i64>,
    pub live_cancel_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureValidation {
    Validated,
    Pending,
    Failed,
}

impl MeasureValidation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Validated => "validated",
            Self::Pending => "pending",
            Self::Failed => "failed",
        }
    }

    fn parse(raw: &str) -> Result<Self, DbError> {
        match raw {
            "validated" => Ok(Self::Validated),
            "pending" => Ok(Self::Pending),
            "failed" => Ok(Self::Failed),
            other => Err(DbError::Internal(format!(
                "unknown wake measure validation '{other}'"
            ))),
        }
    }
}

impl WakeMeasure {
    pub fn read_uri(&self) -> String {
        measure_read_uri(&self.source, &self.sql)
    }
}

pub fn measure_read_uri(source: &str, sql: &str) -> String {
    format!(
        "{source}?{}",
        cairn_common::query::encode_query_params(&[QueryParam {
            key: "sql".to_string(),
            value: sql.to_string(),
        }])
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSpec {
    pub due_at: i64,
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
    pub validation: MeasureValidation,
}

pub fn parse_due(at: Option<&str>, after: Option<&str>, now: i64) -> Result<i64, String> {
    let due = match (at, after) {
        (Some(_), Some(_)) => return Err("give the measure at or in, not both".to_string()),
        (None, None) => {
            return Err(
                "payload.measure needs at (RFC 3339, e.g. 2026-12-18T17:00:00-08:00) or in \
                 (e.g. \"14d\")"
                    .to_string(),
            )
        }
        (Some(at), None) => chrono::DateTime::parse_from_rfc3339(at.trim())
            .map_err(|error| {
                format!(
                    "invalid measure at \"{at}\": {error}; write RFC 3339 with an offset, e.g. \
                     2026-12-18T17:00:00-08:00"
                )
            })?
            .timestamp(),
        (None, Some(after)) => {
            let ms = cairn_core_base::duration::parse_duration_ms(after.trim())
                .map_err(|error| format!("invalid measure in \"{after}\": {error}"))?;
            if ms == 0 {
                return Err("measure in must be longer than zero".to_string());
            }
            let secs = i64::try_from(ms.div_ceil(1_000))
                .map_err(|_| "measure in is too large".to_string())?;
            now.saturating_add(secs)
        }
    };
    if due <= now {
        return Err(format!(
            "measure at {} is not in the future",
            crate::clock::stamp(due).unwrap_or_else(|| due.to_string())
        ));
    }
    if due - now > MAX_MEASURE_DELAY_SECS {
        return Err("a measurement may be filed at most 180 days ahead".to_string());
    }
    Ok(due)
}

pub fn canonical_source(raw: &str, project: &str) -> Result<String, String> {
    let raw = raw.trim();
    let resource = match raw.strip_prefix("cairn:@/") {
        Some("search") => CairnResource::ProjectSearch {
            project: project.to_string(),
        },
        Some(_) => return Err(format!("{SOURCE_EXPECTED} (got \"{raw}\")")),
        None => cairn_uri::classify_uri(raw)
            .map_err(|_| format!("{SOURCE_EXPECTED} (got \"{raw}\")"))?,
    };
    match resource {
        CairnResource::Db => Ok(APP_DB_SOURCE.to_string()),
        CairnResource::ProjectSearch { .. } | CairnResource::WorkspaceSearch => {
            Ok(resource.to_uri())
        }
        _ => Err(format!("{SOURCE_EXPECTED} (got \"{raw}\")")),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSqlError {
    pub message: String,
    pub missing: Option<MissingSchema>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaKind {
    Table,
    Column,
}

impl SchemaKind {
    fn noun(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Column => "column",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingSchema {
    pub kind: SchemaKind,
    pub name: String,
}

impl MissingSchema {
    pub fn bare(&self) -> &str {
        self.name.rsplit('.').next().unwrap_or(&self.name)
    }

    fn qualifier(&self) -> Option<&str> {
        self.name.rsplit_once('.').map(|(qualifier, _)| qualifier)
    }
}

impl std::fmt::Display for MeasureSqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

fn missing_schema(error: &str) -> Option<MissingSchema> {
    [
        ("no such column: ", SchemaKind::Column),
        ("no such table: ", SchemaKind::Table),
    ]
    .into_iter()
    .find_map(|(marker, kind)| {
        let at = error.find(marker)? + marker.len();
        let name: String = error[at..]
            .chars()
            .take_while(|c| !c.is_whitespace() && !matches!(c, ',' | ';' | ')'))
            .collect();
        let name = name.trim_matches(|c| matches!(c, '"' | '\'' | '`'));
        (!name.is_empty()).then(|| MissingSchema {
            kind,
            name: name.to_string(),
        })
    })
}

pub async fn validate_measure_sql(
    orch: &Orchestrator,
    source: &str,
    sql: &str,
) -> Result<(), MeasureSqlError> {
    let refused = |message: String| MeasureSqlError {
        message,
        missing: None,
    };
    let statement = sql.trim().trim_end_matches(';').trim().to_string();
    if source != APP_DB_SOURCE {
        return crate::resource_support::search_sql::validate(&statement).map_err(refused);
    }
    crate::resource_support::sql_policy::validate_read_only_sql(&statement).map_err(refused)?;
    orch.db
        .local
        .read_ad_hoc(
            AdHocRead {
                bound: PREPARE_BOUND,
                on_behalf_of: None,
            },
            move |conn| {
                let statement = statement.clone();
                Box::pin(async move {
                    conn.prepare(&statement).await?;
                    Ok(())
                })
            },
        )
        .await
        .map(|read| read.value)
        .map_err(|error| {
            let message = format!("SQL does not prepare against cairn://db: {error}");
            MeasureSqlError {
                missing: missing_schema(&message),
                message,
            }
        })
}

pub fn issue_label(issue_uri: &str) -> String {
    match cairn_uri::classify_uri(issue_uri) {
        Ok(CairnResource::Issue { project, number }) => {
            format!("{}/{number}", cairn_uri::canonical_project(&project))
        }
        _ => issue_uri.to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IssueDeployment {
    Deployed,
    Open {
        project: String,
        number: i32,
    },
    Closed(String),
    Undeployed {
        project: String,
        merge: String,
        unstamped: bool,
    },
    Unknown(String),
}

pub async fn issue_deployment(
    orch: &Orchestrator,
    issue_uri: &str,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<IssueDeployment, String> {
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(issue_uri) else {
        return Err(format!("{issue_uri} is not an issue URI"));
    };
    let project = cairn_uri::canonical_project(&project);
    let label = format!("{project}/{number}");
    let Some(merge) = issue_merge_commit(orch, &project, number).await? else {
        let status = orch
            .db
            .for_project(&project)
            .await
            .query_opt_text(
                "SELECT i.status FROM issues i JOIN projects p ON p.id = i.project_id
             WHERE lower(p.key) = lower(?1) AND i.number = ?2",
                params![project.as_str(), i64::from(number)],
            )
            .await
            .map_err(|error| format!("could not read {label}: {error}"))?;
        return Ok(match status.as_deref() {
            Some("closed" | "done" | "superseded") => {
                IssueDeployment::Closed(format!("{label} was resolved without merging"))
            }
            None | Some("merged") => {
                IssueDeployment::Unknown(format!("{label} has no recorded merge"))
            }
            Some(_) => IssueDeployment::Open { project, number },
        });
    };
    let Some(boot) = boot else {
        return Ok(IssueDeployment::Unknown(
            "this host recorded no runner boot to compare against".to_string(),
        ));
    };
    Ok(
        match boot_containment(boot, containment, &project, &merge).await {
            BootContainment::Contains { .. } => IssueDeployment::Deployed,
            BootContainment::NotContained { .. } => IssueDeployment::Undeployed {
                project,
                merge,
                unstamped: false,
            },
            BootContainment::Unstamped => IssueDeployment::Undeployed {
                project,
                merge,
                unstamped: true,
            },
            BootContainment::Unanswered(error) => IssueDeployment::Unknown(format!(
                "the store could not answer whether the running build contains {label}'s merge ({error})"
            )),
        },
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredValidation {
    pub missing: String,
    pub issue_uri: String,
    pub added_in: String,
    pub build_unstamped: bool,
    pub issue_open: bool,
}

impl DeferredValidation {
    pub fn describe(&self) -> String {
        let label = issue_label(&self.issue_uri);
        if self.issue_open {
            return format!(
                "Its query names `{}`, which the running build lacks and {label}'s branch adds in `{}`; waiting for {label} to merge and reach a build.",
                self.missing, self.added_in
            );
        }
        if self.build_unstamped {
            return format!(
                "Its query names `{}`, which the running build lacks and cannot contain {label}'s merge, which adds it in `{}`; the query is validated at the first stamped boot whose build contains {label}. {}",
                self.missing,
                self.added_in,
                unstamped_build_wait()
            );
        }
        format!(
            "Its query names `{}`, which the running build lacks because it predates {label}'s merge; that merge adds it in `{}`, so the query is validated at the first boot whose build contains {label}.",
            self.missing, self.added_in
        )
    }
}

const DEFER_HINT: &str = "naming in issue the open or merged issue that adds it lets the measure be accepted while the running build predates that merge, validated at the first boot whose build contains it";

pub trait MergePatch: Send + Sync {
    fn open_patch<'a>(
        &'a self,
        project: &'a str,
        number: i32,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            Err(format!(
                "{project}/{number} has not merged and has no available branch diff"
            ))
        })
    }

    fn patch<'a>(
        &'a self,
        project: &'a str,
        commit: &'a str,
    ) -> BoxFuture<'a, Result<String, String>>;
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

pub async fn validate_measure_filing(
    orch: &Orchestrator,
    source: &str,
    sql: &str,
    issue_uri: Option<&str>,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
    merges: &dyn MergePatch,
) -> Result<Option<DeferredValidation>, String> {
    let error = match validate_measure_sql(orch, source, sql).await {
        Ok(()) => return Ok(None),
        Err(error) => error,
    };
    let refused =
        |detail: String| format!("payload.measure.sql is refused: {}{detail}", error.message);
    let Some(missing) = error.missing.clone() else {
        return Err(refused(String::new()));
    };
    let name = &missing.name;
    let Some(issue) = issue_uri else {
        return Err(refused(format!(
            ". If `{name}` comes from a change that has not yet deployed, {DEFER_HINT}"
        )));
    };
    let label = issue_label(issue);
    let (patch, unstamped, issue_open) = match issue_deployment(orch, issue, boot, containment).await?
    {
        IssueDeployment::Undeployed {
            project,
            merge,
            unstamped,
        } => (merges.patch(&project, &merge).await, unstamped, false),
        IssueDeployment::Open { project, number } => (merges.open_patch(&project, number).await, false, true),
        IssueDeployment::Deployed => {
            return Err(refused(format!(
                ". The running build already contains {label}, so its schema is what the query runs against; if `{name}` comes from another change that has not yet deployed, {DEFER_HINT}"
            )))
        }
        IssueDeployment::Unknown(why) | IssueDeployment::Closed(why) => {
            return Err(refused(format!(
                ". It cannot be accepted pending deployment of {label} because {why}; {DEFER_HINT}"
            )))
        }
    };
    let bare = missing.bare();
    let change = if issue_open {
        "is open, but its branch"
    } else {
        "is merged and not yet deployed, but its merge"
    };
    let patch = patch.map_err(|why| {
        refused(format!(
            ". {label} {change} could not be read from the store to confirm it adds `{bare}` ({why}), so the measure cannot be accepted pending deployment"
        ))
    })?;
    if let Some(added_in) = schema_added_in(&patch, &missing) {
        return Ok(Some(DeferredValidation {
            missing: missing.name.clone(),
            issue_uri: issue.to_string(),
            added_in,
            build_unstamped: unstamped,
            issue_open,
        }));
    }
    let nearest = nearest_existing(orch, sql, &missing).await;
    Err(refused(format!(
        ". {label} {change} does not add `{bare}`: no line its diff adds declares that {noun}, so the query would not prepare on a build containing {label} either.{nearest} The query is not rewritten, since a close name can still be the wrong one; correct it and file again.",
        noun = missing.kind.noun(),
    )))
}

#[doc(hidden)]
pub fn schema_added_in(patch: &str, missing: &MissingSchema) -> Option<String> {
    let name = missing.bare();
    let mut mentioned = None;
    for (path, line) in added_lines(patch) {
        let words = identifiers(line);
        if declares(&words, missing.kind, name) {
            return Some(path.to_string());
        }
        if mentioned.is_none()
            && path.contains("migrations/")
            && words.iter().any(|word| word.eq_ignore_ascii_case(name))
        {
            mentioned = Some(path.to_string());
        }
    }
    mentioned
}

fn added_lines(patch: &str) -> impl Iterator<Item = (&str, &str)> {
    let mut path = "";
    patch.lines().filter_map(move |line| {
        if line.starts_with("diff --git ") {
            path = "";
            return None;
        }
        if let Some(target) = line.strip_prefix("+++ ") {
            path = target.strip_prefix("b/").unwrap_or(target);
            return None;
        }
        let added = line.strip_prefix('+')?;
        (!path.is_empty()).then_some((path, added))
    })
}

fn identifiers(text: &str) -> Vec<&str> {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty())
        .collect()
}

fn declares(words: &[&str], kind: SchemaKind, name: &str) -> bool {
    let is = |at: usize, word: &str| {
        words
            .get(at)
            .is_some_and(|found| found.eq_ignore_ascii_case(word))
    };
    (0..words.len()).any(|at| match kind {
        SchemaKind::Table => {
            (is(at, "table") || is(at, "view")) && (0..at).any(|before| is(before, "create")) && {
                let guarded = is(at + 1, "if") && is(at + 2, "not") && is(at + 3, "exists");
                is(if guarded { at + 4 } else { at + 1 }, name)
            }
        }
        SchemaKind::Column => {
            is(at, "add") && is(if is(at + 1, "column") { at + 2 } else { at + 1 }, name)
        }
    })
}

const NEAREST_SHOWN: usize = 3;

async fn nearest_existing(orch: &Orchestrator, sql: &str, missing: &MissingSchema) -> String {
    match nearest_existing_names(orch, sql, missing).await {
        Ok(sentence) => sentence,
        Err(error) => {
            log::debug!("no schema suggestion for `{}`: {error}", missing.name);
            String::new()
        }
    }
}

async fn nearest_existing_names(
    orch: &Orchestrator,
    sql: &str,
    missing: &MissingSchema,
) -> Result<String, String> {
    let db = &orch.db.local;
    let relations: Vec<String> = db
        .query_all(
            format!(
                "SELECT name FROM sqlite_schema \
                 WHERE ({CATALOG_TABLE_PREDICATE}) OR type = 'view' ORDER BY name"
            ),
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter(|name| !cairn_db::storage::retention::is_thread_namespace(name))
        .collect();
    let wanted = missing.bare();
    let listed = |names: &[&str]| {
        names
            .iter()
            .map(|name| format!("`{name}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    if missing.kind == SchemaKind::Table {
        let near = nearest(
            wanted,
            relations.iter().map(|name| (name.as_str(), name.as_str())),
        );
        return Ok(if near.is_empty() {
            String::new()
        } else {
            format!(" Nearest existing tables: {}.", listed(&near))
        });
    }
    let referenced = referenced_relations(sql, missing.qualifier(), &relations);
    let mut columns: Vec<(String, String)> = Vec::new();
    for table in &referenced {
        let names = db
            .query_all(
                format!("PRAGMA table_info({})", quote_identifier(table)),
                (),
                |row| row.text(1),
            )
            .await
            .map_err(|error| error.to_string())?;
        columns.extend(names.into_iter().map(|column| (table.clone(), column)));
    }
    let labelled: Vec<(String, &str)> = columns
        .iter()
        .map(|(table, column)| (format!("{table}.{column}"), column.as_str()))
        .collect();
    let near = nearest(
        wanted,
        labelled
            .iter()
            .map(|(label, column)| (label.as_str(), *column)),
    );
    if !near.is_empty() {
        return Ok(format!(" Nearest existing columns: {}.", listed(&near)));
    }
    Ok(referenced
        .iter()
        .map(|table| {
            let names: Vec<&str> = columns
                .iter()
                .filter(|(owner, _)| owner == table)
                .map(|(_, column)| column.as_str())
                .collect();
            format!(" `{table}` has columns {}.", names.join(", "))
        })
        .collect())
}

fn referenced_relations(sql: &str, qualifier: Option<&str>, relations: &[String]) -> Vec<String> {
    if let Some(table) = qualifier.and_then(|qualifier| {
        relations
            .iter()
            .find(|relation| relation.eq_ignore_ascii_case(qualifier))
    }) {
        return vec![table.clone()];
    }
    let words = identifiers(sql);
    relations
        .iter()
        .filter(|relation| words.iter().any(|word| word.eq_ignore_ascii_case(relation)))
        .cloned()
        .collect()
}

fn nearest<'a>(wanted: &str, candidates: impl Iterator<Item = (&'a str, &'a str)>) -> Vec<&'a str> {
    let wanted = wanted.to_ascii_lowercase();
    let words: Vec<&str> = wanted.split('_').filter(|word| word.len() >= 3).collect();
    let mut close: Vec<(usize, usize, &'a str)> = candidates
        .filter_map(|(shown, compared)| {
            let compared = compared.to_ascii_lowercase();
            let theirs: Vec<&str> = compared.split('_').collect();
            let shared = words.iter().filter(|word| theirs.contains(word)).count();
            let distance = edit_distance(&wanted, &compared);
            let near = distance <= (wanted.len() / 4).max(2);
            let kin = shared > 0 && shared * 2 >= words.len().max(2);
            (near || kin).then_some((words.len() - shared, distance, shown))
        })
        .collect();
    close.sort();
    close
        .into_iter()
        .take(NEAREST_SHOWN)
        .map(|(_, _, shown)| shown)
        .collect()
}

pub async fn validate_measure_issue(orch: &Orchestrator, raw: &str) -> Result<String, String> {
    let raw = raw.trim();
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(raw) else {
        return Err(format!(
            "measure issue must be an issue URI, cairn://p/<project>/<number> (got \"{raw}\")"
        ));
    };
    let key = cairn_uri::canonical_project(&project);
    let found = orch
        .db
        .for_project(&key)
        .await
        .query_opt_i64(
            "SELECT 1 FROM issues i JOIN projects p ON i.project_id = p.id \
             WHERE p.key = ?1 AND i.number = ?2 LIMIT 1",
            (key.clone(), number),
        )
        .await
        .map_err(|error| format!("could not look up {raw}: {error}"))?;
    match found {
        Some(_) => Ok(cairn_uri::build_issue_uri(&key, number)),
        None => Err(format!("measure issue {raw} does not exist")),
    }
}

const SELECT_MEASURE: &str = "SELECT id, home_id, due_at, source, sql, reason, issue_uri, state, \
     outcome, fired_at, created_by, created_at, validation, validation_error, \
     live_target, live_project, live_delay_secs, live_at, live_cancel_reason FROM wake_measures";

fn measure_from_row(row: &cairn_db::turso::Row) -> Result<WakeMeasure, DbError> {
    Ok(WakeMeasure {
        id: row.text(0)?,
        home_id: row.text(1)?,
        due_at: row.i64(2)?,
        source: row.text(3)?,
        sql: row.text(4)?,
        reason: row.text(5)?,
        issue_uri: row.opt_text(6)?,
        state: row.text(7)?,
        outcome: row.opt_text(8)?,
        fired_at: row.opt_i64(9)?,
        created_by: row.text(10)?,
        created_at: row.i64(11)?,
        validation: MeasureValidation::parse(&row.text(12)?)?,
        validation_error: row.opt_text(13)?,
        live_target: row.opt_text(14)?,
        live_project: row.opt_text(15)?,
        live_delay_secs: row.opt_i64(16)?,
        live_at: row.opt_i64(17)?,
        live_cancel_reason: row.opt_text(18)?,
    })
}

async fn query_measures(
    db: &LocalDb,
    sql: String,
    bind: Vec<cairn_db::turso::Value>,
) -> Result<Vec<WakeMeasure>, String> {
    db.read(move |conn| {
        let sql = sql.clone();
        let bind = bind.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, bind).await?;
            let mut measures = Vec::new();
            while let Some(row) = rows.next().await? {
                measures.push(measure_from_row(&row)?);
            }
            Ok(measures)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_wake_measures(db: &LocalDb, thread_id: &str) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE home_kind = 'thread' AND home_id = ?1 \
             ORDER BY state = 'fired', due_at, id"
        ),
        vec![thread_id.into()],
    )
    .await
}

pub async fn create_wake_measure(
    db: &LocalDb,
    thread_id: &str,
    spec: MeasureSpec,
    created_by: &str,
) -> Result<WakeMeasure, String> {
    insert_wake_measure(db, thread_id, spec, created_by, None).await
}

pub async fn create_live_wake_measure(
    db: &LocalDb,
    thread_id: &str,
    spec: MeasureSpec,
    created_by: &str,
    target: &str,
    project: &str,
    delay_secs: i64,
) -> Result<WakeMeasure, String> {
    if !(0..=MAX_MEASURE_DELAY_SECS).contains(&delay_secs) {
        return Err("A live measurement needs a delay between zero and 180 days".into());
    }
    insert_wake_measure(
        db,
        thread_id,
        spec,
        created_by,
        Some((target, project, delay_secs)),
    )
    .await
}

async fn insert_wake_measure(
    db: &LocalDb,
    thread_id: &str,
    spec: MeasureSpec,
    created_by: &str,
    live: Option<(&str, &str, i64)>,
) -> Result<WakeMeasure, String> {
    if spec.reason.trim().is_empty() {
        return Err("Measure reason cannot be empty".into());
    }
    if !matches!(created_by, "agent" | "user" | "system") {
        return Err("Measure creator must be agent, user, or system".into());
    }
    let measure = WakeMeasure {
        id: uuid::Uuid::new_v4().to_string(),
        home_id: thread_id.to_string(),
        due_at: if live.is_some() { 0 } else { spec.due_at },
        source: spec.source,
        sql: spec.sql.trim().to_string(),
        reason: spec.reason.trim().to_string(),
        issue_uri: spec.issue_uri,
        state: "pending".into(),
        outcome: None,
        fired_at: None,
        created_by: created_by.to_string(),
        created_at: chrono::Utc::now().timestamp(),
        validation: spec.validation,
        validation_error: None,
        live_target: live.map(|(target, _, _)| target.to_owned()),
        live_project: live.map(|(_, project, _)| project.to_owned()),
        live_delay_secs: live.map(|(_, _, delay)| delay),
        live_at: None,
        live_cancel_reason: None,
    };
    let saved = measure.clone();
    db.write(move |conn| {
        let m = saved.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM threads WHERE id = ?1",
                    params![m.home_id.as_str()],
                )
                .await?;
            let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            if status.as_deref() != Some("active") {
                return Err(DbError::Internal(format!(
                    "thread is not active: {}",
                    m.home_id
                )));
            }
            conn.execute(
                "INSERT INTO wake_measures (id, home_kind, home_id, due_at, source, sql, reason, \
                 issue_uri, state, created_by, created_at, updated_at, validation, \
                 live_target, live_project, live_delay_secs) \
                 VALUES (?1, 'thread', ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8, ?9, ?9, ?10, ?11, ?12, ?13)",
                params![
                    m.id.as_str(),
                    m.home_id.as_str(),
                    m.due_at,
                    m.source.as_str(),
                    m.sql.as_str(),
                    m.reason.as_str(),
                    m.issue_uri.as_deref(),
                    m.created_by.as_str(),
                    m.created_at,
                    m.validation.as_str(),
                    m.live_target.as_deref(),
                    m.live_project.as_deref(),
                    m.live_delay_secs
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(measure)
}

pub async fn delete_wake_measure(db: &LocalDb, thread_id: &str, id: &str) -> Result<bool, String> {
    let (thread_id, id) = (thread_id.to_string(), id.to_string());
    db.write(move |conn| {
        let (thread_id, id) = (thread_id.clone(), id.clone());
        Box::pin(async move {
            Ok(conn
                .execute(
                    "DELETE FROM wake_measures \
                     WHERE id = ?1 AND home_kind = 'thread' AND home_id = ?2",
                    params![id.as_str(), thread_id.as_str()],
                )
                .await?
                > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

const PENDING_LIVE: &str = "state = 'pending' AND live_target IS NOT NULL AND live_at IS NULL";
const PENDING_DUE: &str = "state = 'pending' AND (live_target IS NULL OR live_at IS NOT NULL)";

pub async fn pending_live_measures(db: &LocalDb) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!("{SELECT_MEASURE} WHERE {PENDING_LIVE} ORDER BY id"),
        Vec::new(),
    )
    .await
}

pub async fn latch_live_measure(db: &LocalDb, id: &str, live_at: i64) -> Result<bool, String> {
    db.execute(
        format!(
            "UPDATE wake_measures SET live_at = ?1, due_at = ?1 + live_delay_secs, updated_at = ?2 \
             WHERE id = ?3 AND {PENDING_LIVE}"
        ),
        params![live_at, chrono::Utc::now().timestamp(), id],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|error| error.to_string())
}

pub async fn next_measure_due(db: &LocalDb) -> Result<Option<i64>, String> {
    db.query_opt_i64(
        format!("SELECT MIN(due_at) FROM wake_measures WHERE {PENDING_DUE}"),
        (),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn due_measures(db: &LocalDb, now: i64) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE {PENDING_DUE} AND due_at <= ?1 \
             ORDER BY due_at, id LIMIT {DUE_PAGE}"
        ),
        vec![now.into()],
    )
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureFiring {
    Delivered,
    Closed,
    Gone,
    Waiting,
}

enum Recipient {
    Run { job_id: String, run_id: String },
    Waiting,
    Closed,
    Gone,
}

async fn thread_recipient_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> Result<Recipient, DbError> {
    let mut rows = conn
        .query(
            "SELECT status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    if status.as_deref() != Some("active") {
        return Ok(Recipient::Closed);
    }
    let job_id = crate::threads::ensure_thread_session_conn(conn, thread_id, None).await?;
    let mut runs = conn
        .query(
            "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
            params![job_id.as_str()],
        )
        .await?;
    let run_id = runs.next().await?.map(|row| row.text(0)).transpose()?;
    Ok(match run_id {
        Some(run_id) => Recipient::Run { job_id, run_id },
        None => Recipient::Waiting,
    })
}

pub async fn fire_due_measures(orch: &Orchestrator, now: i64) -> Result<bool, String> {
    let mut waiting = false;
    let mut first_error = None;
    for measure in due_measures(&orch.db.local, now).await? {
        match fire_wake_measure(orch, &measure, now).await {
            Ok(MeasureFiring::Waiting) => waiting = true,
            Ok(_) => {}
            Err(error) => {
                log::error!("Failed to fire wake measure '{}': {error}", measure.id);
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(waiting),
    }
}

pub async fn fire_wake_measure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    now: i64,
) -> Result<MeasureFiring, String> {
    if measure.live_target.is_some() && measure.live_at.is_none() {
        return Ok(MeasureFiring::Waiting);
    }
    if measure.validation == MeasureValidation::Pending {
        if let Some(issue) = measure.issue_uri.as_deref() {
            match issue_deployment(orch, issue, None, &StoreContainment::new(orch)).await? {
                IssueDeployment::Open { .. } => return Ok(MeasureFiring::Waiting),
                IssueDeployment::Closed(reason) => {
                    return if report_validation_failure(orch, measure, &reason, true).await? {
                        Ok(MeasureFiring::Closed)
                    } else {
                        Ok(MeasureFiring::Waiting)
                    };
                }
                _ => {}
            }
        }
    }
    let db = orch.db.local.clone();
    let (id, thread_id) = (measure.id.clone(), measure.home_id.clone());
    let recipient = db
        .write(move |conn| {
            let (id, thread_id) = (id.clone(), thread_id.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM wake_measures WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let state = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if state.as_deref() != Some("pending") {
                    return Ok(Recipient::Gone);
                }
                let recipient = thread_recipient_conn(conn, &thread_id).await?;
                if matches!(recipient, Recipient::Closed) {
                    conn.execute(
                        "UPDATE wake_measures SET state = 'fired', outcome = 'closed', \
                         fired_at = ?1, updated_at = ?1 WHERE id = ?2",
                        params![now, id.as_str()],
                    )
                    .await?;
                }
                Ok(recipient)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let (job_id, run_id) = match recipient {
        Recipient::Run { job_id, run_id } => (job_id, run_id),
        Recipient::Waiting => return Ok(MeasureFiring::Waiting),
        Recipient::Closed => return Ok(MeasureFiring::Closed),
        Recipient::Gone => return Ok(MeasureFiring::Gone),
    };

    let request = thread_read_request(&run_id);
    let result = run_measure_read(orch, &request, &measure.read_uri()).await;
    let unstamped = current_boot().is_some_and(|boot| boot.source_commit.is_none());
    let report = render_report(measure, &result, unstamped);
    let mut content = report.clone();
    if let Some(issue) = measure.issue_uri.as_deref() {
        let note = match comment_on_issue(orch, &request, issue, &report).await {
            Ok(()) => format!("Recorded as a comment on {issue}."),
            Err(error) => format!("Recording this on {issue} failed: {error}"),
        };
        content.push_str("\n\n");
        content.push_str(&note);
    }

    let outcome = if result.failed { "error" } else { "rows" };
    let (id, push_job, push_run) = (measure.id.clone(), job_id.clone(), run_id);
    let delivered = db
        .write(move |conn| {
            let (id, job_id, run_id, content) = (
                id.clone(),
                push_job.clone(),
                push_run.clone(),
                content.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM wake_measures WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let state = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if state.as_deref() != Some("pending") {
                    return Ok(false);
                }
                let push_key = format!("measure:{id}");
                cairn_attention::direct::insert_system_direct_push_with_key_conn(
                    conn,
                    &job_id,
                    &run_id,
                    &content,
                    DeliveryUrgency::Steer,
                    Some(&push_key),
                )
                .await?;
                conn.execute(
                    "UPDATE wake_measures SET state = 'fired', outcome = ?1, fired_at = ?2, \
                     updated_at = ?2 WHERE id = ?3",
                    params![outcome, now, id.as_str()],
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if !delivered {
        return Ok(MeasureFiring::Gone);
    }
    if let Err(error) =
        crate::messages::delivery::nudge_job_for_urgency(orch, &job_id, DeliveryUrgency::Steer)
    {
        log::warn!(
            "Wake measure '{}' delivered but not nudged: {error}",
            measure.id
        );
    }
    Ok(MeasureFiring::Delivered)
}

async fn validation_pending_measures(db: &LocalDb) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE state = 'pending' AND validation = 'pending' \
             ORDER BY due_at, id"
        ),
        Vec::new(),
    )
    .await
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MeasureValidationPass {
    pub validated: usize,
    pub failed: usize,
    pub waiting: usize,
}

pub async fn validate_pending_measures(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    containment: &dyn Containment,
) -> Result<MeasureValidationPass, String> {
    settle_pending_measures(orch, Some(boot), containment, None).await
}

#[doc(hidden)]
pub async fn settle_closed_issue(orch: &Orchestrator, issue_uri: &str) -> Result<(), String> {
    let containment = StoreContainment::new(orch);
    let metrics =
        super::metrics::settle_pending_metrics(orch, None, &containment, Some(issue_uri)).await;
    let live = settle_closed_live_measures(orch, issue_uri, &containment).await;
    let measures = settle_pending_measures(orch, None, &containment, Some(issue_uri)).await;
    live?;
    metrics?;
    measures?;
    Ok(())
}

async fn settle_closed_live_measures(
    orch: &Orchestrator,
    issue_uri: &str,
    containment: &dyn Containment,
) -> Result<(), String> {
    let measures = query_measures(
        &orch.db.local,
        format!("{SELECT_MEASURE} WHERE {PENDING_LIVE} AND live_target = ?1 COLLATE NOCASE"),
        vec![issue_uri.into()],
    )
    .await?;
    if !measures.is_empty() {
        if let IssueDeployment::Closed(reason) =
            issue_deployment(orch, issue_uri, None, containment).await?
        {
            for measure in measures {
                cancel_live_measure(orch, &measure, &reason).await?;
            }
        }
    }
    Ok(())
}

async fn settle_pending_measures(
    orch: &Orchestrator,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
    only_issue: Option<&str>,
) -> Result<MeasureValidationPass, String> {
    let mut pass = MeasureValidationPass::default();
    for measure in validation_pending_measures(&orch.db.local).await? {
        let Some(issue) = measure.issue_uri.as_deref() else {
            pass.waiting += 1;
            continue;
        };
        if only_issue.is_some_and(|target| !target.eq_ignore_ascii_case(issue)) {
            continue;
        }
        match issue_deployment(orch, issue, boot, containment).await? {
            IssueDeployment::Deployed => {}
            IssueDeployment::Closed(reason) => {
                if report_validation_failure(orch, &measure, &reason, true).await? {
                    pass.failed += 1;
                } else {
                    pass.waiting += 1;
                }
                continue;
            }
            IssueDeployment::Undeployed { .. } | IssueDeployment::Open { .. } => {
                pass.waiting += 1;
                continue;
            }
            IssueDeployment::Unknown(why) => {
                log::info!("wake measure '{}' stays unvalidated: {why}", measure.id);
                pass.waiting += 1;
                continue;
            }
        }
        match validate_measure_sql(orch, &measure.source, &measure.sql).await {
            Ok(()) => {
                orch.db
                    .local
                    .execute(
                        "UPDATE wake_measures SET validation = 'validated', updated_at = ?1 \
                         WHERE id = ?2 AND validation = 'pending'",
                        params![chrono::Utc::now().timestamp(), measure.id.as_str()],
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                pass.validated += 1;
            }
            Err(error) => {
                if report_validation_failure(orch, &measure, &error.message, false).await? {
                    pass.failed += 1;
                } else {
                    pass.waiting += 1;
                }
            }
        }
    }
    Ok(pass)
}

enum ValidationReport {
    Settled,
    Waiting,
    RecordedClosed,
    Told(String),
}

async fn report_validation_failure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    error: &str,
    cancelled: bool,
) -> Result<bool, String> {
    let report = if cancelled {
        MeasureFailure::ValidationCancelled
    } else {
        MeasureFailure::InvalidSql
    };
    report_measure_failure(orch, measure, error, report).await
}

pub async fn cancel_live_measure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    reason: &str,
) -> Result<bool, String> {
    report_measure_failure(orch, measure, reason, MeasureFailure::LiveCancelled).await
}

#[derive(Clone, Copy)]
enum MeasureFailure {
    InvalidSql,
    ValidationCancelled,
    LiveCancelled,
}

async fn report_measure_failure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    error: &str,
    report: MeasureFailure,
) -> Result<bool, String> {
    let cancelled = !matches!(report, MeasureFailure::InvalidSql);
    let live_cancelled = matches!(report, MeasureFailure::LiveCancelled);
    let content = if live_cancelled {
        format!(
            "Scheduled measurement `{}` ({}) was cancelled: {error}.",
            measure.id, measure.reason
        )
    } else if cancelled {
        format!(
            "Scheduled measurement `{}` was cancelled: {error}.",
            measure.id
        )
    } else {
        render_validation_failure(measure, error)
    };
    let (id, thread_id, error) = (
        measure.id.clone(),
        measure.home_id.clone(),
        error.to_string(),
    );
    let outcome = orch
        .db
        .local
        .write(move |conn| {
            let (id, thread_id, error, content) = (
                id.clone(),
                thread_id.clone(),
                error.clone(),
                content.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM wake_measures WHERE id = ?1 AND state = 'pending'
                         AND CASE WHEN ?2 THEN live_target IS NOT NULL AND live_at IS NULL
                                  ELSE validation = 'pending' END",
                        params![id.as_str(), i64::from(live_cancelled)],
                    )
                    .await?;
                let eligible = rows.next().await?.is_some();
                drop(rows);
                if !eligible {
                    return Ok(ValidationReport::Settled);
                }
                let recipient = thread_recipient_conn(conn, &thread_id).await?;
                if !cancelled && matches!(recipient, Recipient::Waiting) {
                    return Ok(ValidationReport::Waiting);
                }
                conn.execute(
                    "UPDATE wake_measures SET
                     validation = CASE WHEN ?5 THEN validation ELSE 'failed' END,
                     validation_error = CASE WHEN ?5 THEN validation_error ELSE ?1 END,
                     live_cancel_reason = CASE WHEN ?5 THEN ?1 ELSE live_cancel_reason END,
                     updated_at = ?2, state = CASE WHEN ?4 THEN 'fired' ELSE state END,
                     outcome = CASE WHEN ?4 THEN 'closed' ELSE outcome END,
                     fired_at = CASE WHEN ?4 THEN ?2 ELSE fired_at END WHERE id = ?3",
                    params![
                        error.as_str(),
                        chrono::Utc::now().timestamp(),
                        id.as_str(),
                        i64::from(cancelled),
                        i64::from(live_cancelled)
                    ],
                )
                .await?;
                if cancelled && matches!(recipient, Recipient::Waiting) {
                    let job =
                        crate::threads::ensure_thread_session_conn(conn, &thread_id, None).await?;
                    crate::messages::delivery::insert_system_direct_push_once_conn(
                        conn,
                        &job,
                        None,
                        &content,
                        DeliveryUrgency::Steer,
                        &format!("measure-validation:{id}"),
                    )
                    .await?;
                    return Ok(ValidationReport::Settled);
                }
                let Recipient::Run { job_id, run_id } = recipient else {
                    return Ok(ValidationReport::RecordedClosed);
                };
                cairn_attention::direct::insert_system_direct_push_with_key_conn(
                    conn,
                    &job_id,
                    &run_id,
                    &content,
                    DeliveryUrgency::Steer,
                    Some(&format!("measure-validation:{id}")),
                )
                .await?;
                Ok(ValidationReport::Told(job_id))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match outcome {
        ValidationReport::Settled | ValidationReport::RecordedClosed => Ok(true),
        ValidationReport::Waiting => Ok(false),
        ValidationReport::Told(job_id) => {
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                orch,
                &job_id,
                DeliveryUrgency::Steer,
            ) {
                log::warn!(
                    "Wake measure '{}' validation failure delivered but not nudged: {error}",
                    measure.id
                );
            }
            Ok(true)
        }
    }
}

fn render_validation_failure(measure: &WakeMeasure, error: &str) -> String {
    let issue = measure
        .issue_uri
        .as_deref()
        .map(issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    let timing = match (&measure.live_target, measure.live_at) {
        (Some(target), None) => {
            let soak = measure.live_delay_secs.unwrap_or_default();
            format!("It is still waiting for a live build containing {target}, with a {soak}s soak before it runs.")
        }
        _ => {
            let due =
                crate::clock::stamp(measure.due_at).unwrap_or_else(|| measure.due_at.to_string());
            format!("It stays scheduled for {due} and would deliver this error then.")
        }
    };
    format!(
        "Scheduled measurement `{id}` ({reason}) was accepted before {issue} was deployed, and the running build contains {issue} now, but its query still does not prepare:\n```\n{error}\n```\n\nQuery on {source}:\n```sql\n{sql}\n```\n\n{timing} Re-file it corrected and cancel this one with delete {{unsubscribe:{{kind:\"measure\",ref:\"{id}\"}}}}.",
        id = measure.id,
        reason = measure.reason,
        source = measure.source,
        sql = measure.sql,
    )
}

pub async fn validate_pending_measures_at_boot(orch: &Orchestrator) {
    let Some(boot) = current_boot() else {
        return;
    };
    if boot.source_commit.is_none() {
        return;
    }
    match validate_pending_measures(orch, boot, &StoreContainment::new(orch)).await {
        Ok(pass) if pass == MeasureValidationPass::default() => {}
        Ok(pass) => log::info!(
            "pending wake measures this boot: {} validated, {} failed, {} waiting",
            pass.validated,
            pass.failed,
            pass.waiting
        ),
        Err(error) => log::warn!("pending wake measures were not validated this boot: {error}"),
    }
}

pub fn describe_measure_state(measure: &WakeMeasure) -> String {
    if measure.state != "pending" {
        if measure.outcome.as_deref() == Some("closed") {
            if let Some(reason) = measure
                .live_cancel_reason
                .as_ref()
                .or(measure.validation_error.as_ref())
            {
                return format!("cancelled: {reason}");
            }
        }
        return measure.state.clone();
    }
    let issue = measure
        .issue_uri
        .as_deref()
        .map(issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    match measure.validation {
        MeasureValidation::Validated => measure.state.clone(),
        MeasureValidation::Pending => {
            format!("pending, unvalidated until a build contains {issue}")
        }
        MeasureValidation::Failed => format!(
            "pending, does not prepare on a build containing {issue}: {}",
            measure
                .validation_error
                .as_deref()
                .unwrap_or("unknown error")
        ),
    }
}

pub fn thread_read_request(run_id: &str) -> McpCallbackRequest {
    let mut payload = serde_json::json!({});
    cairn_common::protocol::stamp_callback_origin(
        &mut payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.to_string()),
        tool: "read".to_string(),
        payload,
        tool_use_id: None,
        origin: Some(cairn_common::protocol::DispatchOrigin::VerifiedRunLineage),
    }
}

#[doc(hidden)]
pub struct MeasureResult {
    pub failed: bool,
    pub text: String,
}

async fn run_measure_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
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

#[doc(hidden)]
pub fn render_report(
    measure: &WakeMeasure,
    result: &MeasureResult,
    build_unstamped: bool,
) -> String {
    let stamp = |at: i64| crate::clock::stamp(at).unwrap_or_else(|| at.to_string());
    let mut out = format!(
        "Scheduled measurement: {}\n\nFiled {} for {}",
        measure.reason,
        stamp(measure.created_at),
        stamp(measure.due_at)
    );
    if let Some(issue) = measure.issue_uri.as_deref() {
        out.push_str(&format!(", judging {issue}"));
    }
    out.push_str(&format!(
        ".\n\nQuery on {}:\n```sql\n{}\n```\n\n",
        measure.source, measure.sql
    ));
    if result.failed && measure.validation == MeasureValidation::Pending {
        let issue = measure
            .issue_uri
            .as_deref()
            .map(issue_label)
            .unwrap_or_else(|| "its issue".to_string());
        out.push_str(&if build_unstamped {
            format!(
                "{UNSTAMPED_BUILD_CAUSE}, so this query ran without being validated against a build that contains {issue}. A stamped boot comes from {STAMPED_BOOT_SOURCE}.\n\n"
            )
        } else {
            format!(
                "Its validation was still pending: no stamped build containing {issue} booted before the due time, so the query ran on a build that may lack the schema it names.\n\n"
            )
        });
    }
    out.push_str(if result.failed {
        "The query failed:\n"
    } else {
        "Result:\n"
    });
    out.push_str(&format!("```\n{}\n```\n\n", result.text));
    out.push_str(&format!("Re-run: read `{}`", measure.read_uri()));
    out
}

async fn comment_on_issue(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    issue: &str,
    content: &str,
) -> Result<(), String> {
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(issue) else {
        return Err(format!("{issue} is not an issue URI"));
    };
    crate::issues::comments::append_issue_comment(orch, request, &project, number, content)
        .await
        .map(drop)
}
