//! One-shot scheduled measurements owned by a durable thread home.
//!
//! `append {measure:{at|in, sql, source, reason, issue?}}` on a thread's wakes
//! resource files a read-only query over existing telemetry (`cairn://db`, or a
//! search corpus's `?sql=`) to run once at a due time. The statement is
//! validated when filed, so a typo fails now rather than when it comes due. At
//! the due time the recipe scheduler, the same loop that fires recurring wake
//! schedules, runs it as the thread's own read (so the source's read-only rules,
//! bound and paging all apply) and wakes the thread with the reason, the query,
//! the rows or the error, and a link that re-runs it. A measurement that names
//! an issue also lands there as a comment, beside the change it judges.
//!
//! A filing can depend on schema added by an open issue's current branch or
//! by an undeployed merge. Both must declare the missing name in an added line
//! of their diff. At the first boot containing the merge, pending validation
//! prepares the query and reports failure once. An unmerged resolution cancels
//! the filing instead; it never runs against schema that will not deploy.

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

/// The furthest ahead a measurement may be filed.
pub const MAX_MEASURE_DELAY_SECS: i64 = 180 * 24 * 60 * 60;

/// The application database, the one source that is not a search corpus.
pub const APP_DB_SOURCE: &str = "cairn://db";

/// Preparing a statement at filing only plans it; anything longer is a sign
/// the catalog is locked, not that the statement is wrong.
const PREPARE_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

/// The token budget a delivered result renders under. A message rides in the
/// recipient's next prompt, so it is sized like one read segment and pages the
/// rest through the `continue:` footer the read view writes.
const RESULT_TOKEN_BUDGET: u32 = 4_000;

/// How many due measurements one scheduler pass fires.
const DUE_PAGE: i64 = 32;

const SOURCE_EXPECTED: &str = "measure source must be cairn://db (the application database), \
     cairn:@/search (this project's search corpus) or cairn://search (every project's)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeMeasure {
    pub id: String,
    pub home_id: String,
    pub due_at: i64,
    /// Canonical: `cairn://db`, `cairn://p/<project>/search` or `cairn://search`.
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
    /// `pending` until it fires, then `fired`.
    pub state: String,
    /// `rows`, `error`, or `closed` (the thread was closed when it came due).
    pub outcome: Option<String>,
    pub fired_at: Option<i64>,
    pub created_by: String,
    pub created_at: i64,
    pub validation: MeasureValidation,
    /// Why the boot pass found the statement still does not prepare.
    pub validation_error: Option<String>,
}

/// Whether a measurement's statement has prepared against a schema holding
/// everything it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureValidation {
    /// Prepared at filing, or at the first boot containing its issue.
    Validated,
    /// Filed naming schema its undeployed `issue` adds; the first boot whose
    /// build contains the issue prepares it.
    Pending,
    /// That boot found it still does not prepare; the thread was told once.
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
    /// The read the measurement runs, which its delivery offers to re-run.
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

/// What a filing names, validated and canonical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSpec {
    pub due_at: i64,
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
    pub validation: MeasureValidation,
}

/// The due instant `at` (RFC 3339) or `in` (a compact duration) names, which
/// must lie in the future and within [`MAX_MEASURE_DELAY_SECS`].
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

/// The canonical address `raw` names: `cairn://db`, a project's search (the
/// deictic `cairn:@/search` resolved against `project`), or `cairn://search`.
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

/// Why a statement was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSqlError {
    pub message: String,
    /// The table or column the statement names but the schema lacks, when
    /// that is why it does not prepare; `None` for every other refusal.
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

/// A table or column a statement names but the schema lacks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingSchema {
    pub kind: SchemaKind,
    /// As the engine reports it, so a column may be qualified (`s.done_at`).
    pub name: String,
}

impl MissingSchema {
    /// The name without its qualifier: what a migration would declare.
    pub fn bare(&self) -> &str {
        self.name.rsplit('.').next().unwrap_or(&self.name)
    }

    /// A column's qualifier, a table name or an alias.
    fn qualifier(&self) -> Option<&str> {
        self.name.rsplit_once('.').map(|(qualifier, _)| qualifier)
    }
}

impl std::fmt::Display for MeasureSqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// The name in a prepare error's `no such column: X` or `no such table: X`.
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

/// Refuse now what would fail at the due time: the read-only policy
/// `cairn://db?sql=` and search `sql=` apply, and, for the application
/// database, a statement that does not prepare (a parse error, an unknown
/// table or column, the last named in [`MeasureSqlError::missing`]).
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
        return crate::search::validate_sql(&statement).map_err(refused);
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

/// `cairn://p/cairn/8251` as `cairn/8251`.
pub fn issue_label(issue_uri: &str) -> String {
    match cairn_uri::classify_uri(issue_uri) {
        Ok(CairnResource::Issue { project, number }) => {
            format!("{}/{number}", cairn_uri::canonical_project(&project))
        }
        _ => issue_uri.to_string(),
    }
}

/// Whether the running build contains an issue's merge, by the rebuild
/// wake's test: the issue's recorded merge commit against the boot's source
/// commit, in the issue's project store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IssueDeployment {
    Deployed,
    Open {
        project: String,
        number: i32,
    },
    Closed(String),
    /// Merged as `merge` in `project`'s store, and the running build does not
    /// contain that commit; `unstamped` when that is because it records no
    /// source commit and so contains nothing.
    Undeployed {
        project: String,
        merge: String,
        unstamped: bool,
    },
    /// Neither can be established; why.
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

/// A filing accepted before the schema its query names is deployed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredValidation {
    pub missing: String,
    pub issue_uri: String,
    /// The file the issue's merge adds the missing name in.
    pub added_in: String,
    /// The running build records no source commit, so it is taken to predate
    /// the merge.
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

/// The change a merge commit made, as a unified patch against its first
/// parent. Production reads the project's object database
/// ([`StoreMergePatch`], the patch `vcs/diff?commit=` renders); a test
/// answers with a fixed patch.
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

/// Validate a filing's statement: `Ok(None)` when it prepares,
/// `Ok(Some(..))` when it is accepted with validation pending because the
/// one thing it lacks is schema its undeployed `issue`'s merge adds, and
/// otherwise the refusal. The merge's diff is read only on that last path,
/// once the issue is known merged and undeployed.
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

/// The file in which `patch` adds `missing`: an added line that declares it
/// (`CREATE TABLE`/`CREATE VIEW` for a table, `ADD [COLUMN]` for a column),
/// anywhere; failing that, an added line of a migration that names it as a
/// word, which covers a column declared in a new table's body. Names compare
/// case-insensitively, as SQLite's do.
fn schema_added_in(patch: &str, missing: &MissingSchema) -> Option<String> {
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

/// Each line a unified patch adds, beside the path of the file it adds it to.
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

/// The SQL words of `text`: runs of letters, digits and underscores, so a
/// quoted identifier reads as its bare name.
fn identifiers(text: &str) -> Vec<&str> {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty())
        .collect()
}

/// Whether `words` declare `name`: `CREATE [TEMP] TABLE|VIEW [IF NOT EXISTS]
/// name` for a table, `ADD [COLUMN] name` for a column.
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

/// How many existing names a refusal offers.
const NEAREST_SHOWN: usize = 3;

/// The existing names a refused statement may have meant, as a sentence to
/// append to the refusal; empty when the schema offers none or cannot be read.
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
        .map_err(|error| error.to_string())?;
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

/// The existing tables and views a statement reads, to look a missing column
/// up in: the one its qualifier names when that is a table, otherwise every
/// one the statement names as a word (an alias names none, so the aliased
/// table is found by its own name in the `FROM`).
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

/// The candidates `wanted` most plausibly misspells, nearest first: those
/// sharing its words (`check_result_observations` for `check_observations`)
/// ahead of those only a few edits away. Each candidate is `(shown,
/// compared)`. These are offered, never applied: two can be plausible, and a
/// measurement that runs on the wrong table is worse than a refusal.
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

/// The canonical issue `raw` names, refused unless it exists.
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
     outcome, fired_at, created_by, created_at, validation, validation_error FROM wake_measures";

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

/// A thread's measurements, pending ones first by due time.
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
    if spec.reason.trim().is_empty() {
        return Err("Measure reason cannot be empty".into());
    }
    if !matches!(created_by, "agent" | "user" | "system") {
        return Err("Measure creator must be agent, user, or system".into());
    }
    let measure = WakeMeasure {
        id: uuid::Uuid::new_v4().to_string(),
        home_id: thread_id.to_string(),
        due_at: spec.due_at,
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
                 issue_uri, state, created_by, created_at, updated_at, validation) \
                 VALUES (?1, 'thread', ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8, ?9, ?9, ?10)",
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
                    m.validation.as_str()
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

/// Cancel a measurement, pending or fired.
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

/// The earliest pending due time, read through the partial due index.
pub async fn next_measure_due(db: &LocalDb) -> Result<Option<i64>, String> {
    db.query_opt_i64(
        "SELECT MIN(due_at) FROM wake_measures WHERE state = 'pending'",
        (),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn due_measures(db: &LocalDb, now: i64) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE state = 'pending' AND due_at <= ?1 \
             ORDER BY due_at, id LIMIT {DUE_PAGE}"
        ),
        vec![now.into()],
    )
    .await
}

/// What one firing did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureFiring {
    /// Ran and delivered to the thread.
    Delivered,
    /// The thread was closed; consumed without running.
    Closed,
    /// Already fired or deleted.
    Gone,
    /// The thread has no run to address yet; still pending.
    Waiting,
}

enum Recipient {
    Run { job_id: String, run_id: String },
    Waiting,
    Closed,
    Gone,
}

/// The run a thread home's measurement message is addressed to: its latest,
/// or `Waiting` before its first, or `Closed` when the thread is not active.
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

/// Fire every due measurement. `Ok(true)` when one is still waiting for its
/// thread's first run, which the scheduler retries after a pause.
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

/// Run one measurement and deliver it, exactly once.
///
/// The query runs, and the issue comment is written, before the transaction
/// that rechecks the row is still pending, inserts the `measure:{id}` push and
/// marks it fired. A failure anywhere before that commit leaves it due, so it
/// is retried rather than dropped; the comment is the one effect a crash in
/// that window can repeat.
pub async fn fire_wake_measure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    now: i64,
) -> Result<MeasureFiring, String> {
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
    // The push is durable once committed: a nudge that cannot resume the
    // session now leaves it for the thread's next wake, not undelivered.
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

/// Pending measurements whose validation waits for a build containing their
/// issue.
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

/// What one boot's validation pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct MeasureValidationPass {
    /// Prepared now that the build contains their issue.
    pub validated: usize,
    /// Still did not prepare; their thread was told.
    pub failed: usize,
    /// This boot does not contain their issue (or cannot say).
    pub waiting: usize,
}

/// Prepare every measurement filed ahead of its issue's deployment whose
/// issue `boot` contains. One that prepares is recorded validated without a
/// word; one that does not is recorded failed and its thread woken once with
/// the error, so a typo surfaces at deployment rather than at the due time.
pub async fn validate_pending_measures(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    containment: &dyn Containment,
) -> Result<MeasureValidationPass, String> {
    settle_pending_measures(orch, Some(boot), containment, None).await
}

/// Settle definitions after an unmerged resolution without pretending a new build booted.
pub(crate) async fn settle_closed_issue(
    orch: &Orchestrator,
    issue_uri: &str,
) -> Result<(), String> {
    let containment = StoreContainment::new(orch);
    let metrics =
        super::metrics::settle_pending_metrics(orch, None, &containment, Some(issue_uri)).await;
    let measures = settle_pending_measures(orch, None, &containment, Some(issue_uri)).await;
    metrics?;
    measures?;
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
    /// Another pass settled it, or it fired or was deleted meanwhile.
    Settled,
    /// The thread has no run to address yet; left pending for the next boot.
    Waiting,
    /// Recorded failed; the thread is closed, so nobody is told.
    RecordedClosed,
    /// Recorded failed and pushed to this job.
    Told(String),
}

/// Record `measure` failed and wake its thread with `error`, once. `false`
/// when the thread has no run to address yet, leaving it for the next boot.
async fn report_validation_failure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    error: &str,
    cancelled: bool,
) -> Result<bool, String> {
    let content = if cancelled {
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
                        "SELECT validation FROM wake_measures WHERE id = ?1 AND state = 'pending'",
                        params![id.as_str()],
                    )
                    .await?;
                let validation = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if validation.as_deref() != Some("pending") {
                    return Ok(ValidationReport::Settled);
                }
                let recipient = thread_recipient_conn(conn, &thread_id).await?;
                if !cancelled && matches!(recipient, Recipient::Waiting) {
                    return Ok(ValidationReport::Waiting);
                }
                conn.execute(
                    "UPDATE wake_measures SET validation = 'failed', validation_error = ?1,
                     updated_at = ?2, state = CASE WHEN ?4 THEN 'fired' ELSE state END,
                     outcome = CASE WHEN ?4 THEN 'closed' ELSE outcome END,
                     fired_at = CASE WHEN ?4 THEN ?2 ELSE fired_at END WHERE id = ?3",
                    params![
                        error.as_str(),
                        chrono::Utc::now().timestamp(),
                        id.as_str(),
                        i64::from(cancelled)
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
    let due = crate::clock::stamp(measure.due_at).unwrap_or_else(|| measure.due_at.to_string());
    format!(
        "Scheduled measurement `{id}` ({reason}) was accepted before {issue} was deployed, and the running build contains {issue} now, but its query still does not prepare:\n```\n{error}\n```\n\nQuery on {source}:\n```sql\n{sql}\n```\n\nIt stays scheduled for {due} and would deliver this error then. Re-file it corrected and cancel this one with delete {{unsubscribe:{{kind:\"measure\",ref:\"{id}\"}}}}.",
        id = measure.id,
        reason = measure.reason,
        source = measure.source,
        sql = measure.sql,
    )
}

/// The runner's boot-time validation of measurements filed ahead of their
/// issue's deployment. Called after the startup catch-up, beside the rebuild
/// wakes, so the store holds the commit this build came from.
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

/// The `cairn:~/wakes` state of a measurement.
pub fn describe_measure_state(measure: &WakeMeasure) -> String {
    if measure.state != "pending" {
        if measure.outcome.as_deref() == Some("closed") {
            if let Some(reason) = &measure.validation_error {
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

/// A model-facing read on behalf of the thread's run, so the measurement is
/// held to exactly what the thread's own `read` of the address would be: its
/// search grant, the source's read-only bound, and a paged row limit.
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
        origin: None,
    }
}

struct MeasureResult {
    failed: bool,
    text: String,
}

async fn run_measure_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    uri: &str,
) -> MeasureResult {
    let rendered = orch.resources().produce_resource(orch, request, uri).await;
    // A SQL read that succeeds is a page of records; its refusals and failures
    // (a bound cut, a dropped table) come back as a failed segment or a line.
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

/// `build_unstamped`: the running build records no source commit, which is
/// why a still-pending validation never happened.
fn render_report(measure: &WakeMeasure, result: &MeasureResult, build_unstamped: bool) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    fn orchestrator_over(db: Arc<DbState>) -> Orchestrator {
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// A project `p` with issue 7, an active thread with a session and a run,
    /// and a `samples` table for measurements to count.
    async fn fixture(name: &str) -> (Arc<DbState>, String) {
        let local = cairn_core_base::storage::migrated_test_db(name).await;
        local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                   VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('issue-7','p',7,'Judged change','active',1,1);
                 INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
                   VALUES('thread','p','general','active','none',1,1);
                 CREATE TABLE samples(id INTEGER PRIMARY KEY, label TEXT);
                 CREATE TABLE retired(id INTEGER PRIMARY KEY);
                 INSERT INTO samples(id, label) VALUES (1, 'alpha'), (2, 'beta');",
            )
            .await
            .unwrap();
        let job_id = local
            .write(|conn| {
                Box::pin(async move {
                    let job_id =
                        crate::threads::ensure_thread_session_conn(conn, "thread", None).await?;
                    conn.execute(
                        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                         VALUES('measure-run','p',?1,'live',1,1)",
                        params![job_id.as_str()],
                    )
                    .await?;
                    Ok(job_id)
                })
            })
            .await
            .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        (Arc::new(DbState::new(Arc::new(local), search)), job_id)
    }

    #[tokio::test]
    async fn filing_refuses_writes_and_statements_that_do_not_prepare() {
        let (db, _) = fixture("measure-validate.db").await;
        let orch = orchestrator_over(db);
        validate_measure_sql(&orch, APP_DB_SOURCE, "SELECT count(*) FROM samples;")
            .await
            .unwrap();
        for (sql, expected) in [
            ("DELETE FROM samples", "Unsupported SQL statement 'DELETE'"),
            (
                "WITH x AS (SELECT 1) INSERT INTO samples SELECT * FROM x",
                "not read-only",
            ),
            ("SELECT label FROM samples WHERE", "does not prepare"),
            ("SELECT * FROM no_such_table", "does not prepare"),
        ] {
            let error = validate_measure_sql(&orch, APP_DB_SOURCE, sql)
                .await
                .unwrap_err();
            assert!(error.message.contains(expected), "{sql}: {error}");
        }
        let missing = |sql: &'static str| {
            let orch = &orch;
            async move {
                validate_measure_sql(orch, APP_DB_SOURCE, sql)
                    .await
                    .unwrap_err()
                    .missing
            }
        };
        assert_eq!(
            missing("SELECT * FROM no_such_table").await,
            Some(MissingSchema {
                kind: SchemaKind::Table,
                name: "no_such_table".to_string()
            })
        );
        assert_eq!(
            missing("SELECT s.done_at FROM samples s").await,
            Some(MissingSchema {
                kind: SchemaKind::Column,
                name: "s.done_at".to_string()
            })
        );
        assert_eq!(missing("SELECT label FROM samples WHERE").await, None);
        assert_eq!(missing("DELETE FROM samples").await, None);
        let search = canonical_source("cairn:@/search", "p").unwrap();
        assert_eq!(search, "cairn://p/p/search");
        validate_measure_sql(&orch, &search, "SELECT count(*) FROM documents")
            .await
            .unwrap();
        validate_measure_sql(&orch, &search, "DELETE FROM documents")
            .await
            .unwrap_err();
        canonical_source("cairn:~/db", "p").unwrap_err();
        assert!(validate_measure_issue(&orch, "cairn://p/p/7").await.is_ok());
        validate_measure_issue(&orch, "cairn://p/p/8")
            .await
            .unwrap_err();
    }

    const MERGED: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const CONTAINING: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const OLDER: &str = "cccccccccccccccccccccccccccccccccccccccc";
    const UNDEPLOYED_SQL: &str = "SELECT s.done_at FROM samples s";

    /// `CONTAINING` contains `MERGED`; `OLDER` contains nothing.
    struct Graph;

    impl Containment for Graph {
        fn contains<'a>(
            &'a self,
            _project: &'a str,
            target_commit: &'a str,
            boot_commit: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<bool, String>> {
            let answer = target_commit == boot_commit
                || (target_commit == MERGED && boot_commit == CONTAINING);
            Box::pin(async move { Ok(answer) })
        }
    }

    /// What issue 7's merge changed: a migration adding `samples.done_at`.
    const DONE_AT_PATCH: &str = "diff --git a/src-tauri/turso_migrations/0999_done_at.sql b/src-tauri/turso_migrations/0999_done_at.sql
new file mode 100644
index 0000000..1111111
--- /dev/null
+++ b/src-tauri/turso_migrations/0999_done_at.sql
@@ -0,0 +1 @@
+ALTER TABLE samples ADD COLUMN done_at INTEGER;
";

    /// Every merge's diff is `self.0`.
    struct Patch(&'static str);

    impl MergePatch for Patch {
        fn patch<'a>(
            &'a self,
            _project: &'a str,
            commit: &'a str,
        ) -> BoxFuture<'a, Result<String, String>> {
            assert_eq!(commit, MERGED, "only the issue's merge commit is read");
            Box::pin(async move { Ok(self.0.to_string()) })
        }
    }

    struct OpenPatch;

    impl MergePatch for OpenPatch {
        fn open_patch<'a>(
            &'a self,
            project: &'a str,
            number: i32,
        ) -> BoxFuture<'a, Result<String, String>> {
            assert_eq!((project, number), ("p", 8));
            Box::pin(async { Ok(DONE_AT_PATCH.to_string()) })
        }

        fn patch<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, Result<String, String>> {
            panic!("filing against an open issue must read its branch, not a merge")
        }
    }

    async fn file_on_open_issue(orch: &Orchestrator) -> WakeMeasure {
        let issue = "cairn://p/p/8";
        let deferred = validate_measure_filing(
            orch,
            APP_DB_SOURCE,
            UNDEPLOYED_SQL,
            Some(issue),
            Some(&boot(OLDER)),
            &Graph,
            &OpenPatch,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(deferred
            .describe()
            .contains("waiting for p/8 to merge and reach a build"));
        let typo = validate_measure_filing(
            orch,
            APP_DB_SOURCE,
            "SELECT labell FROM samples",
            Some(issue),
            Some(&boot(OLDER)),
            &Graph,
            &OpenPatch,
        )
        .await
        .unwrap_err();
        assert!(
            typo.contains("does not add `labell`") && typo.contains("`samples.label`"),
            "{typo}"
        );
        create_wake_measure(
            &orch.db.local,
            "thread",
            MeasureSpec {
                due_at: chrono::Utc::now().timestamp() + 60,
                source: APP_DB_SOURCE.to_string(),
                sql: UNDEPLOYED_SQL.to_string(),
                reason: "adoption of done_at".to_string(),
                issue_uri: Some(issue.to_string()),
                validation: MeasureValidation::Pending,
            },
            "agent",
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn an_open_issue_measure_waits_for_merge_and_then_validates() {
        let (orch, _) = merged_fixture("measure-open-merge.db").await;
        let measure = file_on_open_issue(&orch).await;
        assert_eq!(
            fire_wake_measure(&orch, &measure, measure.due_at)
                .await
                .unwrap(),
            MeasureFiring::Waiting,
        );
        orch.db
            .local
            .execute_script(
                "UPDATE merge_requests SET issue_id = 'issue-8' WHERE id = 'mr';
             UPDATE issues SET status = 'merged' WHERE id = 'issue-8';
             ALTER TABLE samples ADD COLUMN done_at INTEGER;",
            )
            .await
            .unwrap();
        let pass = validate_pending_measures(&orch, &boot(CONTAINING), &Graph)
            .await
            .unwrap();
        assert_eq!(pass.validated, 1);
        assert_eq!(listed(&orch).await.validation, MeasureValidation::Validated);
        assert!(validation_pushes(&orch).await.is_empty());
    }

    #[tokio::test]
    async fn closing_an_open_issue_cancels_its_measure_once() {
        let (orch, _) = merged_fixture("measure-open-close.db").await;
        let measure = file_on_open_issue(&orch).await;
        orch.db
            .local
            .execute(
                "UPDATE issues SET status = 'closed' WHERE id = 'issue-8'",
                (),
            )
            .await
            .unwrap();
        for _ in 0..2 {
            settle_closed_issue(&orch, "cairn://p/p/8").await.unwrap();
        }
        let state = describe_measure_state(&listed(&orch).await);
        assert!(
            state.starts_with("cancelled:") && state.contains("without merging"),
            "{state}"
        );
        let pushes = validation_pushes(&orch).await;
        assert_eq!(pushes.len(), 1, "{pushes:?}");
        assert!(pushes[0].contains(&measure.id) && pushes[0].contains("cancelled"));
    }

    fn boot(source_commit: &str) -> RunnerBoot {
        RunnerBoot {
            booted_at: 1_800_000_000,
            version: "0.13.9".to_string(),
            build_id: "content-v2:test".to_string(),
            source_commit: Some(source_commit.to_string()),
            build_change: None,
        }
    }

    /// The fixture, with issue 7 merged as `MERGED` and issue 8 unmerged.
    async fn merged_fixture(name: &str) -> (Orchestrator, String) {
        let (db, job_id) = fixture(name).await;
        db.local
            .execute_script(format!(
                "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('issue-8','p',8,'Unmerged','active',1,1);
                 INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                            target_branch, status, opened_at, updated_at,
                                            merged_commit, merged_at)
                   VALUES ('mr', '{job_id}', 'p', 'issue-7', 'Judged', 'agent/b', 'main',
                           'merged', 1, 5, '{MERGED}', 5);"
            ))
            .await
            .unwrap();
        (orchestrator_over(db), job_id)
    }

    async fn file_pending(orch: &Orchestrator) -> WakeMeasure {
        let deferred = validate_measure_filing(
            orch,
            APP_DB_SOURCE,
            UNDEPLOYED_SQL,
            Some("cairn://p/p/7"),
            Some(&boot(OLDER)),
            &Graph,
            &Patch(DONE_AT_PATCH),
        )
        .await
        .unwrap()
        .expect("accepted pending validation");
        assert_eq!(deferred.missing, "s.done_at");
        let reply = deferred.describe();
        for expected in [
            "`s.done_at`",
            "predates p/7's merge",
            "adds it in `src-tauri/turso_migrations/0999_done_at.sql`",
            "first boot",
        ] {
            assert!(reply.contains(expected), "{expected:?} in {reply}");
        }
        create_wake_measure(
            &orch.db.local,
            "thread",
            MeasureSpec {
                due_at: chrono::Utc::now().timestamp() + 14 * 86_400,
                source: APP_DB_SOURCE.to_string(),
                sql: UNDEPLOYED_SQL.to_string(),
                reason: "adoption of done_at".to_string(),
                issue_uri: Some("cairn://p/p/7".to_string()),
                validation: MeasureValidation::Pending,
            },
            "agent",
        )
        .await
        .unwrap()
    }

    async fn listed(orch: &Orchestrator) -> WakeMeasure {
        let mut measures = list_wake_measures(&orch.db.local, "thread").await.unwrap();
        assert_eq!(measures.len(), 1);
        measures.remove(0)
    }

    async fn validation_pushes(orch: &Orchestrator) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT m.content FROM attention_pushes ap
                   JOIN message_recipients mr ON mr.recipient_job_id = ap.recipient
                   JOIN messages m ON m.id = mr.message_id
                  WHERE ap.key LIKE 'measure-validation:%'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    /// A query naming a column its merged issue adds is accepted while the
    /// running build predates the merge; a boot that does not contain the
    /// merge leaves it pending, and the first that does validates it without
    /// a word once the column exists.
    #[tokio::test]
    async fn an_undeployed_issue_s_column_is_accepted_pending_and_validated_silently() {
        let (orch, _) = merged_fixture("measure-pending-ok.db").await;
        file_pending(&orch).await;
        assert_eq!(
            describe_measure_state(&listed(&orch).await),
            "pending, unvalidated until a build contains p/7"
        );

        let pass = validate_pending_measures(&orch, &boot(OLDER), &Graph)
            .await
            .unwrap();
        assert_eq!(pass.waiting, 1, "{pass:?}");
        assert_eq!(listed(&orch).await.validation, MeasureValidation::Pending);

        orch.db
            .local
            .execute("ALTER TABLE samples ADD COLUMN done_at INTEGER", ())
            .await
            .unwrap();
        let pass = validate_pending_measures(&orch, &boot(CONTAINING), &Graph)
            .await
            .unwrap();
        assert_eq!(pass.validated, 1, "{pass:?}");
        let measure = listed(&orch).await;
        assert_eq!(measure.validation, MeasureValidation::Validated);
        assert_eq!(describe_measure_state(&measure), "pending");
        assert!(validation_pushes(&orch).await.is_empty());
    }

    /// At the first boot containing its issue, a query that still does not
    /// prepare wakes the filing thread once, with the error and the id.
    #[tokio::test]
    async fn a_pending_query_that_still_fails_at_its_boot_wakes_the_filer_once() {
        let (orch, _) = merged_fixture("measure-pending-fail.db").await;
        let measure = file_pending(&orch).await;
        for _ in 0..2 {
            validate_pending_measures(&orch, &boot(CONTAINING), &Graph)
                .await
                .unwrap();
        }
        let pushes = validation_pushes(&orch).await;
        assert_eq!(pushes.len(), 1, "{pushes:?}");
        for expected in [measure.id.as_str(), "no such column", "p/7", UNDEPLOYED_SQL] {
            assert!(
                pushes[0].contains(expected),
                "{expected:?} in {}",
                pushes[0]
            );
        }
        let listed = listed(&orch).await;
        assert_eq!(listed.validation, MeasureValidation::Failed);
        assert_eq!(listed.state, "pending", "still runs at its due time");
        assert!(
            describe_measure_state(&listed).starts_with("pending, does not prepare"),
            "{}",
            describe_measure_state(&listed)
        );
    }

    /// Only a missing name with a merged, undeployed issue is deferred; every
    /// other refusal stands, and a missing name says how to be accepted.
    #[tokio::test]
    async fn every_other_unprepared_query_is_refused_as_before() {
        let (orch, _) = merged_fixture("measure-pending-refuse.db").await;
        let refusal = |sql: &'static str, issue: Option<&'static str>, at: &'static str| {
            let orch = &orch;
            async move {
                validate_measure_filing(
                    orch,
                    APP_DB_SOURCE,
                    sql,
                    issue,
                    Some(&boot(at)),
                    &Graph,
                    &Patch(DONE_AT_PATCH),
                )
                .await
                .unwrap_err()
            }
        };
        let hint = "naming in issue the open or merged issue that adds it";

        let no_issue = refusal(UNDEPLOYED_SQL, None, OLDER).await;
        assert!(no_issue.contains("no such column"), "{no_issue}");
        assert!(no_issue.contains(hint), "{no_issue}");

        let deployed = refusal(UNDEPLOYED_SQL, Some("cairn://p/p/7"), CONTAINING).await;
        assert!(deployed.contains("already contains p/7"), "{deployed}");
        assert!(deployed.contains(hint), "{deployed}");

        let unmerged = refusal(UNDEPLOYED_SQL, Some("cairn://p/p/8"), OLDER).await;
        assert!(unmerged.contains("p/8 has not merged"), "{unmerged}");

        for sql in ["SELECT label FROM samples WHERE", "DELETE FROM samples"] {
            let error = refusal(sql, Some("cairn://p/p/7"), OLDER).await;
            assert!(
                error.starts_with("payload.measure.sql is refused"),
                "{error}"
            );
            assert!(!error.contains(hint), "{sql}: {error}");
        }
    }

    /// A missing name the merged, undeployed issue's diff does not add is a
    /// typo: refused at filing with the nearest existing names, not accepted
    /// pending a deployment that will not supply it.
    #[tokio::test]
    async fn a_name_the_merged_issue_does_not_add_is_refused_with_the_nearest_existing() {
        // The migrated schema is the real one, so the table suggestion is
        // ranked against every `check_*` table the application has.
        let (orch, _) = merged_fixture("measure-not-added.db").await;
        let refusal = |sql: &'static str| {
            let orch = &orch;
            async move {
                validate_measure_filing(
                    orch,
                    APP_DB_SOURCE,
                    sql,
                    Some("cairn://p/p/7"),
                    Some(&boot(OLDER)),
                    &Graph,
                    &Patch(DONE_AT_PATCH),
                )
                .await
                .unwrap_err()
            }
        };
        let not_rewritten = "The query is not rewritten";

        let table = refusal("SELECT count(*) FROM check_observations o").await;
        for expected in [
            "no such table",
            "p/7 is merged and not yet deployed",
            "does not add `check_observations`",
            "Nearest existing tables: `check_result_observations`",
            not_rewritten,
        ] {
            assert!(table.contains(expected), "{expected:?} in {table}");
        }

        let column = refusal("SELECT s.labels FROM samples s").await;
        for expected in [
            "no such column",
            "does not add `labels`",
            "Nearest existing columns: `samples.label`",
        ] {
            assert!(column.contains(expected), "{expected:?} in {column}");
        }

        let unlike = refusal("SELECT s.zzz FROM samples s").await;
        assert!(
            unlike.contains("`samples` has columns id, label."),
            "{unlike}"
        );
    }

    /// What issue 7's merge changed in the unstamped case: a new `widgets`
    /// table.
    const WIDGETS_PATCH: &str = "diff --git a/src-tauri/turso_migrations/0999_widgets.sql b/src-tauri/turso_migrations/0999_widgets.sql
new file mode 100644
index 0000000..1111111
--- /dev/null
+++ b/src-tauri/turso_migrations/0999_widgets.sql
@@ -0,0 +1 @@
+CREATE TABLE widgets(id INTEGER PRIMARY KEY);
";

    /// A build with no source-commit stamp contains nothing, as the rebuild
    /// wait already holds, so a table its merged issue adds is accepted
    /// pending, not refused; the safety is the check that the merge adds it.
    #[tokio::test]
    async fn an_unstamped_build_accepts_a_table_its_merged_issue_adds_pending() {
        let (orch, _) = merged_fixture("measure-unstamped.db").await;
        let unstamped = RunnerBoot {
            source_commit: None,
            ..boot(OLDER)
        };
        let file = |sql: &'static str, issue: &'static str| {
            let (orch, unstamped) = (&orch, &unstamped);
            async move {
                validate_measure_filing(
                    orch,
                    APP_DB_SOURCE,
                    sql,
                    Some(issue),
                    Some(unstamped),
                    &Graph,
                    &Patch(WIDGETS_PATCH),
                )
                .await
            }
        };

        let deferred = file("SELECT count(*) FROM widgets", "cairn://p/p/7")
            .await
            .unwrap()
            .expect("accepted pending validation");
        assert!(deferred.build_unstamped);
        let reply = deferred.describe();
        let wait = unstamped_build_wait();
        for expected in ["`widgets`", "first stamped boot", wait.as_str()] {
            assert!(reply.contains(expected), "{expected:?} in {reply}");
        }

        let typo = file("SELECT count(*) FROM gadgets", "cairn://p/p/7")
            .await
            .unwrap_err();
        assert!(typo.contains("does not add `gadgets`"), "{typo}");
        let unmerged = file("SELECT count(*) FROM widgets", "cairn://p/p/8")
            .await
            .unwrap_err();
        assert!(unmerged.contains("p/8 has not merged"), "{unmerged}");

        let measure = create_wake_measure(
            &orch.db.local,
            "thread",
            MeasureSpec {
                due_at: chrono::Utc::now().timestamp() + 14 * 86_400,
                source: APP_DB_SOURCE.to_string(),
                sql: "SELECT count(*) FROM widgets".to_string(),
                reason: "adoption of widgets".to_string(),
                issue_uri: Some("cairn://p/p/7".to_string()),
                validation: MeasureValidation::Pending,
            },
            "agent",
        )
        .await
        .unwrap();
        let failed = MeasureResult {
            failed: true,
            text: "no such table: widgets".to_string(),
        };
        let due_report = render_report(&measure, &failed, true);
        for expected in [
            UNSTAMPED_BUILD_CAUSE,
            "ran without being validated against a build that contains p/7",
            STAMPED_BOOT_SOURCE,
        ] {
            assert!(
                due_report.contains(expected),
                "{expected:?} in {due_report}"
            );
        }
        assert!(!due_report.contains("waits"), "{due_report}");
        let stamped_report = render_report(&measure, &failed, false);
        assert!(
            stamped_report.contains("validation was still pending")
                && !stamped_report.contains(UNSTAMPED_BUILD_CAUSE),
            "{stamped_report}"
        );

        for still_waiting in [&unstamped, &boot(OLDER)] {
            let pass = validate_pending_measures(&orch, still_waiting, &Graph)
                .await
                .unwrap();
            assert_eq!(pass.waiting, 1, "{pass:?}");
            assert_eq!(listed(&orch).await.validation, MeasureValidation::Pending);
        }
        orch.db
            .local
            .execute("CREATE TABLE widgets(id INTEGER PRIMARY KEY)", ())
            .await
            .unwrap();
        let pass = validate_pending_measures(&orch, &boot(CONTAINING), &Graph)
            .await
            .unwrap();
        assert_eq!(pass.validated, 1, "{pass:?}");
        assert_eq!(listed(&orch).await.validation, MeasureValidation::Validated);
    }

    #[test]
    fn a_merge_adds_a_name_only_on_an_added_line_that_declares_it_or_a_migration_naming_it() {
        let table = |name: &str| MissingSchema {
            kind: SchemaKind::Table,
            name: name.to_string(),
        };
        let column = |name: &str| MissingSchema {
            kind: SchemaKind::Column,
            name: name.to_string(),
        };
        let patch = "diff --git a/src/store.rs b/src/store.rs
--- a/src/store.rs
+++ b/src/store.rs
@@ -1,3 +1,3 @@
-    conn.execute(\"CREATE TABLE gone(id)\")
     // reads lane_notes
+    conn.execute(\"CREATE TABLE IF NOT EXISTS \\\"Lane_Runs\\\"(id INTEGER)\")
+    // writes lane_notes and lane_owner
diff --git a/src-tauri/turso_migrations/1000_lanes.sql b/src-tauri/turso_migrations/1000_lanes.sql
--- /dev/null
+++ b/src-tauri/turso_migrations/1000_lanes.sql
@@ -0,0 +3 @@
+CREATE TABLE lane_notes (
+  lane_owner TEXT NOT NULL
+);
";
        let rust = Some("src/store.rs".to_string());
        let migration = Some("src-tauri/turso_migrations/1000_lanes.sql".to_string());
        assert_eq!(schema_added_in(patch, &table("lane_runs")), rust);
        assert_eq!(schema_added_in(patch, &table("lane_notes")), migration);
        assert_eq!(schema_added_in(patch, &column("l.lane_owner")), migration);
        assert_eq!(
            schema_added_in(patch, &table("gone")),
            None,
            "a removed line adds nothing"
        );
        assert_eq!(
            schema_added_in(patch, &column("x.lane_status")),
            None,
            "a name no added line carries"
        );
    }

    #[test]
    fn the_due_time_is_in_the_future_and_bounded() {
        let now = 1_000_000;
        assert_eq!(parse_due(None, Some("1s"), now), Ok(now + 1));
        assert_eq!(parse_due(None, Some("14d"), now), Ok(now + 14 * 86_400));
        assert_eq!(
            parse_due(Some("1970-01-12T13:46:41Z"), None, now),
            Ok(now + 1)
        );
        parse_due(Some("1970-01-01T00:00:00Z"), None, now).unwrap_err();
        parse_due(None, Some("181d"), now).unwrap_err();
        parse_due(Some("2026-12-18"), None, now).unwrap_err();
        parse_due(Some("1970-01-12T13:46:41Z"), Some("1s"), now).unwrap_err();
        parse_due(None, None, now).unwrap_err();
    }
}
