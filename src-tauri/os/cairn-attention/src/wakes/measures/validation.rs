use super::*;
use crate::runtime::BoxFuture;
use crate::wakes::measurement_host::MeasurementRuntime;
use crate::wakes::rebuild::{
    boot_containment, issue_merge_commit, unstamped_build_wait, BootContainment, Containment,
    RunnerBoot,
};
use cairn_db::storage::census::{quote_identifier, CATALOG_TABLE_PREDICATE};
use cairn_db::storage::{AdHocRead, RowExt};
use cairn_db::turso::params;

pub(super) const PREPARE_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

pub async fn validate_measure_sql(
    runtime: &MeasurementRuntime,
    source: &str,
    sql: &str,
) -> Result<(), MeasureSqlError> {
    let refused = |message: String| MeasureSqlError {
        message,
        missing: None,
    };
    let statement = sql.trim().trim_end_matches(';').trim().to_string();
    runtime
        .host
        .validate_statement(source, &statement)
        .map_err(refused)?;
    if source != APP_DB_SOURCE {
        return Ok(());
    }
    runtime
        .private_db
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
    runtime: &MeasurementRuntime,
    issue_uri: &str,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<IssueDeployment, String> {
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(issue_uri) else {
        return Err(format!("{issue_uri} is not an issue URI"));
    };
    let project = cairn_uri::canonical_project(&project);
    let label = format!("{project}/{number}");
    let Some(merge) = issue_merge_commit(runtime, &project, number).await? else {
        let status = runtime
            .host
            .database_for_project(&project)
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

pub(super) const DEFER_HINT: &str = "naming in issue the open or merged issue that adds it lets the measure be accepted while the running build predates that merge, validated at the first boot whose build contains it";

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

pub async fn validate_measure_filing(
    runtime: &MeasurementRuntime,
    source: &str,
    sql: &str,
    issue_uri: Option<&str>,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
    merges: &dyn MergePatch,
) -> Result<Option<DeferredValidation>, String> {
    let error = match validate_measure_sql(runtime, source, sql).await {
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
    let (patch, unstamped, issue_open) = match issue_deployment(runtime, issue, boot, containment).await?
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
    let nearest = nearest_existing(runtime, sql, &missing).await;
    Err(refused(format!(
        ". {label} {change} does not add `{bare}`: no line its diff adds declares that {noun}, so the query would not prepare on a build containing {label} either.{nearest} The query is not rewritten, since a close name can still be the wrong one; correct it and file again.",
        noun = missing.kind.noun(),
    )))
}

pub(super) async fn nearest_existing(
    runtime: &MeasurementRuntime,
    sql: &str,
    missing: &MissingSchema,
) -> String {
    match nearest_existing_names(runtime, sql, missing).await {
        Ok(sentence) => sentence,
        Err(error) => {
            log::debug!("no schema suggestion for `{}`: {error}", missing.name);
            String::new()
        }
    }
}

pub(super) async fn nearest_existing_names(
    runtime: &MeasurementRuntime,
    sql: &str,
    missing: &MissingSchema,
) -> Result<String, String> {
    let db = &runtime.private_db;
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

pub async fn validate_measure_issue(
    runtime: &MeasurementRuntime,
    raw: &str,
) -> Result<String, String> {
    let raw = raw.trim();
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(raw) else {
        return Err(format!(
            "measure issue must be an issue URI, cairn://p/<project>/<number> (got \"{raw}\")"
        ));
    };
    let key = cairn_uri::canonical_project(&project);
    let found = runtime
        .host
        .database_for_project(&key)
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
