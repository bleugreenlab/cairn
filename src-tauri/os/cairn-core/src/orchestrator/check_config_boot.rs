use std::collections::{BTreeMap, BTreeSet};

use cairn_config::project_settings::{read_project_config, ProjectConfigReading};
use cairn_config::project_source::{resolve, Revision};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use sha2::{Digest, Sha256};

use crate::config::project_source_context::ProjectSourceContext;
use crate::orchestrator::Orchestrator;
use crate::project_notice::{notify_project, ProjectNotice, CHECK_CONFIG_NOTICE_KIND};

struct Observation {
    build_id: String,
    config_digest: String,
    diagnostics: BTreeSet<String>,
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn diagnostics(bytes: Option<&[u8]>) -> Vec<(String, Option<String>, String)> {
    match read_project_config(bytes) {
        ProjectConfigReading::Readable { unsupported } => unsupported
            .into_iter()
            .map(|(lane, refusal)| {
                let identity = serde_json::json!([lane, refusal.field, refusal.value]);
                (
                    digest(identity.to_string().as_bytes()),
                    Some(lane),
                    refusal.notice,
                )
            })
            .collect(),
        ProjectConfigReading::Unreadable(error) => {
            vec![(digest(b"whole-file parse refusal"), None, error.reason)]
        }
    }
}

fn notice_parts(heading: &str, text: &str) -> Vec<String> {
    let limit = cairn_core_base::storage::SNAPSHOT_CHARS;
    if heading.chars().count() + 1 + text.chars().count() <= limit {
        return vec![format!("{heading} {text}")];
    }
    let width = limit - heading.chars().count() - 64;
    let mut parts = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let end = rest
            .char_indices()
            .nth(width)
            .map_or(rest.len(), |(at, _)| at);
        let end = if end < rest.len() {
            rest[..end]
                .rfind(' ')
                .filter(|at| *at >= end / 2)
                .map_or(end, |at| at + 1)
        } else {
            end
        };
        parts.push(&rest[..end]);
        rest = &rest[end..];
    }
    let total = parts.len();
    parts
        .into_iter()
        .enumerate()
        .map(|(index, part)| format!("{heading} (Part {} of {total}) {part}", index + 1))
        .collect()
}

async fn observe(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    build_id: &str,
) -> Result<(), String> {
    let source = ProjectSourceContext::load_in(db, &orch.config_dir, project_id).await?;
    let project_key = source.project_key.clone();
    let bytes = tokio::task::spawn_blocking(move || {
        if !source.is_workspace() && !source.checkout.is_dir() {
            return Err(format!(
                "checkout unavailable: {}",
                source.checkout.display()
            ));
        }
        resolve(&source.source(), Revision::Live)
            .map(|resolved| resolved.bytes)
            .map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| error.to_string())??;
    let config_digest = bytes.as_deref().map_or_else(|| "missing".into(), digest);
    let prior = db
        .query_opt(
            "SELECT build_id, config_digest, diagnostics FROM project_config_boot_observations WHERE project_id = ?1",
            params![project_id],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .map(|(build_id, config_digest, diagnostics)| {
            serde_json::from_str(&diagnostics).map(|diagnostics| Observation {
                build_id,
                config_digest,
                diagnostics,
            })
        })
        .transpose()
        .map_err(|error| error.to_string())?;
    if prior
        .as_ref()
        .is_some_and(|prior| prior.build_id == build_id && prior.config_digest == config_digest)
    {
        return Ok(());
    }

    let comparable = prior
        .as_ref()
        .filter(|prior| prior.config_digest == config_digest);
    let build_changed = prior
        .as_ref()
        .is_none_or(|prior| prior.build_id != build_id);
    let mut signatures = BTreeSet::new();
    let mut new: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (signature, lane, refusal) in diagnostics(bytes.as_deref()) {
        if build_changed && comparable.is_none_or(|prior| !prior.diagnostics.contains(&signature)) {
            let lanes = new.entry(refusal).or_default();
            if let Some(lane) = lane {
                lanes.push(format!("`{lane}`"));
            }
        }
        signatures.insert(signature);
    }

    if !new.is_empty() {
        let heading = if comparable.is_some() {
            "The new runner build found new problems in the unchanged project configuration."
        } else {
            "The running build found problems in the project configuration."
        };
        let text = new
            .into_iter()
            .map(|(refusal, lanes)| match lanes.as_slice() {
                [] => format!("Configuration could not be parsed: {refusal}"),
                [lane] => format!("Check {lane} was set aside: {refusal}"),
                _ => format!("Checks {} were set aside: {refusal}", lanes.join(", ")),
            })
            .collect::<Vec<_>>()
            .join("; ");
        for (index, summary) in notice_parts(heading, &text).into_iter().enumerate() {
            notify_project(
                orch,
                ProjectNotice {
                    project_id,
                    project_key: &project_key,
                    kind: CHECK_CONFIG_NOTICE_KIND,
                    identity: format!(
                        "check-config-boot:{project_id}:{build_id}:{config_digest}:{index}"
                    ),
                    summary,
                    author: None,
                    detail_uri: None,
                    actor_job_id: None,
                },
            )
            .await?;
        }
    }

    let signatures = serde_json::to_string(&signatures).map_err(|error| error.to_string())?;
    db.execute(
        "INSERT INTO project_config_boot_observations(project_id, build_id, config_digest, diagnostics)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(project_id) DO UPDATE SET build_id = excluded.build_id,
             config_digest = excluded.config_digest, diagnostics = excluded.diagnostics",
        params![project_id, build_id, config_digest, signatures],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub async fn scan(orch: &Orchestrator, build_id: &str) {
    for db in orch.db.all_dbs().await {
        let projects = match cairn_core_base::projects::crud::list_db(&db).await {
            Ok(projects) => projects,
            Err(error) => {
                log::warn!("could not list enrolled projects for the boot config scan: {error}");
                continue;
            }
        };
        for project in projects {
            if let Err(error) = observe(orch, &db, &project.id, build_id).await {
                log::warn!(
                    "could not scan project {} configuration at boot: {error}",
                    project.key
                );
            }
        }
    }
}
