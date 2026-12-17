//! Project-wide notices: one fact owed to every open top-level thread of a
//! project, delivered passively.
//!
//! A notice is ONE `project_notice` row, however many threads the project has.
//! No producer enumerates threads or jobs: the fact log's index lane expands
//! the row to the project's open top-level threads at indexing and delivers it
//! at passive level, so it rides along at each thread's next turn and never
//! wakes one. A child thread is not told (its parent hears for it), and the
//! job whose act the notice records is not told either. Two producers mint
//! one: Cairn's rebuild announcement, and a writer's append to
//! `cairn://p/<project>/all`. See `docs/wakes.md`, "Project-wide notices".

use serde_json::Value;

/// The fact source a project-wide notice is minted on.
pub const PROJECT_NOTICE: &str = "project_notice";

/// The kind of a notice announcing that Cairn was rebuilt.
pub const REBUILD_NOTICE_KIND: &str = "rebuild";

/// The kind of a notice a writer sent through `cairn://p/<project>/all`.
pub use cairn_attention::message_render::BROADCAST_NOTICE_KIND;

/// A notice owed to every open top-level thread of one project.
pub struct ProjectNotice<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    /// What happened, as a short label: [`REBUILD_NOTICE_KIND`] or
    /// [`BROADCAST_NOTICE_KIND`].
    pub kind: &'a str,
    /// Unique per notice: minting the same identity twice is one fact.
    pub identity: String,
    /// The line each thread reads.
    pub summary: String,
    /// Who sent a broadcast: a thread's canonical URI, or `operator`. `None`
    /// for a notice Cairn raised.
    pub author: Option<String>,
    pub detail_uri: Option<String>,
    /// The job whose act this notice records, which its own thread is never
    /// told about.
    pub actor_job_id: Option<&'a str>,
}

/// Mint one fact addressed to the project, and nothing else. Returns the row
/// id, or `None` when the log already holds this identity.
pub async fn notify_project(
    orch: &crate::orchestrator::Orchestrator,
    notice: ProjectNotice<'_>,
) -> Result<Option<i64>, String> {
    let project_uri = cairn_uri::build_project_all_uri(notice.project_key);
    let mut fields = std::collections::BTreeMap::from([
        (
            "project".to_string(),
            Value::String(notice.project_key.to_string()),
        ),
        ("audience".to_string(), Value::String(project_uri.clone())),
        ("kind".to_string(), Value::String(notice.kind.to_string())),
        ("text".to_string(), Value::String(notice.summary.clone())),
    ]);
    if let Some(author) = &notice.author {
        fields.insert("author".to_string(), Value::String(author.clone()));
    }
    if let Some(detail) = &notice.detail_uri {
        fields.insert("detailUri".to_string(), Value::String(detail.clone()));
    }
    crate::routes::mint(
        orch,
        crate::routes::Mint {
            fact: crate::routes::RouteFact {
                source: PROJECT_NOTICE.to_string(),
                identity: notice.identity,
                fields,
                origin: None,
                summary: Some(notice.summary),
                route_provenance: None,
            },
            record_ref: notice.detail_uri.unwrap_or(project_uri),
            record_id: None,
            project_id: Some(notice.project_id),
            presence: crate::routes::log::operator_presence().await,
            actor_job_id: notice.actor_job_id,
        },
    )
    .await
}
