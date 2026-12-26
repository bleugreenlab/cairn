use serde_json::Value;

pub const PROJECT_NOTICE: &str = "project_notice";

pub const REBUILD_NOTICE_KIND: &str = "rebuild";
pub const CHECK_CONFIG_NOTICE_KIND: &str = "check configuration";

pub use cairn_attention::message_render::BROADCAST_NOTICE_KIND;

pub struct ProjectNotice<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub kind: &'a str,
    pub identity: String,
    pub summary: String,
    pub author: Option<String>,
    pub detail_uri: Option<String>,
    pub actor_job_id: Option<&'a str>,
}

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
