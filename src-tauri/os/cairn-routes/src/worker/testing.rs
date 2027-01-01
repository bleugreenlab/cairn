pub use cairn_core::routes::fixture::*;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::FactRow;

use super::EventLogPolicy;

use cairn_core::routes::{Mint, Presence, RouteFact};
use std::collections::BTreeMap;

pub fn github_fact(comment: u64) -> RouteFact {
    RouteFact {
        source: "github_comment".into(),
        identity: format!("github-comment:{comment}"),
        fields: BTreeMap::from([
            ("project".into(), serde_json::json!("cairn")),
            (
                "url".into(),
                serde_json::json!(format!(
                    "https://github.com/o/r/issues/1#issuecomment-{comment}"
                )),
            ),
            ("title".into(), serde_json::json!("GitHub mention")),
            ("text".into(), serde_json::json!("@cairn please look")),
        ]),
        origin: None,
        summary: Some(format!("GitHub mention {comment}")),
        route_provenance: None,
    }
}

pub async fn mint_github(orch: &Orchestrator, comment: u64) -> Option<i64> {
    cairn_core::routes::mint(
        orch,
        Mint {
            record_ref: format!("https://github.com/o/r/issues/1#issuecomment-{comment}"),
            record_id: Some(comment.to_string()),
            fact: github_fact(comment),
            project_id: Some("p"),
            presence: Presence::Away,
            actor_job_id: None,
        },
    )
    .await
    .unwrap()
}

pub async fn row(db: &cairn_core_base::storage::LocalDb, id: i64) -> FactRow {
    cairn_core_base::storage::get_fact(db, id)
        .await
        .unwrap()
        .unwrap()
}

pub async fn route_pass(orch: &Orchestrator, policy: &EventLogPolicy) -> Result<usize, String> {
    super::route_pass(orch, policy).await
}
