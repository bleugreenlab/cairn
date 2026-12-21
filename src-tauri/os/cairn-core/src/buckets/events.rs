use cairn_common::identity::PrincipalRef;
use cairn_db::turso::Value;
use serde::Serialize;

use crate::orchestrator::Orchestrator;

use super::{int, opt_int, opt_text, text};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventKind {
    Issued,
    Refused,
    Served,
    Used,
}

impl EventKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Issued => "issued",
            Self::Refused => "refused",
            Self::Served => "served",
            Self::Used => "used",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrantScope {
    pub bucket_id: String,
    pub bucket_uri: String,
    pub path: Option<String>,
    pub method: &'static str,
    pub sha256: Option<String>,
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder: Option<GrantHolder>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantHolder {
    pub principal: PrincipalRef,
    pub executor_id: String,
    pub generation: u64,
}

pub(crate) struct GrantEvent<'a> {
    pub kind: EventKind,
    pub grant_id: &'a str,
    pub principal: &'a PrincipalRef,
    pub scope: &'a GrantScope,
    pub expires_at: Option<i64>,
    pub reason: Option<&'a str>,
    pub bytes: Option<u64>,
}

pub(crate) async fn record(orch: &Orchestrator, event: GrantEvent<'_>) {
    record_for_run(orch, event, None).await;
}

pub(crate) async fn record_for_run(
    orch: &Orchestrator,
    event: GrantEvent<'_>,
    run_id: Option<&str>,
) {
    let mut scope = serde_json::to_value(event.scope).unwrap_or_default();
    if let Some(run_id) = run_id {
        scope["runId"] = serde_json::Value::String(run_id.to_owned());
    }
    let principal_json =
        |principal: &PrincipalRef| serde_json::to_string(principal).unwrap_or_default();
    let values = vec![
        text(event.grant_id),
        text(event.kind.as_str()),
        Value::Text(principal_json(&orch.object_grant_issuer())),
        text("first_hand"),
        Value::Text(principal_json(event.principal)),
        opt_text(serde_json::to_string(&scope).ok().as_deref()),
        opt_int(event.expires_at),
        opt_text(event.reason),
        opt_int(
            event
                .bytes
                .map(|bytes| i64::try_from(bytes).unwrap_or(i64::MAX)),
        ),
        int(super::now_ms()),
    ];
    let written = orch
        .db
        .local
        .execute(
            "INSERT INTO object_grant_events
               (grant_id, kind, asserted_by_json, observed, principal_json, scope_json,
                expires_at, reason, bytes, occurred_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            values,
        )
        .await;
    if let Err(error) = written {
        log::warn!(
            "buckets: a {} grant event for {} was not written: {error}",
            event.kind.as_str(),
            event.grant_id
        );
    }
}
