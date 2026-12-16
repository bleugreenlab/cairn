//! The `object_grant_events` rows bucket transfers leave.
//!
//! A bucket grant is an upload lease or a download: `issued` when the
//! orchestrator mints it, `refused` when a mint or a commit is refused, and
//! `served` only when the orchestrator streams the bytes itself (local
//! installs). A direct S3 GET through a presigned URL is not observable here
//! and leaves no `served` row. Every row is the orchestrator's own act
//! (`first_hand`). They are written directly rather than through the object
//! mirror's droppable queue, so an `issued` row exists for every grant the
//! service returns.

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
}

impl EventKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Issued => "issued",
            Self::Refused => "refused",
            Self::Served => "served",
        }
    }
}

/// What a bucket grant is for, as `scope_json` carries it.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrantScope {
    pub bucket_id: String,
    pub bucket_uri: String,
    pub path: Option<String>,
    /// `PUT` for a staged upload, `BIND` for a lease whose blob the bucket
    /// already holds (nothing is transferred), `GET` for a download and
    /// `DELETE` for a refused delete.
    pub method: &'static str,
    pub sha256: Option<String>,
    pub size: Option<u64>,
}

pub(crate) struct GrantEvent<'a> {
    pub kind: EventKind,
    /// The upload lease's id, or a download's own id.
    pub grant_id: &'a str,
    pub principal: &'a PrincipalRef,
    pub scope: &'a GrantScope,
    /// Unix seconds.
    pub expires_at: Option<i64>,
    pub reason: Option<&'a str>,
    pub bytes: Option<u64>,
}

/// Append `event`. A row that cannot be written is logged: the act it
/// records has already been decided.
pub(crate) async fn record(orch: &Orchestrator, event: GrantEvent<'_>) {
    let principal_json =
        |principal: &PrincipalRef| serde_json::to_string(principal).unwrap_or_default();
    let values = vec![
        text(event.grant_id),
        text(event.kind.as_str()),
        Value::Text(principal_json(&orch.object_grant_issuer())),
        text("first_hand"),
        Value::Text(principal_json(event.principal)),
        opt_text(serde_json::to_string(event.scope).ok().as_deref()),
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
