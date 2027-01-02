use cairn_db::turso::params;
use cairn_domain::Wake;
use cairn_uri::parse_uri;
use uuid::Uuid;

use crate::storage::{DbError, DbResult, LocalDb, RowExt};

use super::model::{now_ts, Boundary};

pub async fn has_push_identity(db: &LocalDb, recipient: &str, key: &str) -> DbResult<bool> {
    let recipient = recipient.to_string();
    let key = cairn_uri::canonicalize_uri_identity(key);
    db.read(|conn| {
        let recipient = recipient.clone();
        let key = key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM attention_pushes WHERE recipient=?1 AND key=?2 LIMIT 1",
                    params![recipient.as_str(), key.as_str()],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
}

pub async fn push(
    db: &LocalDb,
    recipient: &str,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
) -> DbResult<(String, Wake)> {
    push_with_fingerprint(db, recipient, content_ref, wake, boundary, key, None).await
}

pub(crate) async fn source_mute_downgrade(
    db: &LocalDb,
    recipient: &str,
    key: &str,
    requested: Wake,
) -> DbResult<Wake> {
    if requested != Wake::Wake {
        return Ok(requested);
    }
    let Some((prefix, source_uri)) = key.split_once(':') else {
        return Ok(requested);
    };
    let (source_kind, fact_kind) = match prefix {
        "review" | "question" | "permission" | "resolved" => (SOURCE_KIND_ISSUE, prefix),
        "turn-checks" => ("condition", "checks_settled"),
        crate::push::CHILD_STALL_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_STALLED)
        }
        crate::push::CHILD_UNRESUMED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNRESUMED)
        }
        crate::push::CHILD_UNOWNED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNOWNED)
        }
        crate::push::CHILD_UNHANDED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNHANDED)
        }
        crate::push::CHILD_UNPLACED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNPLACED)
        }
        _ => return Ok(requested),
    };
    let source_ref = if source_kind == SOURCE_KIND_ISSUE {
        match issue_uri_of_push_key(key) {
            Some(issue_uri) => issue_uri,
            None => return Ok(requested),
        }
    } else {
        source_uri.to_string()
    };
    crate::wakes::mute_downgrade(
        db,
        recipient,
        source_kind,
        Some(source_ref.as_str()),
        fact_kind,
        requested,
    )
    .await
    .map_err(DbError::Row)
}

const SOURCE_KIND_ISSUE: &str = "issue";

pub(super) fn issue_uri_of_push_key(key: &str) -> Option<String> {
    let (_, suffix) = key.split_once(':')?;
    let parsed = parse_uri(suffix)?;
    let project = parsed.project().map(cairn_uri::canonical_project)?;
    Some(cairn_uri::build_issue_uri(&project, parsed.issue_number()?))
}

pub async fn push_with_fingerprint(
    db: &LocalDb,
    recipient: &str,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
    fingerprint: Option<&str>,
) -> DbResult<(String, Wake)> {
    let wake = source_mute_downgrade(db, recipient, key, wake).await?;
    let recipient = recipient.to_string();
    let content_ref = cairn_uri::canonicalize_uri_identity(content_ref);
    let key = cairn_uri::canonicalize_uri_identity(key);
    let fingerprint = fingerprint.map(|s| s.to_string());
    db.write(|conn| {
        let recipient = recipient.clone();
        let content_ref = content_ref.clone();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(async move {
            push_fingerprinted_conn(
                conn,
                &recipient,
                &content_ref,
                wake,
                boundary,
                &key,
                fingerprint.as_deref(),
                false,
            )
            .await?
            .ok_or_else(|| DbError::Row("push unexpectedly deduplicated".into()))
        })
    })
    .await
}

pub async fn push_review_with_fingerprint(
    db: &LocalDb,
    issue_id: &str,
    recipient: &str,
    content_ref: &str,
    key: &str,
    fingerprint: &str,
) -> DbResult<Option<(String, Wake)>> {
    let wake = source_mute_downgrade(db, recipient, key, Wake::Wake).await?;
    let issue_id = issue_id.to_string();
    let recipient = recipient.to_string();
    let content_ref = content_ref.to_string();
    let key = key.to_string();
    let fingerprint = fingerprint.to_string();
    db.write(|conn| {
        let issue_id = issue_id.clone();
        let recipient = recipient.clone();
        let content_ref = content_ref.clone();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(async move {
            let eligible = review_issue_eligible_conn(conn, &issue_id).await?;
            if eligible == 0 {
                return Ok(None);
            }
            push_fingerprinted_conn(
                conn,
                &recipient,
                &content_ref,
                wake,
                Boundary::Event,
                &key,
                Some(&fingerprint),
                false,
            )
            .await
        })
    })
    .await
}

pub(crate) async fn review_issue_eligible_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<u64> {
    // WHY: BEGIN CONCURRENT reads do not conflict with resolution; this no-op
    // write on the issue row makes a racing resolution conflict, so one retries.
    Ok(conn
        .execute(
            concat!(
                "UPDATE issues SET status = status
          WHERE id = ?1 AND status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            (issue_id,),
        )
        .await?)
}

#[allow(clippy::too_many_arguments)]
pub async fn push_fingerprinted_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipient: &str,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
    fingerprint: Option<&str>,
    deduplicate: bool,
) -> DbResult<Option<(String, Wake)>> {
    let canonical_content_ref = cairn_uri::canonicalize_uri_identity(content_ref);
    let content_ref = canonical_content_ref.as_str();
    let canonical_key = cairn_uri::canonicalize_uri_identity(key);
    let key = canonical_key.as_str();
    let now = now_ts();
    let id = Uuid::new_v4().to_string();
    if deduplicate {
        let mut rows = conn
            .query(
                "SELECT 1 FROM attention_pushes
             WHERE recipient=?1 AND key=?2 AND fingerprint=?3 LIMIT 1",
                params![recipient, key, fingerprint],
            )
            .await?;
        if rows.next().await?.is_some() {
            return Ok(None);
        }
    }
    // WHY: Turso rejects an ON CONFLICT upsert keyed on a partial unique index,
    // so supersession is an UPDATE then an INSERT inside one serialized write.
    let updated = conn
        .execute(
            "UPDATE attention_pushes
                     SET content_ref=?1, wake=?2, boundary=?3, created_at=?4, fingerprint=?5,
                         generation=generation + 1
                     WHERE recipient=?6 AND key=?7
                       AND delivered_event_id IS NULL AND retired_at IS NULL",
            params![
                content_ref,
                wake.as_str(),
                boundary.as_str(),
                now,
                fingerprint,
                recipient,
                key
            ],
        )
        .await?;
    if updated == 0 {
        conn.execute(
            "INSERT INTO attention_pushes
                       (id, recipient, content_ref, wake, boundary, key, created_at, fingerprint)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                id.as_str(),
                recipient,
                content_ref,
                wake.as_str(),
                boundary.as_str(),
                key,
                now,
                fingerprint
            ],
        )
        .await?;
    }
    let mut rows = conn
        .query(
            "SELECT id FROM attention_pushes
                     WHERE recipient=?1 AND key=?2
                       AND delivered_event_id IS NULL AND retired_at IS NULL
                     LIMIT 1",
            params![recipient, key],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("push row missing after upsert".into()))?;
    Ok(Some((row.text(0)?, wake)))
}

pub async fn latest_push_fingerprint(
    db: &LocalDb,
    recipient: &str,
    key: &str,
) -> DbResult<Option<Option<String>>> {
    let recipient = recipient.to_string();
    let key = key.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        let key = key.clone();
        Box::pin(async move {
            // WHY: created_at has whole-second precision; rowid breaks ties in
            // insertion order, which the UUID primary key does not.
            let mut rows = conn
                .query(
                    "SELECT fingerprint FROM attention_pushes
                     WHERE recipient=?1 AND key=?2
                     ORDER BY created_at DESC, rowid DESC
                     LIMIT 1",
                    params![recipient.as_str(), key.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.opt_text(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
}
