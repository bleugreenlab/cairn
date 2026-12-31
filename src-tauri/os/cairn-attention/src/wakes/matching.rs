use cairn_db::turso::params;

use crate::push::Wake;
use crate::storage::LocalDb;

use super::store::list_subscriptions_for_job;
use super::types::*;

pub async fn mute_downgrade(
    db: &LocalDb,
    recipient_job_id: &str,
    source_kind: &str,
    source_ref: Option<&str>,
    fact_kind: &str,
    requested: Wake,
) -> Result<Wake, String> {
    if requested != Wake::Wake {
        return Ok(requested);
    }
    let recipient_job_id = recipient_job_id.to_string();
    let source_kind = source_kind.to_string();
    let source_ref = source_ref.map(str::to_string);
    let fact_kind = fact_kind.to_string();
    db.read(|conn| {
        let recipient_job_id = recipient_job_id.clone();
        let source_kind = source_kind.clone();
        let source_ref = source_ref.clone();
        let fact_kind = fact_kind.clone();
        Box::pin(async move {
            mute_downgrade_conn(
                conn,
                &recipient_job_id,
                &source_kind,
                source_ref.as_deref(),
                &fact_kind,
                requested,
            )
            .await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn mute_downgrade_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipient_job_id: &str,
    source_kind: &str,
    source_ref: Option<&str>,
    fact_kind: &str,
    requested: Wake,
) -> crate::storage::DbResult<Wake> {
    if requested != Wake::Wake {
        return Ok(requested);
    }
    let subscriptions =
        super::store::list_subscriptions_for_job_conn(conn, recipient_job_id).await?;
    let muted = best_matching_subscription(subscriptions, source_kind, source_ref, fact_kind)
        .is_some_and(|sub| sub.state == WakeSubscriptionState::Muted);
    Ok(if muted { Wake::Passive } else { requested })
}

// WHY: read live, not from a push's stored wake level, so a mute applies to
// asks already outstanding; only the job's own rows count.
pub async fn issue_watch_stood_down(
    db: &LocalDb,
    job_id: &str,
    issue_uri: &str,
    fact_kind: &str,
) -> Result<bool, String> {
    let job_id = job_id.to_string();
    let issue_uri = issue_uri.to_string();
    let fact_kind = fact_kind.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        let issue_uri = issue_uri.clone();
        let fact_kind = fact_kind.clone();
        Box::pin(
            async move { issue_watch_stood_down_conn(conn, &job_id, &issue_uri, &fact_kind).await },
        )
    })
    .await
    .map_err(|error| format!("Failed to list wake subscriptions: {error}"))
}

pub async fn issue_watch_stood_down_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    issue_uri: &str,
    fact_kind: &str,
) -> crate::storage::DbResult<bool> {
    let issue_uri = cairn_uri::canonicalize_uri_identity(issue_uri);
    let subscriptions = super::store::list_subscriptions_for_job_conn(conn, job_id).await?;
    Ok(best_matching_subscription(
        subscriptions,
        SOURCE_KIND_ISSUE,
        Some(&issue_uri),
        fact_kind,
    )
    .is_some_and(|sub| {
        matches!(
            sub.state,
            WakeSubscriptionState::Muted | WakeSubscriptionState::Unsubscribed
        )
    }))
}

pub async fn matching_subscription(
    db: &LocalDb,
    job_id: &str,
    source_kind: &str,
    source_ref: Option<&str>,
    fact_kind: &str,
) -> Result<Option<WakeSubscription>, String> {
    let subscriptions = list_subscriptions_for_job(db, job_id).await?;
    Ok(best_matching_subscription(
        subscriptions,
        source_kind,
        source_ref,
        fact_kind,
    ))
}

pub async fn subscriptions_for_source(
    db: &LocalDb,
    source_kind: &str,
    source_ref: Option<&str>,
) -> Result<Vec<WakeSubscription>, String> {
    let standing_watch = i64::from(unscoped_row_is_a_standing_watch(source_kind));
    let source_kind = source_kind.to_string();
    let source_ref = source_ref.map(cairn_uri::canonicalize_uri_identity);
    db.read(move |conn| {
        let source_kind = source_kind.clone();
        let source_ref = source_ref.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, job_id, source_kind, source_ref, fact_kinds_json, state,
                            mute_until_kind, mute_until_ref, created_by, created_at, updated_at,
                            one_shot, match_phrase
                     FROM wake_subscriptions
                     WHERE source_kind = ?1
                       AND (COALESCE(source_ref, '') = COALESCE(?2, '')
                            OR (?3 = 1 AND source_ref IS NULL))
                     ORDER BY job_id ASC, created_at ASC, id ASC",
                    params![source_kind.as_str(), source_ref.as_deref(), standing_watch],
                )
                .await?;
            let mut subscriptions = Vec::new();
            while let Some(row) = rows.next().await? {
                subscriptions.push(subscription_from_row(&row)?);
            }
            Ok(subscriptions)
        })
    })
    .await
    .map_err(|error| format!("Failed to list matching wake subscriptions: {error}"))
}

pub(crate) fn best_matching_subscription(
    subscriptions: Vec<WakeSubscription>,
    source_kind: &str,
    source_ref: Option<&str>,
    fact_kind: &str,
) -> Option<WakeSubscription> {
    subscriptions
        .into_iter()
        .filter(|sub| {
            sub.source_kind == source_kind
                && (sub.source_ref.as_deref() == source_ref
                    || (sub.source_ref.is_none()
                        && unscoped_row_is_a_standing_watch(&sub.source_kind)))
                && subscription_accepts_fact(sub, fact_kind)
        })
        .max_by_key(subscription_match_score)
}

pub fn subscription_accepts_fact(sub: &WakeSubscription, fact_kind: &str) -> bool {
    sub.fact_kinds
        .as_ref()
        .map(|kinds| {
            kinds
                .iter()
                .any(|subscription_kind| fact_kind_matches(subscription_kind, fact_kind))
        })
        .unwrap_or(true)
}

fn fact_kind_matches(subscription_kind: &str, event_kind: &str) -> bool {
    subscription_kind == event_kind
        || (subscription_kind == "review" && REVIEW_LEGACY_FACT_KINDS.contains(&event_kind))
        || (event_kind == "review" && REVIEW_LEGACY_FACT_KINDS.contains(&subscription_kind))
}

fn subscription_match_score(sub: &WakeSubscription) -> (i32, i32, i32, i64) {
    let creator_score = if matches!(sub.created_by.as_str(), "system" | CREATED_BY_DERIVED) {
        0
    } else {
        1
    };
    let ref_specificity_score = if sub.source_ref.is_some() { 1 } else { 0 };
    let fact_specificity_score = match &sub.fact_kinds {
        Some(kinds) => 10_000i32.saturating_sub(kinds.len() as i32),
        None => 5_000,
    };
    (
        creator_score,
        ref_specificity_score,
        fact_specificity_score,
        sub.updated_at,
    )
}
