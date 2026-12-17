use cairn_db::turso::params;

use crate::push::Wake;
use crate::storage::LocalDb;

use super::store::list_subscriptions_for_job;
use super::types::*;

/// The single mute rule, applied at push creation (CAIRN-1900). When the
/// recipient holds an active **mute** on the push's source, a requested `Wake`
/// is downgraded to `Passive` so the push never wakes the idle recipient and
/// instead rides along on its next run — the ride-along *is* the re-engagement
/// digest, collapsed by supersede-by-key, with no `suppressed_wakes` row ever
/// written. `Interrupt` is never downgraded and `Passive` is already the lowest
/// level, so both short-circuit without a query. Reuses the same
/// `matching_subscription` resolution every other routing decision uses.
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

/// Apply the same source mute rule inside the transaction that stores the push.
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

/// Whether `job_id` has explicitly stood down from an issue's facts of
/// `fact_kind` — a `muted` or `unsubscribed` subscription of its own on that
/// issue.
///
/// The mute half of answerability (CAIRN-4732), read LIVE rather than off a
/// push's stored wake level. Muting a child is the thread role's explicit
/// hand-off gesture — "this one is in the user's hands" — so it has to take
/// effect on the asks already outstanding, not only on the next one minted.
///
/// Only the job's OWN rows count. A parent watching a child through the derived
/// parent-axis watch (CAIRN-3293) has no row here and is therefore not stood
/// down, which is correct: it never said anything about this child, so it is
/// still answerable for it.
pub async fn issue_watch_stood_down(
    db: &LocalDb,
    job_id: &str,
    issue_uri: &str,
    fact_kind: &str,
) -> Result<bool, String> {
    let issue_uri = cairn_uri::canonicalize_uri_identity(issue_uri);
    Ok(
        matching_subscription(db, job_id, SOURCE_KIND_ISSUE, Some(&issue_uri), fact_kind)
            .await?
            .is_some_and(|sub| {
                matches!(
                    sub.state,
                    WakeSubscriptionState::Muted | WakeSubscriptionState::Unsubscribed
                )
            }),
    )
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

/// Every persisted subscription on one source, unfiltered by fact kind and
/// ungrouped. A ref-less row of a standing-watch kind watches every reference of
/// that kind, so it is included for any reference of it — see
/// [`unscoped_row_is_a_standing_watch`].
///
/// The query is already narrowed to a single `source_kind`, so whether its
/// ref-less rows are standing watches is settled before the statement runs.
/// Deciding it in Rust and binding the verdict keeps that rule stated once
/// rather than restated as a kind list inside the SQL, where a newly added kind
/// would silently fail to match instead of failing to compile.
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

/// The one subscription that governs `fact_kind` on a source for one
/// recipient: the most specific row a node chose for itself.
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

/// Whether a subscription's fact scope admits `fact_kind`. A row with no
/// `fact_kinds` watches every fact on its source.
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
    // A default (seeded or derived) loses to anything a node chose for itself.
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
