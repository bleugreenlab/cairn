//! The one place a bucket call is authorized.
//!
//! Every service method calls [`authorize`] with the place it touches (the
//! bucket's or one path's canonical URI), the action, and for a write the
//! exact mutation. Callers never decide authority themselves, so the body
//! below is the whole policy, and cairn/9600 (thread-scoped grants and their
//! matcher) replaces it without changing any caller.
//!
//! Until then the body admits exactly the owner rule 9600 starts from: a run
//! acting for the bucket's owning thread (its session, or a task it spawned at
//! any depth) may read and write the bucket, and the verified desktop operator
//! may delete the bucket itself. Everything else is refused, and every refusal
//! leaves an `object_grant_events` `refused` row.

use cairn_common::authorization::{AuthorityAction, AuthorityMutation, AuthorityPlace};

use crate::orchestrator::Orchestrator;

use super::events::{self, EventKind, GrantEvent, GrantScope};
use super::{Bucket, BucketActor, BucketError};

/// What is being authorized: the place, the action and the mutation, with
/// the grant attempt a refusal is journaled under.
pub(crate) struct Ask<'a> {
    pub bucket: &'a Bucket,
    pub path: Option<&'a str>,
    pub action: AuthorityAction,
    pub mutation: Option<AuthorityMutation>,
    /// The upload lease or download this call would mint or commit.
    pub grant_id: &'a str,
    pub scope: &'a GrantScope,
}

pub(crate) async fn authorize(
    orch: &Orchestrator,
    actor: &BucketActor,
    ask: Ask<'_>,
) -> Result<(), BucketError> {
    let place = AuthorityPlace::Resource {
        canonical_uri: match ask.path {
            Some(path) => ask.bucket.path_uri(path),
            None => ask.bucket.uri(),
        },
    };
    // cairn/9600 replaces this body with its grant matcher over `place`,
    // `ask.action` and `ask.mutation`.
    let owner = actor.acting_thread_id() == Some(ask.bucket.thread_id.as_str());
    let operator_deletes_bucket = actor.is_operator()
        && ask.path.is_none()
        && ask.action == AuthorityAction::Write
        && ask.mutation == Some(AuthorityMutation::Delete);
    if owner || operator_deletes_bucket {
        return Ok(());
    }
    let AuthorityPlace::Resource { canonical_uri } = &place else {
        unreachable!("bucket places are resources");
    };
    let verb = match (ask.action, ask.mutation) {
        (AuthorityAction::Read, _) => "read",
        (_, Some(AuthorityMutation::Create)) => "create",
        (_, Some(AuthorityMutation::Update)) => "update",
        (_, Some(AuthorityMutation::Delete)) => "delete",
        _ => "write",
    };
    let reason = format!(
        "{} may not {verb} {canonical_uri}: only runs acting for {} (its own session or a task it spawned) use its buckets, and the operator may delete a bucket from the desktop. Ask that thread to do this; grants to other principals are not available yet (cairn/9600).",
        actor.describe(),
        ask.bucket.thread_uri,
    );
    events::record(
        orch,
        GrantEvent {
            kind: EventKind::Refused,
            grant_id: ask.grant_id,
            principal: actor.principal(),
            scope: ask.scope,
            expires_at: None,
            reason: Some("not_authorized"),
            bytes: None,
        },
    )
    .await;
    Err(BucketError::Refused(reason))
}
