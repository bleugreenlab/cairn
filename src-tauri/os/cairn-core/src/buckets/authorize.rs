use cairn_common::authorization::{
    AuthorityAction, AuthorityDecision, AuthorityMutation, AuthorityRequest,
};
use cairn_common::bucket_place::BucketAct;

use crate::authorization;
use crate::orchestrator::Orchestrator;

use super::events::{self, EventKind, GrantEvent, GrantScope};
use super::{Bucket, BucketActor, BucketError};

pub(crate) struct Ask<'a> {
    pub bucket: &'a Bucket,
    pub path: &'a [String],
    pub action: AuthorityAction,
    pub mutation: Option<AuthorityMutation>,
    pub grant_id: &'a str,
    pub scope: &'a GrantScope,
}

pub(crate) fn act_of(
    action: AuthorityAction,
    mutation: Option<AuthorityMutation>,
) -> Result<BucketAct, BucketError> {
    match (action, mutation) {
        (AuthorityAction::Read, _) => Ok(BucketAct::Read),
        (_, Some(AuthorityMutation::Create)) => Ok(BucketAct::Create),
        (_, Some(AuthorityMutation::Update)) => Ok(BucketAct::Update),
        (_, Some(AuthorityMutation::Delete)) => Ok(BucketAct::Delete),
        _ => Err(BucketError::Invalid(
            "a bucket write states whether it creates, updates or deletes".into(),
        )),
    }
}

pub(crate) async fn authorize(
    orch: &Orchestrator,
    actor: &BucketActor,
    ask: Ask<'_>,
) -> Result<Option<String>, BucketError> {
    decide(orch, actor, ask, true, None, false).await
}

pub(crate) async fn authorize_commit(
    orch: &Orchestrator,
    actor: &BucketActor,
    ask: Ask<'_>,
    held_grant: Option<&str>,
) -> Result<(), BucketError> {
    decide(orch, actor, ask, false, held_grant, false)
        .await
        .map(|_| ())
}

pub(crate) async fn authorize_multipart(
    orch: &Orchestrator,
    actor: &BucketActor,
    ask: Ask<'_>,
    held_grant: Option<&str>,
) -> Result<(), BucketError> {
    decide(orch, actor, ask, false, held_grant, true)
        .await
        .map(|_| ())
}

async fn decide(
    orch: &Orchestrator,
    actor: &BucketActor,
    ask: Ask<'_>,
    consume: bool,
    held_grant: Option<&str>,
    require_original: bool,
) -> Result<Option<String>, BucketError> {
    let place = ask.bucket.place(ask.path)?;
    let act = act_of(ask.action, ask.mutation)?;
    let address = ask.bucket.address_at(ask.path);
    let summary = format!("{} {address}", act.as_str());

    if actor.is_operator() {
        let allowed = act == BucketAct::Read || (act == BucketAct::Delete && ask.path.is_empty());
        if allowed {
            let request = match act.mutation() {
                Some(mutation) => {
                    AuthorityRequest::new(place.scope(act.action()), mutation, summary)
                }
                None => AuthorityRequest::read(place.scope(act.action()), summary),
            };
            authorization::journal_operator_act(
                &orch.db.local,
                &request,
                actor.appearance().clone(),
            )
            .await
            .map_err(|error| {
                BucketError::Unavailable(format!(
                    "the operator's act could not be journaled, so it was not done: {error}"
                ))
            })?;
            return Ok(None);
        }
        let reason = format!(
            "the desktop operator may read {address} and delete a bucket, but may not {} it: \
             writing a bucket is its thread's act, or a run's that holds a grant there",
            act.as_str()
        );
        return Err(refuse(orch, actor, &ask, reason).await);
    }

    let Some(run) = actor.run() else {
        return Err(refuse(orch, actor, &ask, "no run acts here".into()).await);
    };
    let facts = authorization::holder::holder_facts_for_run(orch, &run.run_id)
        .await
        .map_err(BucketError::Refused)?;
    let request = match AuthorityRequest::bucket(&place, act, facts, summary) {
        Ok(request) => request,
        Err(error) => return Err(refuse(orch, actor, &ask, error).await),
    };
    let authority = actor
        .authority()
        .ok_or_else(|| BucketError::Refused("this run's authority could not be resolved".into()))?;
    if let Some(grant_id) = held_grant {
        if let Some(grant) = authorization::get_grant(&orch.db.local, grant_id)
            .await
            .map_err(BucketError::Unavailable)?
        {
            let once = matches!(
                grant.lifetime,
                cairn_common::authorization::AuthorityLifetime::Once { .. }
            );
            if (once || require_original) && grant.revoked_at.is_none() && grant.lapsed_at.is_none()
            {
                let unspent = cairn_common::authorization::AuthorityGrant {
                    consumed_at: if once { None } else { grant.consumed_at },
                    ..grant
                };
                if unspent.matches(&request, &authority.context, chrono::Utc::now().timestamp()) {
                    return Ok(Some(unspent.id));
                }
            }
        }
    }
    if require_original && held_grant.is_some() {
        return Err(refuse(
            orch,
            actor,
            &ask,
            "the original upload grant no longer covers this lease".into(),
        )
        .await);
    }
    let decision = if consume {
        authorization::authorize_recorded(authority, &request)
            .await
            .map(|(decision, _)| decision)
    } else {
        authorization::gate(authority, &request).await
    }
    .map_err(BucketError::Unavailable)?;
    match decision {
        AuthorityDecision::Direct => Ok(None),
        AuthorityDecision::AllowedByGrant { .. } if require_original => Err(refuse(
            orch,
            actor,
            &ask,
            "the original direct authority no longer covers this upload".into(),
        )
        .await),
        AuthorityDecision::AllowedByGrant { grant_id, .. } => Ok(Some(grant_id)),
        AuthorityDecision::ApprovalRequired(reason) => Err(BucketError::ApprovalRequired(
            authorization::refusal_message(&request, reason),
        )),
        AuthorityDecision::Forbidden(reason) => {
            let message = authorization::refusal_message(&request, reason);
            Err(refuse(orch, actor, &ask, message).await)
        }
    }
}

impl super::BucketService<'_> {
    pub async fn authority_request(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &[String],
        act: BucketAct,
    ) -> Result<Option<AuthorityRequest>, BucketError> {
        let Some(run) = actor.run() else {
            return Ok(None);
        };
        let bucket = super::load_live_bucket(self.db(), bucket_id).await?;
        let place = bucket.place(path)?;
        let facts = authorization::holder::holder_facts_for_run(self.orch, &run.run_id)
            .await
            .map_err(BucketError::Refused)?;
        let summary = format!("{} {}", act.as_str(), bucket.address_at(path));
        AuthorityRequest::bucket(&place, act, facts, summary)
            .map(Some)
            .map_err(BucketError::Refused)
    }
}

async fn refuse(
    orch: &Orchestrator,
    actor: &BucketActor,
    ask: &Ask<'_>,
    reason: String,
) -> BucketError {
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
    BucketError::Refused(format!("{} may not do this: {reason}", actor.describe()))
}
