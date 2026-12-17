use std::collections::HashMap;
use std::sync::Mutex;

use cairn_common::buckets::BucketPath;
use sha2::{Digest, Sha256};

use super::events::{self, EventKind, GrantEvent, GrantScope};
use super::{now_ms, BucketActor, BucketError, BucketService, PRESIGN_TTL_SECS};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TicketTarget {
    Download { bucket_id: String, path: BucketPath },
    Upload { upload_id: String },
}

impl TicketTarget {
    pub fn method(&self) -> &'static str {
        match self {
            Self::Download { .. } => "GET",
            Self::Upload { .. } => "PUT",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Ticket {
    pub grant_id: String,
    pub actor: BucketActor,
    pub target: TicketTarget,
    expires_at: i64,
}

pub struct MintedTicket {
    pub url: String,
    pub token: String,
}

#[derive(Default)]
pub(crate) struct Tickets {
    by_hash: Mutex<HashMap<String, Ticket>>,
}

fn hash(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}

impl Tickets {
    fn insert(&self, token: &str, ticket: Ticket) {
        let mut map = self
            .by_hash
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = now_ms();
        map.retain(|_, held| held.expires_at > now);
        map.insert(hash(token), ticket);
    }

    // WHY: the token is removed before its grant and method are checked: a bearer
    // token shown in the wrong place is not trusted again.
    pub(crate) fn redeem(&self, token: &str, grant_id: &str, method: &str) -> Option<Ticket> {
        let ticket = self
            .by_hash
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&hash(token))?;
        (ticket.grant_id == grant_id
            && ticket.target.method() == method
            && ticket.expires_at > now_ms())
        .then_some(ticket)
    }
}

impl BucketService<'_> {
    pub async fn local_transfer_ticket(
        &self,
        actor: &BucketActor,
        grant_id: &str,
        target: TicketTarget,
        scope_uri: &str,
    ) -> Result<MintedTicket, BucketError> {
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let expires_at = now_ms() + (PRESIGN_TTL_SECS as i64) * 1000;
        let method = target.method();
        let scope = GrantScope {
            bucket_id: match &target {
                TicketTarget::Download { bucket_id, .. } => bucket_id.clone(),
                TicketTarget::Upload { .. } => String::new(),
            },
            bucket_uri: scope_uri.to_string(),
            path: match &target {
                TicketTarget::Download { path, .. } => Some(path.as_str().to_string()),
                TicketTarget::Upload { .. } => None,
            },
            method,
            sha256: None,
            size: None,
        };
        self.store.tickets().insert(
            &token,
            Ticket {
                grant_id: grant_id.to_string(),
                actor: actor.clone(),
                target,
                expires_at,
            },
        );
        events::record(
            self.orch,
            GrantEvent {
                kind: EventKind::Issued,
                grant_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: Some(expires_at / 1000),
                reason: Some("local_ticket"),
                bytes: None,
            },
        )
        .await;
        Ok(MintedTicket {
            url: format!(
                "http://127.0.0.1:{}/api/buckets/transfers/{grant_id}",
                cairn_common::paths::runner_port()
            ),
            token,
        })
    }

    pub fn redeem_ticket(&self, token: &str, grant_id: &str, method: &str) -> Option<Ticket> {
        self.store.tickets().redeem(token, grant_id, method)
    }

    pub async fn serve_ticket_get(
        &self,
        ticket: &Ticket,
    ) -> Result<
        (
            u64,
            impl futures_util::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send,
        ),
        BucketError,
    > {
        let TicketTarget::Download { bucket_id, path } = &ticket.target else {
            return Err(BucketError::Invalid("this ticket uploads; PUT it".into()));
        };
        let (entry, stream) = self.local_get(&ticket.actor, bucket_id, path).await?;
        use futures_util::StreamExt;
        let size = u64::try_from(entry.size_bytes).unwrap_or_default();
        Ok((
            size,
            stream.map(|chunk| chunk.map_err(|error| std::io::Error::other(error.to_string()))),
        ))
    }

    pub async fn serve_ticket_put<S, E>(&self, ticket: &Ticket, body: S) -> Result<(), BucketError>
    where
        S: futures_util::Stream<Item = Result<bytes::Bytes, E>> + Send + 'static,
        E: std::fmt::Display + Send + 'static,
    {
        let TicketTarget::Upload { upload_id } = &ticket.target else {
            return Err(BucketError::Invalid("this ticket downloads; GET it".into()));
        };
        use futures_util::StreamExt;
        let stream: cairn_storage::backend::ByteStream = Box::pin(body.map(|chunk| {
            chunk.map_err(|error| {
                log::debug!("buckets: an upload body failed mid-stream: {error}");
                cairn_storage::backend::StorageError::InputStream
            })
        }));
        self.local_put(&ticket.actor, upload_id, stream).await
    }
}
