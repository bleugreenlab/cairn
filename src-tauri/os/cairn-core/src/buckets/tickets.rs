use std::collections::HashMap;
use std::sync::Mutex;

use cairn_common::buckets::BucketPath;
use cairn_storage::signing::PresignedUrl;
use sha2::{Digest, Sha256};

use super::events::{self, EventKind, GrantEvent, GrantScope};
use super::{
    now_ms, BucketActor, BucketError, BucketService, Transfer, PRESIGNED_TICKET_TTL_MS,
    PRESIGN_TTL_SECS,
};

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

enum Redemption {
    Local,
    Multipart,
    Presigned(PresignedUrl),
    Executor {
        expected: Option<(String, u64)>,
        stream: bool,
    },
}

impl std::fmt::Debug for Redemption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Local => "local",
            Self::Multipart => "multipart",
            Self::Presigned(_) => "presigned",
            Self::Executor { .. } => "executor",
        })
    }
}

#[derive(Debug)]
pub struct Ticket {
    pub grant_id: String,
    pub actor: BucketActor,
    pub target: TicketTarget,
    redemption: Redemption,
    expires_at: i64,
}

pub struct MintedTicket {
    pub url: Option<String>,
    pub token: String,
}

fn refused_ticket() -> BucketError {
    BucketError::Refused(
        "this transfer ticket is unknown, spent, expired, or not this caller's; read a new descriptor"
            .into(),
    )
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

    // WHY: bearer tickets are consumed even on a grant or method mismatch.
    // Executor tickets are consumed only by the matching authenticated binding.
    fn take(&self, token: &str, grant_id: &str, method: &str) -> Option<Ticket> {
        let mut map = self
            .by_hash
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let key = hash(token);
        if matches!(map.get(&key)?.redemption, Redemption::Executor { .. }) {
            return None;
        }
        let ticket = map.remove(&key)?;
        (ticket.grant_id == grant_id
            && ticket.target.method() == method
            && ticket.expires_at > now_ms())
        .then_some(ticket)
    }

    pub(crate) fn redeem(&self, token: &str, grant_id: &str, method: &str) -> Option<Ticket> {
        self.take(token, grant_id, method)
            .filter(|ticket| matches!(ticket.redemption, Redemption::Local))
    }

    fn take_executor(
        &self,
        token: &str,
        grant_id: &str,
        method: &str,
        binding: &super::ExecutorRelayBinding,
        stream: bool,
    ) -> Option<Ticket> {
        let mut map = self
            .by_hash
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let key = hash(token);
        let ticket = map.get(&key)?;
        if ticket.grant_id != grant_id
            || ticket.target.method() != method
            || ticket.expires_at <= now_ms()
            || ticket.actor.executor_relay() != Some(binding)
            || !matches!(&ticket.redemption, Redemption::Executor { stream: held, .. } if *held == stream)
        {
            return None;
        }
        map.remove(&key)
    }

    pub(crate) fn redeem_presigned(
        &self,
        token: &str,
        grant_id: &str,
        method: &str,
        caller: &BucketActor,
    ) -> Result<url::Url, BucketError> {
        match self.take(token, grant_id, method) {
            Some(Ticket {
                actor,
                redemption: Redemption::Presigned(url),
                ..
            }) if actor.is_same_caller(caller) => {
                url.expose().cloned().map_err(|_| refused_ticket())
            }
            _ => Err(refused_ticket()),
        }
    }
}

impl BucketService<'_> {
    pub fn mint_executor_ticket(
        &self,
        actor: &BucketActor,
        grant_id: &str,
        target: TicketTarget,
        expected: Option<(String, u64)>,
    ) -> Option<String> {
        actor.executor_relay()?;
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        self.store.tickets().insert(
            &token,
            Ticket {
                grant_id: grant_id.to_string(),
                actor: actor.clone(),
                target,
                redemption: Redemption::Executor {
                    expected,
                    stream: false,
                },
                expires_at: now_ms() + (PRESIGN_TTL_SECS as i64) * 1000,
            },
        );
        Some(token)
    }

    pub fn redeem_executor_ticket(
        &self,
        token: &str,
        grant_id: &str,
        method: &str,
        binding: &super::ExecutorRelayBinding,
        stream: bool,
    ) -> Option<Ticket> {
        self.store
            .tickets()
            .take_executor(token, grant_id, method, binding, stream)
    }

    pub async fn redeem_executor_download(
        &self,
        mut ticket: Ticket,
    ) -> Result<(String, u64, String, Option<String>), BucketError> {
        let TicketTarget::Download { bucket_id, path } = &ticket.target else {
            return Err(refused_ticket());
        };
        let Redemption::Executor {
            expected: Some((expected_sha, expected_size)),
            stream: false,
        } = &ticket.redemption
        else {
            return Err(refused_ticket());
        };
        let grant = self.begin_download(&ticket.actor, bucket_id, path).await?;
        if grant.entry.sha256 != *expected_sha
            || u64::try_from(grant.entry.size_bytes).ok() != Some(*expected_size)
        {
            return Err(BucketError::Conflict(
                "the bucket object changed; read a new descriptor".into(),
            ));
        }
        let sha256 = expected_sha.clone();
        let size = *expected_size;
        let url = match grant.transfer {
            Transfer::Presigned { url, .. } => url.expose().ok().map(ToString::to_string),
            _ => None,
        };
        ticket.redemption = Redemption::Executor {
            expected: Some((sha256.clone(), size)),
            stream: true,
        };
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        self.store.tickets().insert(&token, ticket);
        Ok((sha256, size, token, url))
    }

    pub async fn transfer_ticket(
        &self,
        actor: &BucketActor,
        grant_id: &str,
        target: TicketTarget,
        transfer: Transfer,
        scope_uri: &str,
    ) -> Result<MintedTicket, BucketError> {
        let method = target.method();
        let (redemption, expires_at, reason) = match transfer {
            Transfer::Multipart { expires_at, .. } if method == "PUT" => {
                (Redemption::Multipart, expires_at, "multipart_ticket")
            }
            Transfer::Local => (
                Redemption::Local,
                now_ms() + (PRESIGN_TTL_SECS as i64) * 1000,
                "local_ticket",
            ),
            Transfer::Presigned {
                method: signed,
                url,
            } if signed == method => (
                Redemption::Presigned(url),
                now_ms() + PRESIGNED_TICKET_TTL_MS,
                "presigned_ticket",
            ),
            other => {
                return Err(BucketError::Invalid(format!(
                    "a {} transfer has no {method} ticket",
                    other.kind()
                )))
            }
        };
        let local = matches!(redemption, Redemption::Local);
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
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
            content_key: None,
            holder: self.holder.clone(),
        };
        self.store.tickets().insert(
            &token,
            Ticket {
                grant_id: grant_id.to_string(),
                actor: actor.clone(),
                target,
                redemption,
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
                reason: Some(reason),
                bytes: None,
            },
        )
        .await;
        Ok(MintedTicket {
            url: local.then(|| {
                format!(
                    "http://127.0.0.1:{}/api/buckets/transfers/{grant_id}",
                    cairn_common::paths::runner_port()
                )
            }),
            token,
        })
    }

    pub fn redeem_ticket(&self, token: &str, grant_id: &str, method: &str) -> Option<Ticket> {
        self.store.tickets().redeem(token, grant_id, method)
    }

    pub fn redeem_presigned_ticket(
        &self,
        token: &str,
        grant_id: &str,
        method: &str,
        caller: &BucketActor,
    ) -> Result<url::Url, BucketError> {
        self.store
            .tickets()
            .redeem_presigned(token, grant_id, method, caller)
    }

    pub async fn redeem_multipart_ticket(
        &self,
        token: &str,
        grant_id: &str,
        method: &str,
        caller: &BucketActor,
        part_number: u32,
        checksum: Option<String>,
    ) -> Result<(Option<url::Url>, String), BucketError> {
        let ticket = self
            .store
            .tickets()
            .take(token, grant_id, method)
            .filter(|ticket| matches!(ticket.redemption, Redemption::Multipart))
            .filter(|ticket| ticket.actor.is_same_caller(caller))
            .ok_or_else(refused_ticket)?;
        let TicketTarget::Upload { upload_id } = &ticket.target else {
            return Err(refused_ticket());
        };
        let url = match self
            .mint_multipart_part(caller, upload_id, part_number, checksum)
            .await
        {
            Ok(url) => url.expose().ok().cloned(),
            Err(error) if error.is_retryable() => None,
            Err(error) => return Err(error),
        };
        let successor = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        self.store.tickets().insert(&successor, ticket);
        Ok((url, successor))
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
        if let Redemption::Executor {
            expected: Some((sha256, size)),
            ..
        } = &ticket.redemption
        {
            if &entry.sha256 != sha256 || u64::try_from(entry.size_bytes).ok() != Some(*size) {
                return Err(BucketError::Conflict(
                    "the bucket object changed; read a new descriptor".into(),
                ));
            }
        }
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
