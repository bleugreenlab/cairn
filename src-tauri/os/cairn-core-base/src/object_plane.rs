use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::{
    CellRequest, DeltaUploadReceipt, ObjectTransferCoordinate, RepositoryIdentity,
};
use cairn_object_serve::{BuildKind, Coalescer, StreamOutcome, StreamResult};
use sha2::{Digest, Sha256};

pub mod grant_events;

pub const REPLICATION_TTL: Duration = Duration::from_secs(10 * 60);
pub const REPLICATION_REQUEST_PREFIX: &str = "mirror-replicate:";
const REPLICATION_ATTEMPT: &str = "replication";

const CREDENTIAL_TTL_MS: u64 = 15 * 60 * 1000;
const STAGED_UPLOAD_TTL_MS: u64 = 60 * 60 * 1000;
pub const UPLOAD_STAGING_DIR: &str = "object-upload-staging";
const RETIRED_CREDENTIAL_CAP: usize = 256;
const REFUSAL_REPORT_INTERVAL: Duration = Duration::from_secs(10);

// WHY: The spool sweep must skip completed packs, whose lifetime belongs to the coalescer.
pub const FETCH_SCRATCH_DIR: &str = "object-fetch-scratch";
const FETCH_PACK_CACHE_CAP_BYTES: u64 = 2 * 1024 * 1024 * 1024;

pub fn fetch_spool_dir(config_dir: &Path) -> PathBuf {
    config_dir.join(FETCH_SCRATCH_DIR).join("spools")
}

pub fn fetch_pack_cache_dir(config_dir: &Path) -> PathBuf {
    config_dir.join(FETCH_SCRATCH_DIR).join("packs")
}

pub fn log_runner_fetch_outcome(outcome: StreamOutcome) {
    let coordinate = &outcome.coordinate;
    let want = &outcome.want_commit;
    let kind = outcome.kind.map_or("refused", BuildKind::as_str);
    match &outcome.result {
        StreamResult::Served => log::info!(
            "served object fetch for {want} to executor {} request {}: {} packs, {} objects, {} bytes ({kind}, build {} ms)",
            coordinate.executor_id,
            coordinate.request_id,
            outcome.packs,
            outcome.objects,
            outcome.bytes,
            outcome.build_ms.unwrap_or_default(),
        ),
        StreamResult::Refused(failure) => log::warn!(
            "managed object fetch for {want} to executor {} request {} attempt {} refused: {failure}",
            coordinate.executor_id,
            coordinate.request_id,
            coordinate.attempt_id,
        ),
        StreamResult::Disconnected | StreamResult::Aborted => log::info!(
            "object fetch for {want} to executor {} request {} stopped after {} packs: the executor stopped reading",
            coordinate.executor_id,
            coordinate.request_id,
            outcome.packs,
        ),
    }
}

#[derive(Clone, Debug)]
struct ObjectCredentialSession {
    device_id: String,
    runner_device_id: String,
    generation: u64,
    token_hash: [u8; 32],
    expires_at_unix_ms: u64,
    previous_token: Option<PreviousObjectCredential>,
}

#[derive(Clone, Debug)]
struct PreviousObjectCredential {
    token_hash: [u8; 32],
    expires_at_unix_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CredentialRetirement {
    Superseded { by: u64 },
    Rotated,
    Revoked,
}

impl std::fmt::Display for CredentialRetirement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Superseded { by } => write!(f, "superseded by generation {by}"),
            Self::Rotated => f.write_str("rotated"),
            Self::Revoked => f.write_str("revoked"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredObjectSession {
    pub generation: u64,
    pub expires_at_unix_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectAuthRefusal {
    Unknown,
    Expired {
        executor_id: String,
        generation: u64,
        expired_at_unix_ms: u64,
        stored: Option<StoredObjectSession>,
    },
    Retired {
        executor_id: String,
        generation: u64,
        retired_at_unix_ms: u64,
        cause: CredentialRetirement,
        stored: Option<StoredObjectSession>,
    },
}

impl ObjectAuthRefusal {
    pub fn executor_id(&self) -> Option<&str> {
        match self {
            Self::Unknown => None,
            Self::Expired { executor_id, .. } | Self::Retired { executor_id, .. } => {
                Some(executor_id)
            }
        }
    }

    fn signature(&self) -> String {
        match self {
            Self::Unknown => "unknown".into(),
            Self::Expired { generation, .. } => format!("expired:{generation}"),
            Self::Retired {
                generation, cause, ..
            } => format!("retired:{generation}:{cause}"),
        }
    }
}

impl std::fmt::Display for ObjectAuthRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let stored =
            |f: &mut std::fmt::Formatter<'_>, stored: &Option<StoredObjectSession>| match stored {
                Some(stored) => write!(
                    f,
                    " stored_generation={} stored_expires_at_unix_ms={}",
                    stored.generation, stored.expires_at_unix_ms
                ),
                None => f.write_str(" stored=none"),
            };
        match self {
            Self::Unknown => f.write_str("unknown token"),
            Self::Expired {
                executor_id,
                generation,
                expired_at_unix_ms,
                stored: current,
            } => {
                write!(
                    f,
                    "expired executor_id={executor_id} generation={generation} expired_at_unix_ms={expired_at_unix_ms}"
                )?;
                stored(f, current)
            }
            Self::Retired {
                executor_id,
                generation,
                retired_at_unix_ms,
                cause,
                stored: current,
            } => {
                write!(
                    f,
                    "retired executor_id={executor_id} generation={generation} retired_at_unix_ms={retired_at_unix_ms} cause=\"{cause}\""
                )?;
                stored(f, current)
            }
        }
    }
}

#[derive(Clone, Debug)]
struct RetiredObjectCredential {
    token_hash: [u8; 32],
    executor_id: String,
    generation: u64,
    retired_at_unix_ms: u64,
    cause: CredentialRetirement,
}

// WHY: A disconnected task can refresh or revoke after its replacement attaches.
// The generation high-water mark shares the session lock and survives revocation.
#[derive(Default)]
struct CredentialBook {
    sessions: HashMap<String, ObjectCredentialSession>,
    newest_generation: HashMap<String, u64>,
    // WHY: Refusal diagnostics retain token hashes, not usable credentials.
    retired: VecDeque<RetiredObjectCredential>,
}

impl CredentialBook {
    fn retire(
        &mut self,
        token_hash: [u8; 32],
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        cause: CredentialRetirement,
    ) {
        self.retired.push_back(RetiredObjectCredential {
            token_hash,
            executor_id: executor_id.to_owned(),
            generation,
            retired_at_unix_ms: now_unix_ms,
            cause,
        });
        while self.retired.len() > RETIRED_CREDENTIAL_CAP {
            self.retired.pop_front();
        }
    }

    fn prune_retired(&mut self, now_unix_ms: u64) {
        self.retired.retain(|retired| {
            retired.retired_at_unix_ms.saturating_add(CREDENTIAL_TTL_MS) >= now_unix_ms
        });
    }

    fn stored(&self, executor_id: &str) -> Option<StoredObjectSession> {
        self.sessions
            .get(executor_id)
            .map(|session| StoredObjectSession {
                generation: session.generation,
                expires_at_unix_ms: session.expires_at_unix_ms,
            })
    }
}

struct RefusalReports(Mutex<crate::repeat_report::KeyedRepeatReporter<String>>);

impl Default for RefusalReports {
    fn default() -> Self {
        Self(Mutex::new(crate::repeat_report::KeyedRepeatReporter::new(
            REFUSAL_REPORT_INTERVAL,
        )))
    }
}

#[derive(Clone, Debug)]
pub struct AuthenticatedObjectSession {
    pub executor_id: String,
    pub device_id: String,
    pub runner_device_id: String,
    pub generation: u64,
}

#[derive(Clone, Debug)]
pub struct StagedDeltaUpload {
    receipt: DeltaUploadReceipt,
    pub path: PathBuf,
    staged_at_unix_ms: u64,
}

#[derive(Clone, Default)]
pub struct ObjectPlaneState {
    credentials: Arc<Mutex<CredentialBook>>,
    refusal_reports: Arc<RefusalReports>,
    authorized: Arc<Mutex<HashMap<(String, String), AuthorizedTransfer>>>,
    staged: Arc<Mutex<HashMap<String, StagedDeltaUpload>>>,
    request_refusals: Arc<Mutex<VecDeque<(ObjectTransferCoordinate, String)>>>,

    pub scratch: crate::node_scratch::plane::ScratchPlaneState,

    fetch_coalescer: Arc<std::sync::OnceLock<Coalescer>>,

    pub grant_events: grant_events::GrantEventJournal,
}

#[derive(Clone, Debug)]
struct AuthorizedTransfer {
    coordinate: ObjectTransferCoordinate,
    base_commit: String,
    replication_expires: Option<Instant>,
}

impl ObjectPlaneState {
    pub fn fetch_coalescer(&self, config_dir: &Path) -> Coalescer {
        self.fetch_coalescer
            .get_or_init(|| {
                Coalescer::new(
                    fetch_pack_cache_dir(config_dir),
                    FETCH_PACK_CACHE_CAP_BYTES,
                    cairn_object_serve::DEFAULT_IDLE_TTL,
                )
            })
            .clone()
    }

    pub fn issue_credential(
        &self,
        executor_id: &str,
        device_id: &str,
        runner_device_id: &str,
        generation: u64,
        now_unix_ms: u64,
    ) -> Option<(String, u64)> {
        let mut book = self.credentials.lock().unwrap();
        book.prune_retired(now_unix_ms);
        if let Some(newest) = book
            .newest_generation
            .get(executor_id)
            .copied()
            .filter(|newest| generation < *newest)
        {
            log::warn!(
                "object-channel credential issue refused: executor_id={executor_id} generation={generation} is superseded by generation={newest}"
            );
            return None;
        }
        book.newest_generation
            .insert(executor_id.to_owned(), generation);
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let expires_at_unix_ms = now_unix_ms.saturating_add(CREDENTIAL_TTL_MS);
        let previous_token = match book.sessions.remove(executor_id) {
            Some(session) if session.generation == generation => {
                if let Some(previous) = session.previous_token {
                    book.retire(
                        previous.token_hash,
                        executor_id,
                        generation,
                        now_unix_ms,
                        CredentialRetirement::Rotated,
                    );
                }
                if session.expires_at_unix_ms >= now_unix_ms {
                    Some(PreviousObjectCredential {
                        token_hash: session.token_hash,
                        expires_at_unix_ms: session.expires_at_unix_ms,
                    })
                } else {
                    book.retire(
                        session.token_hash,
                        executor_id,
                        generation,
                        now_unix_ms,
                        CredentialRetirement::Rotated,
                    );
                    None
                }
            }
            Some(session) => {
                let cause = CredentialRetirement::Superseded { by: generation };
                book.retire(
                    session.token_hash,
                    executor_id,
                    session.generation,
                    now_unix_ms,
                    cause,
                );
                if let Some(previous) = session.previous_token {
                    book.retire(
                        previous.token_hash,
                        executor_id,
                        session.generation,
                        now_unix_ms,
                        cause,
                    );
                }
                None
            }
            None => None,
        };
        book.sessions.insert(
            executor_id.to_owned(),
            ObjectCredentialSession {
                device_id: device_id.to_owned(),
                runner_device_id: runner_device_id.to_owned(),
                generation,
                token_hash: hash_bytes(token.as_bytes()),
                expires_at_unix_ms,
                previous_token,
            },
        );
        Some((token, expires_at_unix_ms))
    }

    pub fn holds_session(&self, executor_id: &str, generation: u64, now_unix_ms: u64) -> bool {
        self.credentials
            .lock()
            .unwrap()
            .sessions
            .get(executor_id)
            .is_some_and(|session| {
                session.generation == generation && session.expires_at_unix_ms >= now_unix_ms
            })
    }

    pub fn revoke(&self, executor_id: &str, generation: u64) {
        let mut book = self.credentials.lock().unwrap();
        if book
            .sessions
            .get(executor_id)
            .is_some_and(|session| session.generation == generation)
        {
            let now = unix_time_ms();
            if let Some(session) = book.sessions.remove(executor_id) {
                book.retire(
                    session.token_hash,
                    executor_id,
                    generation,
                    now,
                    CredentialRetirement::Revoked,
                );
                if let Some(previous) = session.previous_token {
                    book.retire(
                        previous.token_hash,
                        executor_id,
                        generation,
                        now,
                        CredentialRetirement::Rotated,
                    );
                }
            }
            self.scratch.revoke_connection(executor_id, generation);
            self.authorized.lock().unwrap().retain(|_, transfer| {
                transfer.coordinate.executor_id != executor_id
                    || transfer.coordinate.connection_generation != generation
            });
            let abandoned = {
                let mut staged = self.staged.lock().unwrap();
                let ids = staged
                    .iter()
                    .filter(|(_, upload)| {
                        upload.receipt.coordinate.executor_id == executor_id
                            && upload.receipt.coordinate.connection_generation == generation
                    })
                    .map(|(id, _)| id.clone())
                    .collect::<Vec<_>>();
                ids.into_iter()
                    .filter_map(|id| staged.remove(&id))
                    .collect::<Vec<_>>()
            };
            for upload in abandoned {
                let _ = std::fs::remove_file(upload.path);
            }
        }
    }

    pub fn authorize_request(&self, request: &CellRequest, executor_id: &str, generation: u64) {
        let coordinate = ObjectTransferCoordinate {
            repository: request.repository.identity(),
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            executor_id: executor_id.to_owned(),
            connection_generation: generation,
        };
        self.authorized.lock().unwrap().insert(
            (request.request_id.clone(), request.attempt_id.clone()),
            AuthorizedTransfer {
                coordinate,
                base_commit: request.base_commit.clone(),
                replication_expires: None,
            },
        );
    }

    pub fn authorize_replication(
        &self,
        executor_id: &str,
        generation: u64,
        repository: RepositoryIdentity,
        commit: &str,
    ) -> Option<ObjectTransferCoordinate> {
        let book = self.credentials.lock().unwrap();
        let session = book.sessions.get(executor_id)?;
        if session.generation != generation || session.expires_at_unix_ms <= unix_time_ms() {
            return None;
        }
        // WHY: ReplicateCommits carries no request ID. Both endpoints derive it from the authenticated link and scope; it is not authority.
        let encoded = serde_json::to_vec(&(executor_id, generation, &repository, commit)).ok()?;
        let hash = hash_bytes(&encoded);
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&hash[..16]);
        let id = uuid::Builder::from_custom_bytes(bytes).into_uuid();
        let coordinate = ObjectTransferCoordinate {
            repository,
            request_id: format!("{REPLICATION_REQUEST_PREFIX}{id}"),
            attempt_id: REPLICATION_ATTEMPT.into(),
            executor_id: executor_id.into(),
            connection_generation: generation,
        };
        let mut authorized = self.authorized.lock().unwrap();
        authorized.insert(
            (coordinate.request_id.clone(), coordinate.attempt_id.clone()),
            AuthorizedTransfer {
                coordinate: coordinate.clone(),
                base_commit: commit.into(),
                replication_expires: Some(Instant::now() + REPLICATION_TTL),
            },
        );
        Some(coordinate)
    }

    pub fn clear_replication(&self, executor_id: &str, generation: u64) {
        self.authorized.lock().unwrap().retain(|_, transfer| {
            transfer.replication_expires.is_none()
                || transfer.coordinate.executor_id != executor_id
                || transfer.coordinate.connection_generation != generation
        });
    }

    pub fn prune_replication(&self) {
        let now = Instant::now();
        self.authorized.lock().unwrap().retain(|_, transfer| {
            transfer
                .replication_expires
                .is_none_or(|expires| expires > now)
        });
    }

    pub fn note_request_refusal_for_request(&self, request_id: &str, reason: &str) {
        let authorized = self.authorized.lock().unwrap();
        let mut refusals = self.request_refusals.lock().unwrap();
        for transfer in authorized
            .values()
            .filter(|transfer| transfer.coordinate.request_id == request_id)
        {
            if !refusals
                .iter()
                .any(|(coordinate, _)| *coordinate == transfer.coordinate)
            {
                refusals.push_back((transfer.coordinate.clone(), reason.to_owned()));
            }
        }
        while refusals.len() > RETIRED_CREDENTIAL_CAP {
            refusals.pop_front();
        }
    }

    pub fn note_executor_refusal(&self, executor_id: &str, generation: u64, reason: &str) {
        let authorized = self.authorized.lock().unwrap();
        let mut refusals = self.request_refusals.lock().unwrap();
        for transfer in authorized.values().filter(|transfer| {
            transfer.coordinate.executor_id == executor_id
                && transfer.coordinate.connection_generation == generation
        }) {
            // WHY: Cancellation can lose to publication; only removal retires this holder's authority.
            refusals.retain(|(coordinate, _)| *coordinate != transfer.coordinate);
            refusals.push_back((transfer.coordinate.clone(), reason.to_owned()));
        }
        while refusals.len() > RETIRED_CREDENTIAL_CAP {
            refusals.pop_front();
        }
    }

    pub fn note_request_refusal(
        &self,
        request_id: &str,
        attempt_id: &str,
        executor_id: &str,
        generation: u64,
        reason: &str,
    ) {
        let authorized = self.authorized.lock().unwrap();
        let Some(transfer) = authorized.get(&(request_id.to_owned(), attempt_id.to_owned())) else {
            return;
        };
        if transfer.coordinate.executor_id != executor_id
            || transfer.coordinate.connection_generation != generation
        {
            return;
        }
        let mut refusals = self.request_refusals.lock().unwrap();
        if !refusals
            .iter()
            .any(|(coordinate, _)| *coordinate == transfer.coordinate)
        {
            refusals.push_back((transfer.coordinate.clone(), reason.to_owned()));
            while refusals.len() > RETIRED_CREDENTIAL_CAP {
                refusals.pop_front();
            }
        }
    }

    pub fn request_refusal_reason(&self, coordinate: &ObjectTransferCoordinate) -> String {
        let held = self
            .authorized
            .lock()
            .unwrap()
            .get(&(coordinate.request_id.clone(), coordinate.attempt_id.clone()))
            .map(|transfer| transfer.coordinate.clone());
        let refusals = self.request_refusals.lock().unwrap();
        let recorded = |matches: &dyn Fn(&ObjectTransferCoordinate) -> bool| {
            refusals
                .iter()
                .rev()
                .find(|(retired, _)| matches(retired))
                .map(|(_, reason)| reason.clone())
        };
        if let Some(reason) = recorded(&|retired| retired == coordinate) {
            return reason;
        }
        let presented = coordinate.connection_generation;
        match held {
            Some(held) if held.executor_id != coordinate.executor_id => format!(
                "its upload authority belongs to executor {}, not to {}; its commit was discarded",
                held.executor_id, coordinate.executor_id
            ),
            Some(held) if held.connection_generation < presented => format!(
                "its machine's link reattached as generation {presented}, but its upload authority \
                 stayed with generation {}: this runner no longer holds its claim on the new link, \
                 so the attempt was already settled here; its commit was discarded",
                held.connection_generation
            ),
            Some(held) if held.connection_generation > presented => format!(
                "its upload authority moved to its machine's link generation {}, and generation \
                 {presented} is superseded; its commit was discarded",
                held.connection_generation
            ),
            Some(_) => "its upload does not match the repository or base commit its attempt was \
                         granted on; its commit was discarded"
                .to_owned(),
            None => recorded(&|retired| {
                retired.request_id == coordinate.request_id
                    && retired.attempt_id == coordinate.attempt_id
            })
            .unwrap_or_else(|| {
                "no attempt live in this runner holds upload authority under this request and \
                 attempt, and no cause was recorded; its commit was discarded"
                    .to_owned()
            }),
        }
    }

    // WHY: A settlement on an old link must not revoke authority already carried to its successor.
    pub fn revoke_request(
        &self,
        request_id: &str,
        attempt_id: &str,
        executor_id: &str,
        generation: u64,
    ) {
        let key = (request_id.to_owned(), attempt_id.to_owned());
        let mut authorized = self.authorized.lock().unwrap();
        if authorized.get(&key).is_some_and(|transfer| {
            transfer.coordinate.executor_id == executor_id
                && transfer.coordinate.connection_generation <= generation
        }) {
            authorized.remove(&key);
        }
    }

    // WHY: Cells may survive a reconnect and publish on the new link. Only the caller that verified the live claim can carry authority forward.
    pub fn carry_request(&self, coordinate: &ObjectTransferCoordinate) -> bool {
        let mut authorized = self.authorized.lock().unwrap();
        let Some(transfer) =
            authorized.get_mut(&(coordinate.request_id.clone(), coordinate.attempt_id.clone()))
        else {
            return false;
        };
        if transfer.replication_expires.is_some()
            || transfer.coordinate.executor_id != coordinate.executor_id
            || transfer.coordinate.connection_generation >= coordinate.connection_generation
        {
            return false;
        }
        let previous = transfer.coordinate.clone();
        transfer.coordinate.connection_generation = coordinate.connection_generation;
        log::info!(
            "object authority for request {} attempt {} carried from executor_id={} generation {} to generation {}: its claim was carried across a link gap",
            previous.request_id,
            previous.attempt_id,
            previous.executor_id,
            previous.connection_generation,
            coordinate.connection_generation,
        );
        let mut refusals = self.request_refusals.lock().unwrap();
        let carried_reason = refusals
            .iter()
            .rev()
            .find(|(retired, _)| *retired == previous)
            .map(|(_, reason)| reason.clone());
        if let Some(reason) = carried_reason {
            if !refusals
                .iter()
                .any(|(retired, _)| *retired == transfer.coordinate)
            {
                refusals.push_back((transfer.coordinate.clone(), reason));
                while refusals.len() > RETIRED_CREDENTIAL_CAP {
                    refusals.pop_front();
                }
            }
        }
        true
    }

    pub fn authorizes(&self, coordinate: &ObjectTransferCoordinate, base_commit: &str) -> bool {
        self.authorized
            .lock()
            .unwrap()
            .get(&(coordinate.request_id.clone(), coordinate.attempt_id.clone()))
            .is_some_and(|transfer| {
                transfer.coordinate == *coordinate
                    && transfer.base_commit == base_commit
                    && transfer
                        .replication_expires
                        .is_none_or(|expires| Instant::now() < expires)
            })
    }

    pub fn authenticate(
        &self,
        token: &str,
        now_unix_ms: u64,
    ) -> Result<AuthenticatedObjectSession, ObjectAuthRefusal> {
        let candidate = hash_bytes(token.as_bytes());
        let book = self.credentials.lock().unwrap();
        let mut expired = None;
        for (executor_id, session) in &book.sessions {
            let matched_expiry = if constant_time_eq(&candidate, &session.token_hash) {
                Some(session.expires_at_unix_ms)
            } else {
                session
                    .previous_token
                    .as_ref()
                    .filter(|previous| constant_time_eq(&candidate, &previous.token_hash))
                    .map(|previous| previous.expires_at_unix_ms)
            };
            match matched_expiry {
                Some(expires_at) if expires_at >= now_unix_ms => {
                    return Ok(AuthenticatedObjectSession {
                        executor_id: executor_id.clone(),
                        device_id: session.device_id.clone(),
                        runner_device_id: session.runner_device_id.clone(),
                        generation: session.generation,
                    });
                }
                Some(expires_at) => expired = Some((executor_id, session.generation, expires_at)),
                None => {}
            }
        }
        if let Some((executor_id, generation, expired_at_unix_ms)) = expired {
            return Err(ObjectAuthRefusal::Expired {
                executor_id: executor_id.clone(),
                generation,
                expired_at_unix_ms,
                stored: book.stored(executor_id),
            });
        }
        let retired = book
            .retired
            .iter()
            .rev()
            .find(|retired| constant_time_eq(&candidate, &retired.token_hash));
        Err(match retired {
            Some(retired) => ObjectAuthRefusal::Retired {
                executor_id: retired.executor_id.clone(),
                generation: retired.generation,
                retired_at_unix_ms: retired.retired_at_unix_ms,
                cause: retired.cause,
                stored: book.stored(&retired.executor_id),
            },
            None => ObjectAuthRefusal::Unknown,
        })
    }

    pub fn report_refusal(
        &self,
        route: &str,
        presented: Option<(&str, u64)>,
        refusal: &ObjectAuthRefusal,
    ) -> Option<String> {
        let presented_text = match presented {
            Some((executor_id, generation)) => {
                format!("executor_id={executor_id} generation={generation}")
            }
            None => "none".into(),
        };
        let message = format!(
            "object-channel credential refused route={route} presented {presented_text} refusal={refusal}"
        );
        let key = presented
            .map(|(executor_id, _)| executor_id)
            .or_else(|| refusal.executor_id())
            .unwrap_or("<unidentified>")
            .to_owned();
        let line = self.refusal_reports.0.lock().unwrap().record(
            Instant::now(),
            key,
            &format!("{route}:{}", refusal.signature()),
            &message,
        )?;
        log::warn!("{line}");
        Some(line)
    }

    // WHY: Staging uses a same-volume rename without copying bytes or holding the receipt lock.
    // Concurrent uploads for one receipt have identical content by construction.
    pub fn stage_delta(
        &self,
        staging_dir: &Path,
        receipt: DeltaUploadReceipt,
        pack: &Path,
    ) -> Result<StagedDeltaUpload, String> {
        self.cleanup_expired_staged(unix_time_ms());
        self.reclaim_orphaned_staging(staging_dir);
        let already = |staged: &HashMap<String, StagedDeltaUpload>| {
            staged.get(&receipt.receipt_id).map(|existing| {
                if existing.receipt == receipt {
                    Ok(existing.clone())
                } else {
                    Err("receipt id is already bound to different content".to_string())
                }
            })
        };
        if let Some(existing) = already(&self.staged.lock().unwrap()) {
            return existing;
        }
        std::fs::create_dir_all(staging_dir)
            .map_err(|error| format!("creating object upload staging directory: {error}"))?;
        let final_path = staging_dir.join(format!("{}.pack", receipt.receipt_id));
        std::fs::rename(pack, &final_path)
            .map_err(|error| format!("publishing staged delta pack: {error}"))?;
        let mut staged = self.staged.lock().unwrap();
        if let Some(existing) = already(&staged) {
            return existing;
        }
        let upload = StagedDeltaUpload {
            receipt,
            path: final_path,
            staged_at_unix_ms: unix_time_ms(),
        };
        staged.insert(upload.receipt.receipt_id.clone(), upload.clone());
        Ok(upload)
    }

    // WHY: Uploads in flight are tracked only in memory, so a restarted runner must reclaim expired files without that ledger.
    pub fn reclaim_orphaned_uploads(&self, config_dir: &Path) {
        self.reclaim_orphaned_staging(&upload_staging_dir(config_dir));
        use crate::node_scratch::plane::{uploads_root, UPLOAD_TTL_MS};
        let live = self.scratch.live_staging_paths();
        cairn_object_serve::reclaim_stale_entries(
            &uploads_root(config_dir),
            Duration::from_millis(UPLOAD_TTL_MS as u64),
            "node scratch upload staging",
            |path| live.contains(path),
        );
    }

    fn reclaim_orphaned_staging(&self, staging_dir: &Path) {
        let live: HashSet<PathBuf> = self
            .staged
            .lock()
            .unwrap()
            .values()
            .map(|upload| upload.path.clone())
            .collect();
        cairn_object_serve::reclaim_stale_entries(
            staging_dir,
            Duration::from_millis(STAGED_UPLOAD_TTL_MS),
            "object upload staging",
            |path| live.contains(path),
        );
    }

    // WHY: The commit barrier cannot trust executor-supplied receipt fields without binding them to the live authenticated session.
    pub fn staged_delta(&self, receipt: &DeltaUploadReceipt) -> Option<StagedDeltaUpload> {
        let session_is_current = self
            .credentials
            .lock()
            .unwrap()
            .sessions
            .get(&receipt.coordinate.executor_id)
            .is_some_and(|session| {
                session.generation == receipt.coordinate.connection_generation
                    && session.expires_at_unix_ms >= unix_time_ms()
            });
        if !session_is_current {
            return None;
        }
        self.staged
            .lock()
            .unwrap()
            .get(&receipt.receipt_id)
            .filter(|upload| upload.receipt == *receipt)
            .cloned()
    }

    pub fn consume_staged_delta(&self, receipt: &DeltaUploadReceipt) -> Result<(), String> {
        let upload = {
            let mut staged = self.staged.lock().unwrap();
            match staged.get(&receipt.receipt_id) {
                Some(upload) if upload.receipt == *receipt => staged.remove(&receipt.receipt_id),
                Some(_) => return Err("staged delta receipt content changed".into()),
                None => return Ok(()),
            }
        };
        if let Some(upload) = upload {
            match std::fs::remove_file(&upload.path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(format!("remove consumed staged delta pack: {error}")),
            }
        }
        Ok(())
    }

    fn cleanup_expired_staged(&self, now_unix_ms: u64) {
        let expired = {
            let mut staged = self.staged.lock().unwrap();
            let ids = staged
                .iter()
                .filter(|(_, upload)| {
                    upload
                        .staged_at_unix_ms
                        .saturating_add(STAGED_UPLOAD_TTL_MS)
                        < now_unix_ms
                })
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            ids.into_iter()
                .filter_map(|id| staged.remove(&id))
                .collect::<Vec<_>>()
        };
        for upload in expired {
            let _ = std::fs::remove_file(upload.path);
        }
    }
}

// WHY: Dropping a route before its send succeeds must release its journal reservation.
pub struct PendingObjectRoute {
    slot: grant_events::IssuedSlot,
    claims: cairn_common::object_grant::UnsignedObjectGrant,
}

impl PendingObjectRoute {
    pub fn new(
        slot: grant_events::IssuedSlot,
        claims: cairn_common::object_grant::UnsignedObjectGrant,
    ) -> Self {
        Self { slot, claims }
    }

    pub fn delivered(self, plane: &ObjectPlaneState) {
        self.slot.commit(&self.claims);
        plane.grant_events.note_routed(&self.claims.audience);
    }
}

pub fn upload_staging_dir(config_dir: &Path) -> PathBuf {
    config_dir.join(UPLOAD_STAGING_DIR)
}

fn hash_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn constant_time_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right)
        .fold(0u8, |difference, (left, right)| difference | (left ^ right))
        == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_codec::transfer::content_sha256;
    use cairn_common::executor_protocol::{GitObjectFormat, RepositoryIdentity};

    fn coordinate(generation: u64) -> ObjectTransferCoordinate {
        ObjectTransferCoordinate {
            repository: RepositoryIdentity {
                project_id: "project".into(),
                repository_id: "repository".into(),
                object_format: GitObjectFormat::Sha1,
            },
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            executor_id: "executor".into(),
            connection_generation: generation,
        }
    }

    #[test]
    fn reconnect_invalidates_old_credential_and_disconnect_is_generation_guarded() {
        let state = ObjectPlaneState::default();
        let (old, _) = state
            .issue_credential("executor", "device", "runner", 1, 100)
            .unwrap();
        let (new, _) = state
            .issue_credential("executor", "device", "runner", 2, 100)
            .unwrap();
        assert!(state.authenticate(&old, 101).is_err());
        assert_eq!(state.authenticate(&new, 101).unwrap().generation, 2);
        state.revoke("executor", 1);
        assert!(state.authenticate(&new, 101).is_ok());
        state.revoke("executor", 2);
        assert!(state.authenticate(&new, 101).is_err());
    }

    #[test]
    fn a_stale_refresh_after_reconnect_leaves_the_live_credential_valid() {
        let state = ObjectPlaneState::default();
        state
            .issue_credential("executor", "device", "runner", 3, 100)
            .unwrap();
        let (live, _) = state
            .issue_credential("executor", "device", "runner", 4, 100)
            .unwrap();
        assert!(
            state
                .issue_credential("executor", "device", "runner", 3, 101)
                .is_none(),
            "a superseded generation must not be issued a credential"
        );
        assert!(
            state.authenticate(&live, 102).is_ok(),
            "a stale generation's refresh replaced the live credential"
        );
        state.revoke("executor", 3);
        assert!(
            state.authenticate(&live, 103).is_ok(),
            "a stale generation's teardown deleted the live session"
        );
        assert!(state.holds_session("executor", 4, 103));
        assert!(!state.holds_session("executor", 3, 103));
    }

    #[test]
    fn a_stale_generation_cannot_issue_after_the_live_session_ends() {
        let state = ObjectPlaneState::default();
        state
            .issue_credential("executor", "device", "runner", 4, 100)
            .unwrap();
        state.revoke("executor", 4);
        assert!(state
            .issue_credential("executor", "device", "runner", 3, 101)
            .is_none());
        assert!(state.credentials.lock().unwrap().sessions.is_empty());
        assert!(state
            .issue_credential("executor", "device", "runner", 5, 102)
            .is_some());
    }

    #[test]
    fn a_superseded_token_is_refused_naming_both_generations() {
        let state = ObjectPlaneState::default();
        let (old, _) = state
            .issue_credential("executor", "device", "runner", 3, 100)
            .unwrap();
        let (live, live_expires) = state
            .issue_credential("executor", "device", "runner", 4, 200)
            .unwrap();
        assert_eq!(
            state.authenticate(&old, 201).unwrap_err(),
            ObjectAuthRefusal::Retired {
                executor_id: "executor".into(),
                generation: 3,
                retired_at_unix_ms: 200,
                cause: CredentialRetirement::Superseded { by: 4 },
                stored: Some(StoredObjectSession {
                    generation: 4,
                    expires_at_unix_ms: live_expires,
                }),
            }
        );
        assert_eq!(
            state.authenticate("not a token", 201).unwrap_err(),
            ObjectAuthRefusal::Unknown
        );
        assert_eq!(
            state.authenticate(&live, live_expires + 1).unwrap_err(),
            ObjectAuthRefusal::Expired {
                executor_id: "executor".into(),
                generation: 4,
                expired_at_unix_ms: live_expires,
                stored: Some(StoredObjectSession {
                    generation: 4,
                    expires_at_unix_ms: live_expires,
                }),
            }
        );
        state.revoke("executor", 4);
        assert!(matches!(
            state.authenticate(&live, 201).unwrap_err(),
            ObjectAuthRefusal::Retired {
                generation: 4,
                cause: CredentialRetirement::Revoked,
                stored: None,
                ..
            }
        ));
    }

    #[test]
    fn a_refusal_is_reported_once_per_executor_per_interval_naming_what_it_lost_to() {
        let state = ObjectPlaneState::default();
        let (old, _) = state
            .issue_credential("executor", "device", "runner", 3, 100)
            .unwrap();
        state
            .issue_credential("executor", "device", "runner", 4, 200)
            .unwrap();
        let refusal = state.authenticate(&old, 201).unwrap_err();
        let line = state
            .report_refusal("/fetch", Some(("executor", 3)), &refusal)
            .expect("the first refusal is reported");
        for expected in [
            "object-channel credential refused route=/fetch",
            "presented executor_id=executor generation=3",
            "cause=\"superseded by generation 4\"",
            "stored_generation=4",
        ] {
            assert!(line.contains(expected), "{line} lacks {expected}");
        }
        assert!(
            state
                .report_refusal("/fetch", Some(("executor", 3)), &refusal)
                .is_none(),
            "an identical repeat inside the interval is folded into the next line"
        );
    }

    #[test]
    fn request_authorization_binds_every_coordinate_dimension() {
        use cairn_common::executor_protocol::{MutationPolicy, RepositoryLocator};
        use cairn_common::wire_vocabulary::CellPriority;
        let state = ObjectPlaneState::default();
        let request = CellRequest {
            cross_verdict_targets: Vec::new(),
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            project_id: "project".into(),
            repository: RepositoryLocator::ManagedObjects {
                project_id: "project".into(),
                repository_id: "repository".into(),
                object_format: GitObjectFormat::Sha1,
            },
            base_commit: "a".repeat(40),
            command: "check".into(),
            command_class: cairn_common::executor_protocol::CellCommandClass::Other,
            placement_work_class:
                cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
            owner: None,
            cwd: String::new(),
            env: Vec::new(),
            priority: CellPriority::ReviewCheck,
            wait_horizon_unix_ms: 1,
            waiting_since_unix_ms: 0,
            timeout_ms: 1,
            mutation_policy: MutationPolicy::PureVerdict,
            requesting_job_id: None,
            affinity_key: None,
            executor: None,
            pinned_executor_id: None,
            placement_mobility: Default::default(),
            verdict_platforms: Vec::new(),
            avoided_executor_ids: Vec::new(),
            project_requirements: Default::default(),
            sealed_workspace_check: None,
            command_resource_identity: None,
            resource_reservation: Default::default(),
            learned_estimate: None,
            scratch_sync: None,
            pin_basis: None,
            explicit_executor_name: None,
            resident_executor_id: None,
            home_affinity: None,
            publication: None,
            project_caches: None,
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        };
        state.authorize_request(&request, "executor", 1);
        assert!(state.authorizes(&coordinate(1), &request.base_commit));
        assert!(!state.authorizes(&coordinate(2), &request.base_commit));
        assert!(!state.authorizes(&coordinate(1), &"b".repeat(40)));

        let cancelled =
            "cancelled by cairn://p/cairn/7097/1/builder at 17:20 UTC; its commit was discarded";
        state.note_request_refusal("request", "attempt", "executor", 1, cancelled);
        assert!(
            state.authorizes(&coordinate(1), &request.base_commit),
            "cancellation evidence alone is not settlement"
        );
        state.revoke_request("request", "attempt", "executor", 1);
        assert!(!state.authorizes(&coordinate(1), &request.base_commit));
        assert_eq!(state.request_refusal_reason(&coordinate(1)), cancelled);
        state.authorize_request(&request, "executor", 2);
        state.revoke_request("request", "attempt", "executor", 1);
        assert!(
            state.authorizes(&coordinate(2), &request.base_commit),
            "old settlement cannot revoke a reattached generation"
        );
        assert_ne!(state.request_refusal_reason(&coordinate(2)), cancelled);
        state.note_request_refusal("request", "attempt", "executor", 2, cancelled);
        let removed = "its holder was removed; its commit was discarded";
        state.note_executor_refusal("executor", 2, removed);
        assert_eq!(state.request_refusal_reason(&coordinate(2)), removed);
        assert_eq!(state.request_refusal_reason(&coordinate(1)), cancelled);
        state.revoke_request("request", "attempt", "executor", 2);
    }

    #[test]
    fn credential_rotation_keeps_a_live_generation_authenticated_past_the_old_ttl() {
        let state = ObjectPlaneState::default();
        let (old, old_expires) = state
            .issue_credential("executor", "device", "runner", 1, 100)
            .unwrap();
        let (rotated, rotated_expires) = state
            .issue_credential(
                "executor",
                "device",
                "runner",
                1,
                old_expires.saturating_sub(1),
            )
            .unwrap();
        assert_eq!(
            state
                .authenticate(&old, old_expires.saturating_sub(1))
                .unwrap()
                .generation,
            1,
            "the previous token must remain valid while the update frame is in flight"
        );
        assert!(state
            .authenticate(&old, old_expires.saturating_add(1))
            .is_err());
        assert_eq!(
            state
                .authenticate(&rotated, old_expires.saturating_add(1))
                .unwrap()
                .generation,
            1
        );
        assert!(rotated_expires > old_expires);
    }

    fn received(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, b"pack").unwrap();
        path
    }

    #[test]
    fn staging_is_idempotent_only_for_the_same_receipt() {
        let state = ObjectPlaneState::default();
        let dir = tempfile::tempdir().unwrap();
        let receipt = DeltaUploadReceipt {
            receipt_id: "receipt".into(),
            coordinate: coordinate(1),
            base_commit: "a".repeat(40),
            delta_commit: "b".repeat(40),
            content_hash: content_sha256(b"pack"),
            pack_checksum: "c".repeat(40),
        };
        let first_pack = received(dir.path(), "first");
        let first = state
            .stage_delta(dir.path(), receipt.clone(), &first_pack)
            .unwrap();
        assert!(!first_pack.exists(), "staging moves the received file");
        assert_eq!(std::fs::read(&first.path).unwrap(), b"pack");
        let second_pack = received(dir.path(), "second");
        let second = state
            .stage_delta(dir.path(), receipt.clone(), &second_pack)
            .unwrap();
        assert_eq!(first.path, second.path);
        assert!(
            second_pack.exists(),
            "a repeat leaves its file to the caller"
        );
        assert!(state.staged_delta(&receipt).is_none());
        state
            .issue_credential("executor", "device", "runner", 1, unix_time_ms())
            .unwrap();
        assert_eq!(state.staged_delta(&receipt).unwrap().path, first.path);
        state
            .issue_credential("executor", "device", "runner", 2, unix_time_ms())
            .unwrap();
        assert!(state.staged_delta(&receipt).is_none());
        let mut conflicting = receipt;
        conflicting.content_hash = "different".into();
        assert!(state
            .stage_delta(dir.path(), conflicting, &second_pack)
            .is_err());
    }

    #[test]
    fn consumed_and_expired_staged_uploads_remove_their_files() {
        let state = ObjectPlaneState::default();
        let dir = tempfile::tempdir().unwrap();
        let receipt = DeltaUploadReceipt {
            receipt_id: "consumed".into(),
            coordinate: coordinate(1),
            base_commit: "a".repeat(40),
            delta_commit: "b".repeat(40),
            content_hash: content_sha256(b"pack"),
            pack_checksum: "c".repeat(40),
        };
        let upload = state
            .stage_delta(dir.path(), receipt.clone(), &received(dir.path(), "one"))
            .unwrap();
        assert!(upload.path.is_file());
        state.consume_staged_delta(&receipt).unwrap();
        assert!(!upload.path.exists());
        assert!(state.staged.lock().unwrap().is_empty());

        let mut expired_receipt = receipt;
        expired_receipt.receipt_id = "expired".into();
        let expired = state
            .stage_delta(dir.path(), expired_receipt, &received(dir.path(), "two"))
            .unwrap();
        state.cleanup_expired_staged(
            expired
                .staged_at_unix_ms
                .saturating_add(STAGED_UPLOAD_TTL_MS)
                .saturating_add(1),
        );
        assert!(!expired.path.exists());
        assert!(state.staged.lock().unwrap().is_empty());
    }

    #[test]
    fn orphaned_upload_staging_is_reclaimed_at_startup() {
        let config = tempfile::tempdir().unwrap();
        let staging = upload_staging_dir(config.path());
        let uploads = crate::node_scratch::store::store_root(config.path()).join(".uploads");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::create_dir_all(&uploads).unwrap();
        let long_ago = std::time::SystemTime::now()
            - Duration::from_millis(STAGED_UPLOAD_TTL_MS)
            - Duration::from_secs(60);
        let backdate = |path: &Path| {
            std::fs::File::open(path)
                .unwrap()
                .set_modified(long_ago)
                .unwrap();
        };
        let file = |path: PathBuf| {
            std::fs::write(&path, b"pack").unwrap();
            path
        };
        let dir = |path: PathBuf| {
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(path.join("inner.pack"), b"pack").unwrap();
            path
        };
        let orphaned = [
            file(staging.join(".incoming-killed.pack")),
            file(staging.join("unclaimed-receipt.pack")),
            dir(staging.join(".validate-killed")),
            dir(uploads.join("killed-write-back")),
        ];
        let recent = [
            file(staging.join(".incoming-live.pack")),
            dir(uploads.join("live-write-back")),
        ];
        let state = ObjectPlaneState::default();
        let receipt = DeltaUploadReceipt {
            receipt_id: "live".into(),
            coordinate: coordinate(1),
            base_commit: "a".repeat(40),
            delta_commit: "b".repeat(40),
            content_hash: content_sha256(b"pack"),
            pack_checksum: "c".repeat(40),
        };
        let live = state
            .stage_delta(&staging, receipt, &received(config.path(), "live"))
            .unwrap();
        for path in orphaned.iter().chain([&live.path]) {
            backdate(path);
        }

        state.reclaim_orphaned_uploads(config.path());

        for path in &orphaned {
            assert!(!path.exists(), "{} was not reclaimed", path.display());
        }
        for path in recent.iter().chain([&live.path]) {
            assert!(path.exists(), "{} was reclaimed", path.display());
        }
    }
}
