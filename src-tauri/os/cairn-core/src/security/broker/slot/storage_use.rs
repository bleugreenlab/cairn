use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use cairn_common::authorization::{
    AuthorityDecision, AuthorityPrincipal, AuthorityReason, AuthorityRequest, OperationRef,
    PresignRecipient, SlotUseEnded, SlotUsePhase, SlotUseRecord, SlotUseWindow, StorageUsePurpose,
};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_secret_store::SecretBackend;
use cairn_storage::signing::{
    PresignS3Request, PresignedUrl, S3RequestSigner, SignableS3Request, SignedS3Headers,
    SignerError,
};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot};

use super::{presigned, refusal, Admitted, Asking, Pin, Refused, SlotS3Binding, SlotUseError};
use cairn_core_base::storage::LocalDb;

const LOG_TARGET: &str = "cairn::storage_use";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageCause {
    pub principal: AuthorityPrincipal,
    pub operation: Option<OperationRef>,
    pub appearance: Option<AppearanceSnapshot>,
}

impl StorageCause {
    pub fn orchestrator(device_id: &str) -> Self {
        Self::invoked(PrincipalRef::Machine {
            device_id: device_id.trim().to_string(),
        })
    }

    pub fn invoked(actor: PrincipalRef) -> Self {
        Self {
            principal: AuthorityPrincipal {
                actor: Some(actor),
                ..Default::default()
            },
            operation: None,
            appearance: None,
        }
    }

    pub fn invoked_as(actor: PrincipalRef, appearance: AppearanceSnapshot) -> Self {
        Self {
            appearance: Some(appearance),
            ..Self::invoked(actor)
        }
    }

    pub fn with_operation(mut self, operation: OperationRef) -> Self {
        self.operation = Some(operation);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowPolicy {
    pub max_age: Duration,
    pub max_uses: u64,
    pub idle_check: Duration,
}

impl WindowPolicy {
    pub const PRODUCTION: Self = Self {
        max_age: Duration::from_secs(15 * 60),
        max_uses: 10_000,
        idle_check: Duration::from_secs(60),
    };

    fn max_age_ms(&self) -> i64 {
        i64::try_from(self.max_age.as_millis()).unwrap_or(i64::MAX)
    }
}

#[doc(hidden)]
pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

#[doc(hidden)]
pub fn wall_clock() -> Clock {
    Arc::new(|| chrono::Utc::now().timestamp_millis())
}

fn label(purpose: StorageUsePurpose) -> String {
    format!("storage_backend {}", purpose.as_str())
}

pub(crate) struct RefusalGate {
    max_age_ms: i64,
    at: Mutex<Option<i64>>,
}

impl RefusalGate {
    fn new(policy: WindowPolicy) -> Arc<Self> {
        Arc::new(Self {
            max_age_ms: policy.max_age_ms(),
            at: Mutex::new(None),
        })
    }

    fn due(&self, now: i64) -> bool {
        let mut at = locked(&self.at);
        match *at {
            Some(last) if now - last < self.max_age_ms => false,
            _ => {
                *at = Some(now);
                true
            }
        }
    }

    fn clear(&self) {
        *locked(&self.at) = None;
    }
}

impl SlotS3Binding {
    pub fn session(
        self: &Arc<Self>,
        purpose: StorageUsePurpose,
        cause: StorageCause,
    ) -> Arc<StorageUse> {
        self.session_with(purpose, cause, WindowPolicy::PRODUCTION, wall_clock())
    }

    #[doc(hidden)]
    pub fn session_with(
        self: &Arc<Self>,
        purpose: StorageUsePurpose,
        cause: StorageCause,
        policy: WindowPolicy,
        clock: Clock,
    ) -> Arc<StorageUse> {
        self.gated_session(purpose, cause, policy, clock, None)
    }

    fn gated_session(
        self: &Arc<Self>,
        purpose: StorageUsePurpose,
        cause: StorageCause,
        policy: WindowPolicy,
        clock: Clock,
        gate: Option<Arc<RefusalGate>>,
    ) -> Arc<StorageUse> {
        let journal = Journal {
            db: self.db.clone(),
            purpose,
            principal: cause.principal,
            operation: cause.operation,
            appearance: cause.appearance,
            operation_id: uuid::Uuid::new_v4().to_string(),
        };
        let session = Arc::new(StorageUse {
            binding: self.clone(),
            writer: spawn_writer(journal.clone()),
            journal,
            policy,
            clock,
            gate,
            open: Arc::new(std::sync::OnceLock::new()),
            opening: Mutex::new(None),
            window: Arc::new(Mutex::new(Window::default())),
            requests: AtomicU64::new(0),
            counted: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            barriers: Barriers::default(),
        });
        if purpose.coalesced() {
            spawn_idle_close(&session);
        }
        session
    }
}

#[derive(Clone)]
struct Journal {
    db: Arc<LocalDb>,
    purpose: StorageUsePurpose,
    principal: AuthorityPrincipal,
    operation: Option<OperationRef>,
    appearance: Option<AppearanceSnapshot>,
    operation_id: String,
}

impl Journal {
    fn record(
        &self,
        operation_id: &str,
        phase: SlotUsePhase,
        window: Option<SlotUseWindow>,
        recipient: Option<PresignRecipient>,
    ) -> SlotUseRecord {
        SlotUseRecord {
            purpose: self.purpose,
            operation_id: operation_id.to_string(),
            phase,
            operation: self.operation.clone(),
            window,
            recipient,
            appearance: (phase != SlotUsePhase::Window)
                .then(|| self.appearance.clone())
                .flatten(),
        }
    }

    async fn append(&self, row: Row) {
        let (request, decision, record, decided_at, what) = match row {
            Row::Window {
                request,
                grant_id,
                closed,
            } => {
                let end = closed.end;
                let window = closed.into_window();
                (
                    request,
                    AuthorityDecision::AllowedByGrant {
                        grant_id,
                        reason: AuthorityReason::SecretSlotUse,
                    },
                    self.record(&self.operation_id, SlotUsePhase::Window, Some(window), None),
                    end,
                    "window",
                )
            }
            Row::Refusal { request, at } => (
                request,
                AuthorityDecision::Forbidden(AuthorityReason::SecretSlotUse),
                self.record(&self.operation_id, SlotUsePhase::Act, None, None),
                at,
                "refusal",
            ),
            Row::Flush(done) => {
                let _ = done.send(());
                return;
            }
        };
        if let Err(error) = crate::authorization::journal_slot(
            &self.db,
            &request,
            &self.principal,
            &decision,
            Some(record),
            decided_at,
        )
        .await
        {
            log::warn!(
                target: LOG_TARGET,
                "{} {}: a {what} was not journaled: {error}",
                self.purpose.as_str(),
                self.operation_id
            );
        }
    }
}

enum Row {
    Window {
        request: AuthorityRequest,
        grant_id: String,
        closed: Closed,
    },
    Refusal {
        request: AuthorityRequest,
        at: i64,
    },
    Flush(oneshot::Sender<()>),
}

fn spawn_writer(journal: Journal) -> Option<mpsc::UnboundedSender<Row>> {
    tokio::runtime::Handle::try_current().ok()?;
    let (rows, mut pending) = mpsc::unbounded_channel();
    cairn_common::task::spawn(async move {
        while let Some(row) = pending.recv().await {
            journal.append(row).await;
        }
    });
    Some(rows)
}

#[derive(Default)]
struct Window {
    start: Option<i64>,
    last: i64,
    uses: u64,
    keys: BTreeSet<String>,
    bytes: u64,
    seq: u64,
    ended: Option<SlotUseEnded>,
}

impl Window {
    fn take(&mut self, now: i64, ended: Option<SlotUseEnded>) -> Closed {
        self.seq += 1;
        let end = if self.uses > 0 { self.last } else { now };
        Closed {
            seq: self.seq,
            start: self.start.take().unwrap_or(end),
            end,
            uses: std::mem::take(&mut self.uses),
            keys: std::mem::take(&mut self.keys),
            bytes: std::mem::take(&mut self.bytes),
            ended,
        }
    }
}

struct Closed {
    seq: u64,
    start: i64,
    end: i64,
    uses: u64,
    keys: BTreeSet<String>,
    bytes: u64,
    ended: Option<SlotUseEnded>,
}

impl Closed {
    fn into_window(self) -> SlotUseWindow {
        let joined = self.keys.iter().cloned().collect::<Vec<_>>().join("\n");
        SlotUseWindow {
            seq: self.seq,
            window_start_ms: self.start,
            window_end_ms: self.end,
            use_count: self.uses,
            object_count: self.keys.len() as u64,
            bytes: self.bytes,
            keys_sha256: format!("{:x}", Sha256::digest(joined.as_bytes())),
            first_key: self.keys.first().cloned(),
            last_key: self.keys.last().cloned(),
            is_final: self.ended.is_some(),
            ended: self.ended,
        }
    }
}

#[derive(Clone)]
struct Opened {
    pin: Pin,
    request: AuthorityRequest,
}

pub(crate) enum Failure {
    Signer(SignerError),
    Ended(SlotUseEnded),
}

#[derive(Clone)]
enum OpenFailure {
    Unavailable(String),
    Ended(SlotUseEnded),
}

// WHY: the opening runs as its own task, so a cancelled request neither
// abandons nor repeats it.
type Opening = futures_util::future::Shared<
    futures_util::future::BoxFuture<'static, Result<Opened, OpenFailure>>,
>;

#[cfg(any(test, feature = "test-utils"))]
type Barrier = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
struct Barriers {
    open: Mutex<Option<Barrier>>,
    count: Mutex<Option<Barrier>>,
}

#[cfg(any(test, feature = "test-utils"))]
async fn pass(barrier: Option<Barrier>) {
    if let Some((entered, release)) = barrier {
        let _ = entered.send(());
        let _ = release.await;
    }
}

pub struct StorageUse {
    binding: Arc<SlotS3Binding>,
    journal: Journal,
    writer: Option<mpsc::UnboundedSender<Row>>,
    policy: WindowPolicy,
    clock: Clock,
    gate: Option<Arc<RefusalGate>>,
    open: Arc<std::sync::OnceLock<Opened>>,
    opening: Mutex<Option<Opening>>,
    window: Arc<Mutex<Window>>,
    requests: AtomicU64,
    counted: AtomicU64,
    #[cfg(any(test, feature = "test-utils"))]
    barriers: Barriers,
}

struct OpeningTask {
    binding: Arc<SlotS3Binding>,
    journal: Journal,
    writer: Option<mpsc::UnboundedSender<Row>>,
    gate: Option<Arc<RefusalGate>>,
    clock: Clock,
    open: Arc<std::sync::OnceLock<Opened>>,
    window: Arc<Mutex<Window>>,
    #[cfg(any(test, feature = "test-utils"))]
    barrier: Option<Barrier>,
}

impl OpeningTask {
    async fn run(self) -> Result<Opened, OpenFailure> {
        let purpose = label(self.journal.purpose);
        if let Some(ended) = locked(&self.window).ended {
            return Err(OpenFailure::Ended(ended));
        }
        let backend = self
            .binding
            .backend()
            .map_err(|error| OpenFailure::Unavailable(error.to_string()))?;
        let refused = |refused: Refused| match refused {
            Refused::Unavailable(reason) => OpenFailure::Unavailable(reason),
            Refused::Absent | Refused::Denied(_) => OpenFailure::Ended(SlotUseEnded::Refused),
        };
        if let Some(gate) = &self.gate {
            let record =
                self.journal
                    .record(&self.journal.operation_id, SlotUsePhase::Act, None, None);
            let asking = if gate.due((self.clock)()) {
                Asking::RefusalOnly {
                    principal: &self.journal.principal,
                    record: &record,
                }
            } else {
                Asking::Probe
            };
            self.binding
                .admit_use(&*backend, asking, &purpose)
                .await
                .map_err(refused)?;
        }
        let phase = if self.journal.purpose.coalesced() {
            SlotUsePhase::Open
        } else {
            SlotUsePhase::Act
        };
        let record = self
            .journal
            .record(&self.journal.operation_id, phase, None, None);
        let admitted = self
            .binding
            .admit_use(
                &*backend,
                Asking::Use {
                    principal: &self.journal.principal,
                    record: Some(&record),
                },
                &purpose,
            )
            .await
            .map_err(refused)?;
        #[cfg(any(test, feature = "test-utils"))]
        pass(self.barrier).await;
        let opened = Opened {
            pin: admitted.pin(),
            request: admitted.request.clone(),
        };
        {
            let mut window = locked(&self.window);
            let _ = self.open.set(opened.clone());
            if let (Some(ended), true) = (window.ended, self.journal.purpose.coalesced()) {
                let closed = window.take((self.clock)(), Some(ended));
                send_row(
                    &self.writer,
                    &self.journal,
                    Row::Window {
                        request: opened.request.clone(),
                        grant_id: opened.pin.grant_id.clone(),
                        closed,
                    },
                );
            }
        }
        if let Some(gate) = &self.gate {
            gate.clear();
        }
        Ok(opened)
    }
}

// WHY: callers hold the window lock, so rows reach the journal in the order
// they were decided.
fn send_row(writer: &Option<mpsc::UnboundedSender<Row>>, journal: &Journal, row: Row) {
    match writer {
        Some(writer) if writer.send(row).is_ok() => {}
        _ => log::warn!(
            target: LOG_TARGET,
            "{} {}: no writer; a row is not journaled",
            journal.purpose.as_str(),
            journal.operation_id
        ),
    }
}

impl StorageUse {
    pub fn purpose(&self) -> StorageUsePurpose {
        self.journal.purpose
    }

    pub fn operation_id(&self) -> &str {
        &self.journal.operation_id
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn counted(&self) -> u64 {
        self.counted.load(Ordering::SeqCst)
    }

    fn label(&self) -> String {
        label(self.journal.purpose)
    }

    fn denied(&self) -> SignerError {
        SignerError::Denied(refusal(&self.binding.name))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Window> {
        locked(&self.window)
    }

    pub fn ended(&self) -> Option<SlotUseEnded> {
        self.lock().ended
    }

    fn send(&self, row: Row) {
        send_row(&self.writer, &self.journal, row);
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn hold_opening(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        Self::hold(&self.barriers.open)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn hold_count(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        Self::hold(&self.barriers.count)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn hold(slot: &Mutex<Option<Barrier>>) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, at) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *locked(slot) = Some((entered, released));
        (at, release)
    }

    fn send_window(&self, closed: Closed) {
        if let Some(opened) = self.open.get() {
            self.send(Row::Window {
                request: opened.request.clone(),
                grant_id: opened.pin.grant_id.clone(),
                closed,
            });
        }
    }

    #[doc(hidden)]
    pub async fn flush(&self) {
        let (done, written) = oneshot::channel();
        if self
            .writer
            .as_ref()
            .is_some_and(|writer| writer.send(Row::Flush(done)).is_ok())
        {
            let _ = written.await;
        }
    }

    pub(crate) async fn sign_inner(
        &self,
        request: &SignableS3Request,
    ) -> Result<SignedS3Headers, Failure> {
        let purpose = self.label();
        let binding = &self.binding;
        binding
            .check_target(&request.url, &request.region, false, &purpose)
            .map_err(Failure::Signer)?;
        if let Some(ended) = self.ended() {
            return Err(Failure::Ended(ended));
        }
        let backend = binding.backend().map_err(Failure::Signer)?;
        let admitted = self.admitted(&*backend).await?;
        let values = match binding.unseal_keys(&*backend, &admitted, &purpose) {
            Ok(values) => values,
            Err(SlotUseError::StoreUnavailable(reason)) => {
                return Err(Failure::Signer(SignerError::Unavailable(reason)))
            }
            Err(SlotUseError::Refused(_)) => return Err(self.lost_pin(&*backend).await),
        };
        let signed = binding
            .with_credentials(&values, |credentials| {
                cairn_storage::signing::sign_request_with(credentials, request)
            })
            .map_err(Failure::Signer)?;
        drop(values);
        #[cfg(any(test, feature = "test-utils"))]
        {
            let barrier = locked(&self.barriers.count).take();
            pass(barrier).await;
        }
        let key = binding.object_key(&request.url);
        let class = request_class(&request.method, &request.url, key.is_some());
        if !self.release(key, request.payload_len) {
            return Err(Failure::Ended(
                self.ended().unwrap_or(SlotUseEnded::Refused),
            ));
        }
        self.requests.fetch_add(1, Ordering::Relaxed);
        log::debug!(
            target: LOG_TARGET,
            "{} {} {} {class}",
            self.journal.purpose.as_str(),
            self.journal.operation_id,
            request.method,
        );
        Ok(signed)
    }

    async fn opened(&self) -> Result<Opened, Failure> {
        if let Some(opened) = self.open.get() {
            return Ok(opened.clone());
        }
        let opening = {
            let mut slot = locked(&self.opening);
            slot.get_or_insert_with(|| self.spawn_opening()).clone()
        };
        match opening.clone().await {
            Ok(opened) => Ok(opened),
            Err(OpenFailure::Unavailable(reason)) => {
                let mut slot = locked(&self.opening);
                if slot
                    .as_ref()
                    .is_some_and(|current| current.ptr_eq(&opening))
                {
                    *slot = None;
                }
                Err(Failure::Signer(SignerError::Unavailable(reason)))
            }
            Err(OpenFailure::Ended(ended)) => {
                self.end(ended, false);
                Err(Failure::Ended(ended))
            }
        }
    }

    fn spawn_opening(&self) -> Opening {
        use futures_util::FutureExt;
        let task = OpeningTask {
            binding: self.binding.clone(),
            journal: self.journal.clone(),
            writer: self.writer.clone(),
            gate: self.gate.clone(),
            clock: self.clock.clone(),
            open: self.open.clone(),
            window: self.window.clone(),
            #[cfg(any(test, feature = "test-utils"))]
            barrier: locked(&self.barriers.open).take(),
        };
        let running = cairn_common::task::spawn(task.run());
        async move {
            running.await.unwrap_or_else(|_| {
                Err(OpenFailure::Unavailable(
                    "the storage operation's opening was interrupted".into(),
                ))
            })
        }
        .boxed()
        .shared()
    }

    async fn admitted(&self, backend: &dyn SecretBackend) -> Result<Admitted, Failure> {
        let opened = self.opened().await?;
        match self
            .binding
            .admit_use(backend, Asking::Pinned(&opened.pin), &self.label())
            .await
        {
            Ok(admitted) => Ok(admitted),
            Err(Refused::Unavailable(reason)) => {
                Err(Failure::Signer(SignerError::Unavailable(reason)))
            }
            Err(Refused::Absent | Refused::Denied(_)) => Err(self.lost_pin(backend).await),
        }
    }

    async fn lost_pin(&self, backend: &dyn SecretBackend) -> Failure {
        let Some(opened) = self.open.get() else {
            self.end(SlotUseEnded::Refused, false);
            return Failure::Ended(SlotUseEnded::Refused);
        };
        let ended = match self
            .binding
            .admit_use(backend, Asking::Probe, &self.label())
            .await
        {
            // WHY: the same grant admits it again, so the refusal did not hold and only
            // this request is refused.
            Ok(admitted) if admitted.pin() == opened.pin => return Failure::Signer(self.denied()),
            Ok(_) => SlotUseEnded::Superseded,
            Err(Refused::Unavailable(reason)) => {
                return Failure::Signer(SignerError::Unavailable(reason))
            }
            Err(Refused::Absent | Refused::Denied(_)) => SlotUseEnded::Refused,
        };
        let journal_refusal = ended == SlotUseEnded::Refused
            && self
                .gate
                .as_ref()
                .is_none_or(|gate| gate.due((self.clock)()));
        self.end(ended, journal_refusal);
        self.flush().await;
        Failure::Ended(ended)
    }

    fn end(&self, ended: SlotUseEnded, journal_refusal: bool) -> bool {
        let now = (self.clock)();
        let mut window = self.lock();
        if window.ended.is_some() {
            return false;
        }
        window.ended = Some(ended);
        let Some(opened) = self.open.get() else {
            return true;
        };
        if self.journal.purpose.coalesced() {
            let closed = window.take(now, Some(ended));
            self.send_window(closed);
        }
        if journal_refusal {
            self.send(Row::Refusal {
                request: opened.request.clone(),
                at: now,
            });
        }
        true
    }

    fn release(&self, key: Option<String>, bytes: u64) -> bool {
        let max_age = self.policy.max_age_ms();
        let mut window = self.lock();
        if window.ended.is_some() {
            return false;
        }
        // WHY: read under the lock and never behind the last use; a time read before
        // a racing release would end the window before it starts, and the journal
        // refuses that row.
        let now = (self.clock)().max(window.last);
        if !self.journal.purpose.coalesced() {
            return true;
        }
        if window.uses > 0 && window.start.is_some_and(|start| now - start >= max_age) {
            let closed = window.take(now, None);
            self.send_window(closed);
        }
        window.start.get_or_insert(now);
        window.last = now;
        window.uses += 1;
        window.bytes = window.bytes.saturating_add(bytes);
        if let Some(key) = key {
            window.keys.insert(key);
        }
        self.counted.fetch_add(1, Ordering::SeqCst);
        if window.uses >= self.policy.max_uses {
            let closed = window.take(now, None);
            self.send_window(closed);
        }
        true
    }

    fn close_aged(&self) {
        let now = (self.clock)();
        let mut window = self.lock();
        let aged = window.ended.is_none()
            && window.uses > 0
            && window
                .start
                .is_some_and(|start| now - start >= self.policy.max_age_ms());
        if aged {
            let closed = window.take(now, None);
            self.send_window(closed);
        }
    }

    pub async fn finish(&self) {
        self.finish_with(SlotUseEnded::Finished).await
    }

    pub(crate) async fn finish_with(&self, ended: SlotUseEnded) {
        let ended_now = self.end(ended, false);
        // WHY: an opening under way may have written its row without recording its
        // pin; it queues the final window when it lands, so wait for it before
        // draining the writer.
        let opening = locked(&self.opening).clone();
        if let Some(opening) = opening {
            let _ = opening.await;
        }
        self.flush().await;
        if ended_now && !self.journal.purpose.coalesced() && self.open.get().is_some() {
            log::debug!(
                target: LOG_TARGET,
                "{} {} finished after {} requests",
                self.journal.purpose.as_str(),
                self.journal.operation_id,
                self.requests.load(Ordering::Relaxed)
            );
        }
    }

    pub async fn presign(
        &self,
        request: &PresignS3Request,
        recipient: PresignRecipient,
    ) -> Result<PresignedUrl, SignerError> {
        if recipient.validate().is_err() {
            return Err(SignerError::InvalidRequest("presign recipient"));
        }
        if self.journal.purpose != StorageUsePurpose::Presign {
            return Err(SignerError::InvalidRequest("presign is its own purpose"));
        }
        let ttl = request.ttl;
        if ttl.subsec_nanos() != 0 || ttl.is_zero() || ttl > cairn_storage::signing::MAX_PRESIGN_TTL
        {
            return Err(SignerError::InvalidTtl);
        }
        if !matches!(
            request.method,
            reqwest::Method::GET | reqwest::Method::PUT | reqwest::Method::HEAD
        ) {
            return Err(SignerError::InvalidRequest("presign method"));
        }
        if request
            .signing_time
            .checked_add(ttl)
            .is_none_or(|expires| expires <= std::time::SystemTime::now())
        {
            return Err(SignerError::Expired);
        }
        let purpose = self.label();
        let binding = &self.binding;
        if request.upload_part.is_some() {
            let mut upload_id = false;
            let mut part_number = false;
            if request.method != reqwest::Method::PUT {
                return Err(SignerError::InvalidRequest("upload part method"));
            }
            for (name, value) in request.url.query_pairs() {
                match name.as_ref() {
                    "uploadId"
                        if !upload_id
                            && !value.is_empty()
                            && value.len() <= 4096
                            && !value.chars().any(char::is_control) =>
                    {
                        upload_id = true;
                    }
                    "partNumber"
                        if !part_number
                            && value.parse::<u32>().is_ok_and(|n| {
                                (1..=10_000).contains(&n) && n.to_string() == value
                            }) =>
                    {
                        part_number = true;
                    }
                    _ => return Err(SignerError::InvalidRequest("upload part query")),
                }
            }
            if !upload_id || !part_number {
                return Err(SignerError::InvalidRequest("upload part query"));
            }
            let mut object = request.url.clone();
            object.set_query(None);
            binding.check_target(&object, &request.region, true, &purpose)?;
        } else {
            binding.check_target(&request.url, &request.region, true, &purpose)?;
        }
        let backend = binding.backend()?;
        let record = self.journal.record(
            &uuid::Uuid::new_v4().to_string(),
            SlotUsePhase::Act,
            None,
            Some(recipient),
        );
        let admitted = binding
            .admit_use(
                &*backend,
                Asking::Use {
                    principal: &self.journal.principal,
                    record: Some(&record),
                },
                &purpose,
            )
            .await
            .map_err(|refused| signer_error(super::use_error(&binding.name, &purpose, refused)))?;
        let values = binding
            .unseal_keys(&*backend, &admitted, &purpose)
            .map_err(signer_error)?;
        let url = binding.with_credentials(&values, |credentials| {
            cairn_storage::signing::presign_url_with(credentials, request)
        })?;
        presigned::hold(&binding.scope, &binding.name, &url)?;
        Ok(url)
    }
}

fn signer_error(error: SlotUseError) -> SignerError {
    match error {
        SlotUseError::Refused(text) => SignerError::Denied(text),
        SlotUseError::StoreUnavailable(text) => SignerError::Unavailable(text),
    }
}

fn request_class(method: &reqwest::Method, url: &url::Url, names_object: bool) -> &'static str {
    let has = |name: &str| url.query_pairs().any(|(key, _)| key == name);
    match *method {
        reqwest::Method::HEAD => "head",
        reqwest::Method::GET if !names_object => "list",
        reqwest::Method::GET => "get",
        reqwest::Method::PUT if has("partNumber") => "part",
        reqwest::Method::PUT => "put",
        reqwest::Method::POST if has("uploads") => "create",
        reqwest::Method::POST if has("uploadId") => "complete",
        reqwest::Method::DELETE if has("uploadId") => "abort",
        reqwest::Method::DELETE => "delete",
        _ => "other",
    }
}

impl Drop for StorageUse {
    fn drop(&mut self) {
        self.end(SlotUseEnded::Dropped, false);
    }
}

#[async_trait::async_trait]
impl S3RequestSigner for StorageUse {
    async fn sign_request(
        &self,
        request: &SignableS3Request,
    ) -> Result<SignedS3Headers, SignerError> {
        self.sign_inner(request)
            .await
            .map_err(|failure| match failure {
                Failure::Signer(error) => error,
                Failure::Ended(_) => self.denied(),
            })
    }

    async fn presign_url(&self, _: &PresignS3Request) -> Result<PresignedUrl, SignerError> {
        Err(SignerError::InvalidRequest("presign names a recipient"))
    }
}

fn spawn_idle_close(session: &Arc<StorageUse>) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let weak: Weak<StorageUse> = Arc::downgrade(session);
    let every = session.policy.idle_check;
    cairn_common::task::spawn(async move {
        let mut ticks = tokio::time::interval(every);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            let Some(session) = weak.upgrade() else {
                break;
            };
            if session.ended().is_some() {
                break;
            }
            session.close_aged();
        }
    });
}

#[derive(Clone, Copy)]
pub enum CoalescedS3Purpose {
    Archive,
    Bucket,
    Attachment,
}

impl CoalescedS3Purpose {
    fn purposes(self) -> (StorageUsePurpose, StorageUsePurpose) {
        use StorageUsePurpose::{
            ArchiveRead, ArchiveWrite, AttachmentRead, AttachmentWrite, BucketRead, BucketWrite,
        };
        match self {
            Self::Archive => (ArchiveRead, ArchiveWrite),
            Self::Bucket => (BucketRead, BucketWrite),
            Self::Attachment => (AttachmentRead, AttachmentWrite),
        }
    }
}

pub struct CoalescedS3Signer {
    binding: Arc<SlotS3Binding>,
    cause: StorageCause,
    policy: WindowPolicy,
    clock: Clock,
    gate: Arc<RefusalGate>,
    read: Mutex<Arc<StorageUse>>,
    write: Mutex<Arc<StorageUse>>,
    shut: std::sync::atomic::AtomicBool,
}

impl CoalescedS3Signer {
    pub fn new(
        purpose: CoalescedS3Purpose,
        binding: Arc<SlotS3Binding>,
        cause: StorageCause,
    ) -> Arc<Self> {
        Self::with_policy(
            purpose,
            binding,
            cause,
            WindowPolicy::PRODUCTION,
            wall_clock(),
        )
    }

    #[doc(hidden)]
    pub fn with_policy(
        purpose: CoalescedS3Purpose,
        binding: Arc<SlotS3Binding>,
        cause: StorageCause,
        policy: WindowPolicy,
        clock: Clock,
    ) -> Arc<Self> {
        let (read, write) = purpose.purposes();
        let gate = RefusalGate::new(policy);
        let session = |purpose| {
            binding.gated_session(
                purpose,
                cause.clone(),
                policy,
                clock.clone(),
                Some(gate.clone()),
            )
        };
        Arc::new(Self {
            read: Mutex::new(session(read)),
            write: Mutex::new(session(write)),
            binding,
            cause,
            policy,
            clock,
            gate,
            shut: std::sync::atomic::AtomicBool::new(false),
        })
    }

    pub fn binding(&self) -> &Arc<SlotS3Binding> {
        &self.binding
    }

    pub fn cause(&self) -> &StorageCause {
        &self.cause
    }

    pub async fn finish(&self) {
        // WHY: admission closes and both sessions end before anything is awaited,
        // so a caller that stops waiting leaves nothing signing.
        self.shut.store(true, Ordering::SeqCst);
        let sessions: Vec<_> = [&self.read, &self.write]
            .into_iter()
            .map(|slot| {
                let session = locked(slot).clone();
                session.end(SlotUseEnded::Shutdown, false);
                session
            })
            .collect();
        for session in sessions {
            session.finish_with(SlotUseEnded::Shutdown).await;
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn read_session(&self) -> Arc<StorageUse> {
        locked(&self.read).clone()
    }

    fn slot(&self, method: &reqwest::Method) -> &Mutex<Arc<StorageUse>> {
        if matches!(*method, reqwest::Method::GET | reqwest::Method::HEAD) {
            &self.read
        } else {
            &self.write
        }
    }

    fn replace(
        &self,
        slot: &Mutex<Arc<StorageUse>>,
        ended: &Arc<StorageUse>,
    ) -> Option<Arc<StorageUse>> {
        let mut current = locked(slot);
        if self.shut.load(Ordering::SeqCst) {
            return None;
        }
        if Arc::ptr_eq(&current, ended) {
            *current = self.binding.gated_session(
                ended.journal.purpose,
                self.cause.clone(),
                self.policy,
                self.clock.clone(),
                Some(self.gate.clone()),
            );
        }
        Some(current.clone())
    }
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[async_trait::async_trait]
impl S3RequestSigner for CoalescedS3Signer {
    async fn sign_request(
        &self,
        request: &SignableS3Request,
    ) -> Result<SignedS3Headers, SignerError> {
        let slot = self.slot(&request.method);
        let session = locked(slot).clone();
        if self.shut.load(Ordering::SeqCst) {
            return Err(session.denied());
        }
        let ended = match session.sign_inner(request).await {
            Ok(signed) => return Ok(signed),
            Err(Failure::Signer(error)) => return Err(error),
            Err(Failure::Ended(ended)) => ended,
        };
        match ended {
            _ if self.shut.load(Ordering::SeqCst) => return Err(session.denied()),
            SlotUseEnded::Superseded => {}
            SlotUseEnded::Refused | SlotUseEnded::Dropped => {
                let backend = self.binding.backend()?;
                let record = session.journal.record(
                    &uuid::Uuid::new_v4().to_string(),
                    SlotUsePhase::Act,
                    None,
                    None,
                );
                let asking = if self.gate.due((self.clock)()) {
                    Asking::RefusalOnly {
                        principal: &session.journal.principal,
                        record: &record,
                    }
                } else {
                    Asking::Probe
                };
                match self
                    .binding
                    .admit_use(&*backend, asking, &label(session.journal.purpose))
                    .await
                {
                    Ok(_) => {}
                    Err(Refused::Unavailable(reason)) => {
                        return Err(SignerError::Unavailable(reason))
                    }
                    Err(Refused::Absent | Refused::Denied(_)) => return Err(session.denied()),
                }
            }
            SlotUseEnded::Finished | SlotUseEnded::Shutdown => return Err(session.denied()),
        }
        session.flush().await;
        let Some(fresh) = self.replace(slot, &session) else {
            return Err(session.denied());
        };
        match fresh.sign_inner(request).await {
            Ok(signed) => Ok(signed),
            Err(Failure::Signer(error)) => Err(error),
            Err(Failure::Ended(_)) => Err(fresh.denied()),
        }
    }

    async fn presign_url(&self, _: &PresignS3Request) -> Result<PresignedUrl, SignerError> {
        Err(SignerError::InvalidRequest("presign names a recipient"))
    }
}
