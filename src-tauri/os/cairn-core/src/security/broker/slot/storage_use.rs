//! A storage backend's use of its secret slot, journaled per operation rather
//! than per signed request (`docs/secret-redaction.md`, "Object storage
//! signs; it does not hold keys").
//!
//! A [`StorageUse`] is one operation's signer: a purpose from the closed
//! [`StorageUsePurpose`] set and the principal that caused it. Its first
//! request runs the journaled admission before anything is signed, writing
//! the operation's opening row (a windowed purpose) or its one act row (a
//! per-act purpose); if that row cannot be written, nothing is signed. That
//! admission pins the grant and generation it found. Every later request is
//! checked against the pin, unjournaled, with the origin, bucket and region
//! checks before it, and signed with credentials borrowed for the call. The
//! opening is serialized: when it is refused, the session ends inside the same
//! serialized step, so requests queued behind it journal nothing more.
//!
//! A windowed purpose counts its uses into windows, each closed at
//! [`WindowPolicy::max_age`] or [`WindowPolicy::max_uses`]. A closed window,
//! a final window and a refusal row are handed, under the window lock, to the
//! session's own writer task, which appends them in order. Cancelling the
//! request that closed a window (a drain stopping its workers) cannot lose it,
//! and [`StorageUse::finish`] waits for the writer to drain. A crash loses at
//! most the counts not yet appended, never the fact the operation ran.
//!
//! A session that loses its pin ends and is never reused: `Superseded` when a
//! different grant or generation admits the slot now (a rotation), `Refused`
//! (with one refusal row) when nothing does. A scoped operation fails closed
//! and the next one opens anew; the process-lifetime [`ArchiveSigner`] opens a
//! fresh session itself, a fresh journaled decision, after the old session's
//! rows are written. Its two sessions share one [`RefusalGate`], so the
//! archive journals at most one refusal per window however it is refused.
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

/// The per-request log target: purpose, operation and request class, never a
/// URL, key, header or credential. Logs are not permanent; the journal is.
const LOG_TARGET: &str = "cairn::storage_use";

/// Who caused a storage operation, and which operation it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageCause {
    pub principal: AuthorityPrincipal,
    pub operation: Option<OperationRef>,
    /// How an invoker verifiably appeared, for an act someone asked for.
    pub appearance: Option<AppearanceSnapshot>,
}

impl StorageCause {
    /// Work this installation's orchestrator does on its own (the archive,
    /// the drain, a scheduled backup), as the installation's machine.
    pub fn orchestrator(device_id: &str) -> Self {
        Self::invoked(PrincipalRef::Machine {
            device_id: device_id.trim().to_string(),
        })
    }

    /// An act the verified invoker `actor` caused.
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

    /// An act the verified invoker `actor` caused, appearing as `appearance`.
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

/// When a window closes: at `max_age` after its first use, or at `max_uses`,
/// whichever comes first. An idle session looks for an aged window every
/// `idle_check`.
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

/// Milliseconds since the epoch; injectable so tests can move time.
pub(crate) type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

pub(crate) fn wall_clock() -> Clock {
    Arc::new(|| chrono::Utc::now().timestamp_millis())
}

fn label(purpose: StorageUsePurpose) -> String {
    format!("storage_backend {}", purpose.as_str())
}

/// When a refused signer may journal its next refusal: once, then at most
/// once per window while it stays refused. Shared by the archive's sessions.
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

    /// Whether a refusal row is due at `now`; claims it when it is.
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

    /// A grant admits the slot again: the next refusal is due at once.
    fn clear(&self) {
        *locked(&self.at) = None;
    }
}

impl SlotS3Binding {
    /// A session signing for `purpose` on behalf of `cause`, journaled per
    /// operation under [`WindowPolicy::PRODUCTION`].
    pub fn session(
        self: &Arc<Self>,
        purpose: StorageUsePurpose,
        cause: StorageCause,
    ) -> Arc<StorageUse> {
        self.session_with(purpose, cause, WindowPolicy::PRODUCTION, wall_clock())
    }

    pub(crate) fn session_with(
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
            #[cfg(test)]
            barriers: Barriers::default(),
        });
        if purpose.coalesced() {
            spawn_idle_close(&session);
        }
        session
    }
}

/// What a session journals under, owned so its writer can outlive any one
/// request.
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

/// One row for a session's writer, in the order the session decided it.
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
    /// Answered once every row sent before it is appended.
    Flush(oneshot::Sender<()>),
}

/// The session's writer: a task that appends its rows in order, owned by no
/// request, so cancelling a request never drops a row it decided. It ends
/// once the session is gone and its last row is written.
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

/// The open window's counts, and the session's end once it has one.
#[derive(Default)]
struct Window {
    /// The window's first use; `None` while it has none.
    start: Option<i64>,
    last: i64,
    uses: u64,
    keys: BTreeSet<String>,
    bytes: u64,
    /// The last window's sequence number; the next is one more.
    seq: u64,
    ended: Option<SlotUseEnded>,
}

impl Window {
    /// Close the open window, numbering it before the lock is released so
    /// concurrent closes never share a number.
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

/// A closed window, ready to append.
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

/// What a session's journaled opening admitted.
#[derive(Clone)]
struct Opened {
    pin: Pin,
    request: AuthorityRequest,
}

/// Why a session did not sign: the signer's own error, or that the session
/// has ended and must not be used again.
pub(crate) enum Failure {
    Signer(SignerError),
    Ended(SlotUseEnded),
}

/// Why the opening did not open: the store could not answer (retryable), or
/// the session ended.
#[derive(Clone)]
enum OpenFailure {
    Unavailable(String),
    Ended(SlotUseEnded),
}

/// The one opening of a session, shared by every request waiting on it. It
/// runs as its own task, so no request's cancellation abandons or repeats it.
type Opening = futures_util::future::Shared<
    futures_util::future::BoxFuture<'static, Result<Opened, OpenFailure>>,
>;

/// A pause point a test holds a transition at.
#[cfg(test)]
type Barrier = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[cfg(test)]
#[derive(Default)]
struct Barriers {
    /// After the opening's row is written, before its pin is recorded.
    open: Mutex<Option<Barrier>>,
    /// After a request is signed, before it is counted and released.
    count: Mutex<Option<Barrier>>,
}

#[cfg(test)]
async fn pass(barrier: Option<Barrier>) {
    if let Some((entered, release)) = barrier {
        let _ = entered.send(());
        let _ = release.await;
    }
}

/// One storage operation's signer. See the module docs.
pub struct StorageUse {
    binding: Arc<SlotS3Binding>,
    journal: Journal,
    writer: Option<mpsc::UnboundedSender<Row>>,
    policy: WindowPolicy,
    clock: Clock,
    /// The archive's shared refusal limit; `None` for a scoped operation,
    /// which journals its one refusal itself.
    gate: Option<Arc<RefusalGate>>,
    /// The pin the opening admitted, recorded under the window lock.
    open: Arc<std::sync::OnceLock<Opened>>,
    opening: Mutex<Option<Opening>>,
    window: Arc<Mutex<Window>>,
    requests: AtomicU64,
    /// Uses counted into windows, for tests that check none is lost.
    counted: AtomicU64,
    #[cfg(test)]
    barriers: Barriers,
}

/// What the opening task owns: everything it journals and records, so it
/// finishes the same way whoever is still waiting for it.
struct OpeningTask {
    binding: Arc<SlotS3Binding>,
    journal: Journal,
    writer: Option<mpsc::UnboundedSender<Row>>,
    gate: Option<Arc<RefusalGate>>,
    clock: Clock,
    open: Arc<std::sync::OnceLock<Opened>>,
    window: Arc<Mutex<Window>>,
    #[cfg(test)]
    barrier: Option<Barrier>,
}

impl OpeningTask {
    /// The journaled opening (or the per-act row): a gated (archive) session
    /// first asks, journaling only a due refusal. On success the pin is
    /// recorded under the window lock; a session that ended while this ran
    /// gets its final window here, since `end` saw no pin to close one under.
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
        #[cfg(test)]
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

/// Hand `row` to a session's writer, called with the window lock held so
/// rows reach the journal in the order they were decided.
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

    /// How many uses this session counted into its windows.
    #[cfg(test)]
    pub(crate) fn counted(&self) -> u64 {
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

    /// Why the session ended, once it has.
    pub fn ended(&self) -> Option<SlotUseEnded> {
        self.lock().ended
    }

    /// Hand `row` to the writer. Called with the window lock held, so rows
    /// reach the journal in the order they were decided.
    fn send(&self, row: Row) {
        send_row(&self.writer, &self.journal, row);
    }

    /// Hold this session's opening after its row is written, before its pin
    /// is recorded: returns when it got there, and what releases it.
    #[cfg(test)]
    pub(crate) fn hold_opening(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        Self::hold(&self.barriers.open)
    }

    /// Hold this session's next signed request before it is counted.
    #[cfg(test)]
    pub(crate) fn hold_count(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        Self::hold(&self.barriers.count)
    }

    #[cfg(test)]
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

    /// Wait until every row decided so far is appended.
    pub(crate) async fn flush(&self) {
        let (done, written) = oneshot::channel();
        if self
            .writer
            .as_ref()
            .is_some_and(|writer| writer.send(Row::Flush(done)).is_ok())
        {
            let _ = written.await;
        }
    }

    /// Sign one request, or say why not.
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
            // The slot moved past the pinned generation between the check
            // and the unseal.
            Err(SlotUseError::Refused(_)) => return Err(self.lost_pin(&*backend).await),
        };
        let signed = binding
            .with_credentials(&values, |credentials| {
                cairn_storage::signing::sign_request_with(credentials, request)
            })
            .map_err(Failure::Signer)?;
        drop(values);
        #[cfg(test)]
        {
            let barrier = locked(&self.barriers.count).take();
            pass(barrier).await;
        }
        let key = binding.object_key(&request.url);
        let class = request_class(&request.method, &request.url, key.is_some());
        // Counting and releasing the headers are one step against `end`: a
        // signed request either lands in a window (or under the act) or is
        // refused, never returned uncounted.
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

    /// The opening: the shared one in flight, or a new one when none is.
    /// A store that could not answer leaves no opening behind, so the next
    /// request asks again; a refusal ends the session for every waiter.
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
            #[cfg(test)]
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

    /// The admission for one request: the operation's journaled opening
    /// (shared, run once), then the unjournaled check against its pin.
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

    /// The pinned grant no longer admits this session. End it `Superseded`
    /// when another grant or generation admits the slot now, else `Refused`
    /// with one refusal row (through the gate, for the archive); either way
    /// the open window is appended as final.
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
            // The same grant admits it again: a refusal that did not hold.
            // Only this request is refused.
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

    /// End the session, handing its final window (an opened windowed
    /// session) and, when asked, its refusal to the writer, in that order.
    /// `false` when it had already ended.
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

    /// Release one signed request: refused (`false`) if the session has
    /// ended, else counted into the open window (a windowed purpose), closing
    /// the window first when it has aged out and after when it is full.
    fn release(&self, key: Option<String>, bytes: u64) -> bool {
        let max_age = self.policy.max_age_ms();
        let mut window = self.lock();
        if window.ended.is_some() {
            return false;
        }
        // Read under the lock and never behind the last use: a time read
        // before a racing release would end the window before it starts,
        // and the journal refuses such a row.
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

    /// Close the open window if it has uses and has aged out.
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

    /// The operation is done: append the last window as final (even when it
    /// is empty), end the session, and wait until its rows are written. A
    /// session that never opened writes nothing; one whose opening is still
    /// in flight gets its final window when the opening lands.
    pub async fn finish(&self) {
        self.finish_with(SlotUseEnded::Finished).await
    }

    pub(crate) async fn finish_with(&self, ended: SlotUseEnded) {
        let ended_now = self.end(ended, false);
        // An opening already under way may have written its row without yet
        // recording its pin; it queues the final window when it lands, so wait
        // for it before draining the writer.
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

    /// Presign one object URL for `recipient`: its own act, journaled as one
    /// row naming the recipient before the URL exists. The recipient is
    /// checked before the slot is read; only a session opened for
    /// [`StorageUsePurpose::Presign`] presigns.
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
        // A lifetime or method the helper would refuse is refused before
        // the slot is touched.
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
        // A URL already dead when signed could not be held for scrubbing.
        if request
            .signing_time
            .checked_add(ttl)
            .is_none_or(|expires| expires <= std::time::SystemTime::now())
        {
            return Err(SignerError::Expired);
        }
        let purpose = self.label();
        let binding = &self.binding;
        binding.check_target(&request.url, &request.region, true, &purpose)?;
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
        // Only a URL whose signature is held for scrubbing is returned.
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

/// What kind of S3 request this is, for the log: never its URL or key.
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
    /// Hand the open window to the writer as final, `Dropped`; the writer
    /// appends it after everything before it. Without a runtime there is no
    /// writer, and the window's counts are lost.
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

    /// Refused: a presigned URL is handed to someone, so it is presigned only
    /// through [`StorageUse::presign`], which names them.
    async fn presign_url(&self, _: &PresignS3Request) -> Result<PresignedUrl, SignerError> {
        Err(SignerError::InvalidRequest("presign names a recipient"))
    }
}

/// Close a windowed session's aged window while it is idle, so a quiet
/// operation still journals within about `max_age` of its last use. An empty
/// window is never closed here. Exits when the session ends or is gone.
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

/// The signer of the process-lifetime archive backend: GET and HEAD under
/// one `archive_read` session, everything else under one `archive_write`
/// session, each caused by the orchestrator.
///
/// A session that ends is never reused. When one ends `Superseded`, the next
/// request waits for its rows, then opens a fresh session (a new operation id
/// and a new journaled opening, pinning the grant that admits the slot now).
/// When one ends `Refused`, each request asks again without journaling, and
/// one refusal row is journaled per [`WindowPolicy::max_age`] while the slot
/// stays refused, across both sessions; once a grant admits it, the next
/// request opens a fresh session.
pub struct ArchiveSigner {
    binding: Arc<SlotS3Binding>,
    cause: StorageCause,
    policy: WindowPolicy,
    clock: Clock,
    gate: Arc<RefusalGate>,
    read: Mutex<Arc<StorageUse>>,
    write: Mutex<Arc<StorageUse>>,
    /// Set at shutdown, before either session is finished; a replacement
    /// checks it under its slot's lock, so none is installed afterwards.
    shut: std::sync::atomic::AtomicBool,
}

impl ArchiveSigner {
    pub fn new(binding: Arc<SlotS3Binding>, cause: StorageCause) -> Arc<Self> {
        Self::with_policy(binding, cause, WindowPolicy::PRODUCTION, wall_clock())
    }

    pub(crate) fn with_policy(
        binding: Arc<SlotS3Binding>,
        cause: StorageCause,
        policy: WindowPolicy,
        clock: Clock,
    ) -> Arc<Self> {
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
            read: Mutex::new(session(StorageUsePurpose::ArchiveRead)),
            write: Mutex::new(session(StorageUsePurpose::ArchiveWrite)),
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

    /// Who the orchestrator's own storage work is attributed to.
    pub fn cause(&self) -> &StorageCause {
        &self.cause
    }

    /// End both sessions at shutdown, appending their last windows. Nothing
    /// signs through this signer afterwards.
    pub async fn finish(&self) {
        // Admission closes, and both sessions end, before anything is
        // awaited: if the caller stops waiting, nothing signs afterwards.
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

    /// The current read session, for a test to hold its opening.
    #[cfg(test)]
    pub(crate) fn read_session(&self) -> Arc<StorageUse> {
        locked(&self.read).clone()
    }

    fn slot(&self, method: &reqwest::Method) -> (&Mutex<Arc<StorageUse>>, StorageUsePurpose) {
        if matches!(*method, reqwest::Method::GET | reqwest::Method::HEAD) {
            (&self.read, StorageUsePurpose::ArchiveRead)
        } else {
            (&self.write, StorageUsePurpose::ArchiveWrite)
        }
    }

    /// Replace `ended` with a fresh session, unless another request already
    /// did; either way, the session now in place. `None` once shutdown has
    /// begun: nothing new opens after it.
    fn replace(
        &self,
        slot: &Mutex<Arc<StorageUse>>,
        ended: &Arc<StorageUse>,
        purpose: StorageUsePurpose,
    ) -> Option<Arc<StorageUse>> {
        let mut current = locked(slot);
        if self.shut.load(Ordering::SeqCst) {
            return None;
        }
        if Arc::ptr_eq(&current, ended) {
            *current = self.binding.gated_session(
                purpose,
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
impl S3RequestSigner for ArchiveSigner {
    async fn sign_request(
        &self,
        request: &SignableS3Request,
    ) -> Result<SignedS3Headers, SignerError> {
        let (slot, purpose) = self.slot(&request.method);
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
                    .admit_use(&*backend, asking, &label(purpose))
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
        // The ended session's rows land before the new opening.
        session.flush().await;
        let Some(fresh) = self.replace(slot, &session, purpose) else {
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
