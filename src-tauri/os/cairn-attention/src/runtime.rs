//! Application capabilities used while resolving attention recipients.

use cairn_db::storage::LocalDb;
use cairn_db::storage::{DbResult, TrackedConnection};
use cairn_domain::DeliveryUrgency;
use std::sync::Arc;

/// A boxed, sendable future borrowing for `'a`: the object-safe return of an async trait method.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Recipient capabilities that need application policy inside an attention read/write.
pub trait RecipientHost: Send + Sync {
    /// Use this connection for all writes so session creation shares the caller's
    /// commit or rollback. Do not open another write transaction here.
    fn ensure_thread_session<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        thread_id: &'a str,
    ) -> BoxFuture<'a, DbResult<String>>;
    /// Return the application's canonical execution fence using this connection.
    fn job_is_fenced<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>>;
    /// Whether the job belongs to a merged or closed issue, using this
    /// connection. Thread-owned jobs answer `false`: dormancy governs them.
    fn job_issue_is_resolved<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>>;
}

/// Execution and publication supplied by the application. Durable attention
/// selection, matching and acknowledgement remain in this crate.
pub trait AttentionHost: RecipientHost {
    fn evaluate_condition<'a>(
        &'a self,
        condition: &'a crate::wakes::conditions::WakeCondition,
    ) -> BoxFuture<'a, crate::wakes::conditions::ConditionOutcome>;
    fn database_for_issue<'a>(
        &'a self,
        issue_id: &'a str,
    ) -> BoxFuture<'a, Result<Arc<LocalDb>, String>>;
    fn database_for_project<'a>(&'a self, project_key: &'a str) -> BoxFuture<'a, Arc<LocalDb>>;
    /// Attempt to run a recipient whose durable push has already committed.
    /// Failure leaves the push and its occurrence/edge cursor intact.
    fn nudge(&self, job_id: &str, urgency: DeliveryUrgency) -> Result<(), String>;
    fn message<'a>(
        &'a self,
        db: &'a LocalDb,
        message_id: &'a str,
    ) -> BoxFuture<'a, Option<cairn_domain::Message>>;
    /// Resolve application-specific card content; `None` selects the engine's fallback.
    fn render_content<'a>(&'a self, request: ContentRequest<'a>) -> BoxFuture<'a, Option<String>>;
    /// The entry one cited URI resolves to, from the application's one
    /// references resolver; `None` when it names nothing a reader could be shown.
    fn reference<'a>(
        &'a self,
        uri: &'a str,
    ) -> BoxFuture<'a, Option<cairn_common::references::ReferenceEntry>>;
    /// The `## References` block for a message's text, rendered for an agent by
    /// that same resolver; `None` when the text names nothing that resolves.
    fn references_block<'a>(&'a self, text: &'a str) -> BoxFuture<'a, Option<String>>;
    fn mark_thread_chapter<'a>(
        &'a self,
        db: &'a LocalDb,
        recipient: &'a str,
        child_issue_id: &'a str,
        child_issue_uri: &'a str,
        final_status: &'a str,
    ) -> BoxFuture<'a, ()>;

    fn database_for_job<'a>(
        &'a self,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Arc<LocalDb>, String>>;
    fn emit_change(&self, table: &str, action: Option<&str>);
    /// Persist one direct delivery and run its recipient under application
    /// admission policy. The message row, its `direct:` push and the receipts
    /// it carries commit in one transaction when the receipts share the
    /// recipient's database; the nudge runs only after that commit.
    fn deliver<'a>(&'a self, request: DeliveryRequest<'a>) -> BoxFuture<'a, DeliveryOutcome>;
}

/// One direct delivery to one job.
#[derive(Clone, Debug)]
pub struct DeliveryRequest<'a> {
    pub cause: cairn_domain::WakeCause,
    pub job_id: &'a str,
    pub sender: Option<&'a str>,
    pub message: &'a str,
    pub urgency: DeliveryUrgency,
    pub operator_message_id: Option<&'a str>,
    /// A person's thread message nobody verified, which the push names for
    /// the operator-input ledger without making the turn the operator's.
    pub input_message_id: Option<&'a str>,
    /// The message id to write, when the caller derived a deterministic one
    /// ([`crate::wakes::delivery_message_id`]); a fresh id otherwise.
    pub message_id: Option<&'a str>,
    /// Receipts in the runtime's private database this delivery settles.
    pub receipts: &'a [String],
    /// Queue the deterministic delivery even when the recipient has no run.
    /// Launching with an in-memory prompt cannot settle an outbox receipt
    /// atomically.
    pub request_settlement: bool,
}

impl<'a> DeliveryRequest<'a> {
    pub fn new(
        job_id: &'a str,
        message: &'a str,
        urgency: DeliveryUrgency,
        cause: cairn_domain::WakeCause,
    ) -> Self {
        Self {
            cause,
            job_id,
            sender: None,
            message,
            urgency,
            operator_message_id: None,
            input_message_id: None,
            message_id: None,
            receipts: &[],
            request_settlement: false,
        }
    }
}

/// What a delivery did. Only `Persisted` and `Launched` settle the receipts
/// the request carried.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// The message and its push are durable and the recipient was nudged.
    Persisted { message_id: String, job_id: String },
    /// The recipient had never run, so it was launched with the message as its
    /// prompt (the direct-message launch path).
    Launched { job_id: String },
    /// The recipient cannot take a delivery now, and why. Nothing was written.
    Refused(String),
    /// Persisting failed; nothing the caller can rely on was written.
    Failed(String),
}

impl DeliveryOutcome {
    pub fn job_id(&self) -> Option<&str> {
        match self {
            Self::Persisted { job_id, .. } | Self::Launched { job_id } => Some(job_id),
            Self::Refused(_) | Self::Failed(_) => None,
        }
    }
}

/// Private subscription/schedule state plus application routing and execution.
/// Shared push operations receive their owning database explicitly.
#[derive(Clone)]
pub struct AttentionRuntime {
    pub(crate) private_db: Arc<LocalDb>,
    pub(crate) host: Arc<dyn AttentionHost>,
}
impl AttentionRuntime {
    pub fn new(private_db: Arc<LocalDb>, host: Arc<dyn AttentionHost>) -> Self {
        Self { private_db, host }
    }
}

/// Application-owned content included in an attention card.
pub enum ContentRequest<'a> {
    PendingPermission(&'a str),
    Checks(&'a str),
    ChildStall {
        recipient: &'a str,
        reference: &'a str,
    },
    ChildUnresumed {
        recipient: &'a str,
        reference: &'a str,
    },
    ChildUnowned {
        recipient: &'a str,
        reference: &'a str,
    },
    ChildUnhanded {
        recipient: &'a str,
        reference: &'a str,
    },
    ChildUnplaced {
        recipient: &'a str,
        reference: &'a str,
    },
}
