use cairn_db::storage::LocalDb;
use cairn_db::storage::{DbResult, TrackedConnection};
use cairn_domain::DeliveryUrgency;
use std::sync::Arc;

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

pub trait RecipientHost: Send + Sync {
    fn ensure_thread_session<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        thread_id: &'a str,
    ) -> BoxFuture<'a, DbResult<String>>;
    fn job_is_fenced<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>>;
    fn job_issue_is_resolved<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>>;
}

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
    fn nudge(&self, job_id: &str, urgency: DeliveryUrgency) -> Result<(), String>;
    fn message<'a>(
        &'a self,
        db: &'a LocalDb,
        message_id: &'a str,
    ) -> BoxFuture<'a, Option<cairn_domain::Message>>;
    fn render_content<'a>(&'a self, request: ContentRequest<'a>) -> BoxFuture<'a, Option<String>>;
    fn reference<'a>(
        &'a self,
        uri: &'a str,
    ) -> BoxFuture<'a, Option<cairn_common::references::ReferenceEntry>>;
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
    fn deliver<'a>(&'a self, request: DeliveryRequest<'a>) -> BoxFuture<'a, DeliveryOutcome>;
}

#[derive(Clone, Debug)]
pub struct DeliveryRequest<'a> {
    pub cause: cairn_domain::WakeCause,
    pub job_id: &'a str,
    pub sender: Option<&'a str>,
    pub message: &'a str,
    pub urgency: DeliveryUrgency,
    pub operator_message_id: Option<&'a str>,
    pub input_message_id: Option<&'a str>,
    pub stored_message_id: Option<&'a str>,
    pub reporter_uri: Option<&'a str>,
    pub message_id: Option<&'a str>,
    pub receipts: &'a [String],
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
            stored_message_id: None,
            reporter_uri: None,
            message_id: None,
            receipts: &[],
            request_settlement: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Persisted { message_id: String, job_id: String },
    Launched { job_id: String },
    Refused(String),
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
