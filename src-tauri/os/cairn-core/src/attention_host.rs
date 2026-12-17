//! Application operations supplied to the durable attention engine.

use crate::models::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_attention::runtime::BoxFuture;
use cairn_attention::runtime::{AttentionHost, AttentionRuntime, RecipientHost};
use cairn_attention::wakes::conditions::{ConditionOutcome, WakeCondition};
use cairn_db::storage::DbResult;
use cairn_db::storage::LocalDb;
use cairn_db::turso::params;
use std::sync::Arc;

pub(crate) struct CoreRecipients;
impl cairn_attention::runtime::RecipientHost for CoreRecipients {
    fn ensure_thread_session<'a>(
        &'a self,
        conn: &'a cairn_db::storage::TrackedConnection,
        thread_id: &'a str,
    ) -> BoxFuture<'a, DbResult<String>> {
        Box::pin(crate::threads::ensure_thread_session_conn(
            conn, thread_id, None,
        ))
    }
    fn job_is_fenced<'a>(
        &'a self,
        conn: &'a cairn_db::storage::TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        Box::pin(async move {
            crate::execution::canonical::fence_for_job_conn(conn, job_id)
                .await
                .map(|fence| fence.is_superseded())
        })
    }
    fn job_issue_is_resolved<'a>(
        &'a self,
        conn: &'a cairn_db::storage::TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    concat!(
                        "SELECT 1 FROM jobs j JOIN issues i ON i.id = j.issue_id
                 WHERE j.id = ?1 AND j.thread_id IS NULL AND i.status IN (",
                        cairn_db::resolved_issue_statuses_sql!(),
                        ")
                 LIMIT 1"
                    ),
                    params![job_id],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    }
}

pub(crate) fn runtime(orch: &Orchestrator) -> AttentionRuntime {
    AttentionRuntime::new(
        orch.db.local.clone(),
        Arc::new(CoreAttentionHost(orch.clone())),
    )
}
struct CoreAttentionHost(Orchestrator);
impl RecipientHost for CoreAttentionHost {
    fn ensure_thread_session<'a>(
        &'a self,
        conn: &'a cairn_db::storage::TrackedConnection,
        thread_id: &'a str,
    ) -> BoxFuture<'a, DbResult<String>> {
        CoreRecipients.ensure_thread_session(conn, thread_id)
    }
    fn job_is_fenced<'a>(
        &'a self,
        conn: &'a cairn_db::storage::TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        CoreRecipients.job_is_fenced(conn, job_id)
    }
    fn job_issue_is_resolved<'a>(
        &'a self,
        conn: &'a cairn_db::storage::TrackedConnection,
        job_id: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>> {
        CoreRecipients.job_issue_is_resolved(conn, job_id)
    }
}
impl AttentionHost for CoreAttentionHost {
    fn evaluate_condition<'a>(
        &'a self,
        condition: &'a WakeCondition,
    ) -> BoxFuture<'a, ConditionOutcome> {
        Box::pin(async move {
            let db = match cairn_core_base::threads::store::open_existing(&condition.home_id).await
            {
                Ok(Some(db)) => db,
                Ok(None) => return ConditionOutcome::Empty,
                Err(error) => {
                    return ConditionOutcome::Error(
                        cairn_core_base::threads::store::sanitize_error(error),
                    );
                }
            };
            match self
                .0
                .resources()
                .run_condition_sql(&db, &condition.sql)
                .await
            {
                Ok((_rows, 0, _)) => ConditionOutcome::Empty,
                Ok((rows, shown, total)) => ConditionOutcome::Matched { rows, shown, total },
                Err(error) => {
                    ConditionOutcome::Error(cairn_core_base::threads::store::sanitize_error(error))
                }
            }
        })
    }

    fn database_for_issue<'a>(
        &'a self,
        issue_id: &'a str,
    ) -> BoxFuture<'a, Result<Arc<LocalDb>, String>> {
        Box::pin(async move {
            cairn_core_base::issues::queries::owning_db_for_issue(&self.0.db, issue_id)
                .await
                .map_err(|e| e.to_string())
        })
    }
    fn database_for_project<'a>(&'a self, project_key: &'a str) -> BoxFuture<'a, Arc<LocalDb>> {
        Box::pin(self.0.db.for_project(project_key))
    }
    fn nudge(&self, job_id: &str, urgency: DeliveryUrgency) -> Result<(), String> {
        crate::messages::delivery::nudge_job_for_urgency(&self.0, job_id, urgency).map(|_| ())
    }
    fn message<'a>(
        &'a self,
        db: &'a LocalDb,
        message_id: &'a str,
    ) -> BoxFuture<'a, Option<crate::models::Message>> {
        Box::pin(async move {
            cairn_core_base::messages::get_message_by_id_async(db, message_id)
                .await
                .ok()
                .flatten()
        })
    }
    fn render_content<'a>(
        &'a self,
        request: cairn_attention::runtime::ContentRequest<'a>,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move {
            use cairn_attention::runtime::ContentRequest;
            match request {
                ContentRequest::PendingPermission(reference) => {
                    crate::authorization::permission::pending_approval_notice_for_uri(
                        &self.0, reference,
                    )
                    .await
                    .map(str::to_owned)
                }
                ContentRequest::Checks(job_id) => {
                    crate::execution::checks_status::check_wake_body(&self.0, job_id).await
                }
                ContentRequest::ChildStall {
                    recipient,
                    reference,
                } => {
                    crate::orchestrator::lifecycle::render_stall_push_body(
                        &self.0, recipient, reference,
                    )
                    .await
                }
                ContentRequest::ChildUnresumed {
                    recipient,
                    reference,
                } => {
                    crate::orchestrator::lifecycle::render_unresumed_push_body(
                        &self.0, recipient, reference,
                    )
                    .await
                }
                ContentRequest::ChildUnowned {
                    recipient,
                    reference,
                } => {
                    crate::orchestrator::lifecycle::render_unowned_push_body(
                        &self.0, recipient, reference,
                    )
                    .await
                }
                ContentRequest::ChildUnhanded {
                    recipient,
                    reference,
                } => {
                    crate::orchestrator::lifecycle::render_unhanded_push_body(
                        &self.0, recipient, reference,
                    )
                    .await
                }
                ContentRequest::ChildUnplaced {
                    recipient,
                    reference,
                } => {
                    crate::runs::batches::unplaced::render_unplaced_push_body(
                        &self.0, recipient, reference,
                    )
                    .await
                }
            }
        })
    }
    fn reference<'a>(
        &'a self,
        uri: &'a str,
    ) -> BoxFuture<'a, Option<cairn_common::references::ReferenceEntry>> {
        Box::pin(self.0.resources().resolve_reference(&self.0, uri))
    }
    fn references_block<'a>(&'a self, text: &'a str) -> BoxFuture<'a, Option<String>> {
        // Text that cites no resource has no block; the surface is not consulted.
        if cairn_common::references::cited_resource_uris(text).is_empty() {
            return Box::pin(async { None });
        }
        Box::pin(self.0.resources().references_block(&self.0, text))
    }
    /// Record that a terminal child makes a watching thread's turns compactable.
    ///
    /// Best-effort by construction: compaction bookkeeping must never be able to
    /// break attention delivery, so a failure is logged and the push proceeds. The
    /// cost of a missed mark is one chapter's worth of turns staying verbatim until
    /// the child is finalized again or the thread compacts on expiry.
    fn mark_thread_chapter<'a>(
        &'a self,
        db: &'a LocalDb,
        recipient: &'a str,
        child_issue_id: &'a str,
        child_issue_uri: &'a str,
        final_status: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if !crate::threads::compaction_capability_for_job(db, recipient)
                .await
                .is_enabled()
            {
                return;
            }
            let title = match db
                .query_opt_text(
                    "SELECT title FROM issues WHERE id = ?1",
                    params![child_issue_id.to_string()],
                )
                .await
            {
                Ok(Some(title)) => title,
                // A chapter with no overview is exactly the bare address the design
                // rejects, so fall back to the URI's own text rather than an empty line.
                _ => child_issue_uri.to_string(),
            };
            let mark = crate::threads::compaction::ChildMark {
                child_issue_id: child_issue_id.to_string(),
                child_issue_uri: child_issue_uri.to_string(),
                child_title: title,
                final_status: final_status.to_string(),
                marked_at: chrono::Utc::now().timestamp(),
            };
            if let Err(error) =
                crate::threads::compaction::mark_child_terminal(db, recipient, &mark).await
            {
                log::warn!(
                    "thread chapter mark for {} on {child_issue_uri} failed: {error}",
                    &recipient[..recipient.len().min(8)]
                );
            }
        })
    }

    fn database_for_job<'a>(
        &'a self,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Arc<LocalDb>, String>> {
        Box::pin(async move {
            cairn_core_base::routing::owning_db_for_job(&self.0.db, job_id)
                .await
                .map_err(|error| error.to_string())
        })
    }
    fn emit_change(&self, table: &str, action: Option<&str>) {
        match action {
            Some(action) => {
                let _ = self.0.services.emitter.emit(
                    "db-change",
                    serde_json::json!({"table": table, "action": action}),
                );
            }
            None => self.0.notifier.emit_change(table),
        }
    }
    fn deliver<'a>(
        &'a self,
        request: cairn_attention::runtime::DeliveryRequest<'a>,
    ) -> BoxFuture<'a, cairn_attention::runtime::DeliveryOutcome> {
        Box::pin(crate::orchestrator::parent_wake::deliver_direct(
            &self.0, request,
        ))
    }
}
