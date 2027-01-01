use cairn_core::internal::orchestrator::parent_wake;
use cairn_core_base::merge_batches::MergeBatch;
use cairn_core_base::storage::RowExt;
use cairn_db::push_keys::direct_push_key;
use cairn_db::storage::pr_submissions;
use cairn_db::turso::params;

use super::{BatchPull, Project};

impl Project<'_> {
    pub(super) async fn submitted(
        &self,
        execution: &str,
        pull: &BatchPull,
    ) -> Result<bool, String> {
        let owner = self
            .db
            .query_opt_text(
                "SELECT id FROM jobs WHERE id = ?1 AND execution_id = ?2",
                params![pull.job_id.as_str(), execution],
            )
            .await
            .map_err(|error| error.to_string())?;
        let Some(owner) = owner else {
            return Ok(false);
        };
        Ok(pr_submissions::current_for_job(&self.db, &owner)
            .await
            .map_err(|error| error.to_string())?
            .is_some_and(|submission| submission.head.head_oid == pull.head))
    }

    pub(super) async fn execution_exists(&self, id: &str) -> Result<bool, String> {
        self.db
            .query_opt_i64("SELECT 1 FROM executions WHERE id = ?1", params![id])
            .await
            .map(|row| row.is_some())
            .map_err(|error| error.to_string())
    }

    pub(super) async fn issue_is_resolved(&self, issue: &str) -> Result<bool, String> {
        self.db
            .query_opt_i64(
                "SELECT 1 FROM issues WHERE id = ?1 AND (merged_at IS NOT NULL OR closed_at IS NOT NULL)",
                params![issue],
            )
            .await
            .map(|row| row.is_some())
            .map_err(|error| error.to_string())
    }

    pub(super) async fn address(&self, issue: &str) -> Result<String, String> {
        let number = self
            .db
            .query_opt_i64("SELECT number FROM issues WHERE id = ?1", params![issue])
            .await
            .map_err(|error| error.to_string())?
            .and_then(|number| i32::try_from(number).ok())
            .ok_or_else(|| format!("issue {issue} no longer exists"))?;
        Ok(cairn_uri::build_issue_uri(&self.key, number))
    }

    pub(super) async fn parent_of(&self, job_id: &str) -> Result<Option<(String, String)>, String> {
        let job = job_id.to_owned();
        self.db
            .read(move |conn| {
                let job = job.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT issue_id FROM jobs WHERE id = ?1",
                            params![job.as_str()],
                        )
                        .await?;
                    let issue = match rows.next().await? {
                        Some(row) => row.opt_text(0)?,
                        None => None,
                    };
                    drop(rows);
                    match issue {
                        Some(issue) => {
                            cairn_db::lineage::issue_parent_thread_conn(conn, &issue).await
                        }
                        None => Ok(None),
                    }
                })
            })
            .await
            .map_err(|error| error.to_string())
    }

    pub(super) async fn thread_uri(&self, thread: &str) -> Result<Option<String>, String> {
        let thread = thread.to_owned();
        self.db
            .read(move |conn| {
                let thread = thread.clone();
                Box::pin(
                    async move { cairn_db::lineage::home_for_thread_conn(conn, &thread).await },
                )
            })
            .await
            .map(|home| home.map(|(project, home)| cairn_uri::build_thread_uri(&project, &home)))
            .map_err(|error| error.to_string())
    }

    pub(super) async fn tell_parent(&self, batch: &MergeBatch, key: &str, text: &str) {
        let told = match &batch.parent_thread_id {
            Some(thread) => self.tell_thread(thread, key, text).await,
            None => Ok(()),
        };
        match told {
            Ok(()) => log::info!("{}: {text}", batch.branch),
            Err(error) => log::warn!(
                "{}: its thread was not told ({error}): {text}",
                batch.branch
            ),
        }
    }

    // WHY: a notice is stored per session job, and a thread's job can be replaced while the notice
    // still holds. One queued for a replaced job is never read, so only a delivered one counts there.
    async fn thread_was_told(&self, job: &str, key: &str) -> Result<bool, String> {
        self.db
            .query_opt_i64(
                "SELECT 1 FROM attention_pushes
                  WHERE key = ?1 AND (recipient = ?2 OR delivered_event_id IS NOT NULL) LIMIT 1",
                params![direct_push_key(key, None), job],
            )
            .await
            .map(|row| row.is_some())
            .map_err(|error| error.to_string())
    }

    pub(super) async fn tell_thread(
        &self,
        thread: &str,
        key: &str,
        text: &str,
    ) -> Result<(), String> {
        let id = thread.to_owned();
        let job = self
            .db
            .read(move |conn| {
                let id = id.clone();
                Box::pin(async move {
                    match cairn_db::storage::address_lookup::THREAD_SESSION_JOB
                        .fetch_one(conn, (id.as_str(),))
                        .await?
                    {
                        Some(row) => row.opt_text(0),
                        None => Ok(None),
                    }
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        match job {
            Some(job) if self.thread_was_told(&job, key).await? => Ok(()),
            Some(job) => parent_wake::deliver_system_notice(self.orch, &job, key, text).await,
            None => {
                log::warn!("Thread {thread} has no session to tell: {text}");
                Ok(())
            }
        }
    }
}
