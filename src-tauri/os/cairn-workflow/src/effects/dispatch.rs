//! Routes roots into disposable serial execution lanes. A chain, including its
//! retries, owns its lane until quiescence; unrelated executions keep moving.
//! There is deliberately no pending-row sweeper: reservation rows are pending
//! too, and only the live lane retains the unfinished follow-on effects.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_db::storage::{outbox, LocalDb};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::{JoinHandle, JoinSet};

use super::types::WorkflowEffect;

pub const INITIAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);
pub const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(5 * 60);
pub const MAX_CHAIN_ATTEMPTS: usize = 8;

/// Unfinished work after the host has settled all claimed agent jobs.
/// Successful effects are never included: retrying them could repeat a command.
#[derive(Debug)]
pub struct ChainFailure {
    pub unexecuted: Vec<WorkflowEffect>,
    pub unacked_outbox_ids: Vec<String>,
    pub message: String,
}

#[derive(Clone, Copy, Debug)]
pub struct RetryPolicy {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    /// Total chain attempts, including the original invocation.
    pub max_attempts: usize,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: INITIAL_RETRY_BACKOFF,
            max_backoff: MAX_RETRY_BACKOFF,
            max_attempts: MAX_CHAIN_ATTEMPTS,
        }
    }
}

type Lanes = Arc<Mutex<HashMap<Option<String>, VecDeque<WorkflowEffect>>>>;

pub struct EffectDispatcher;

impl EffectDispatcher {
    /// Spawn the router. Closing the input drains all existing lanes before
    /// this handle completes. Idle lanes remove themselves under the same lock
    /// used to enqueue roots, so an arrival cannot be stranded during exit.
    pub fn spawn<R, F>(
        receiver: UnboundedReceiver<WorkflowEffect>,
        runner: R,
        private_db: Arc<LocalDb>,
    ) -> JoinHandle<()>
    where
        R: Fn(Vec<WorkflowEffect>) -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), ChainFailure>> + Send + 'static,
    {
        Self::spawn_with_policy(receiver, runner, private_db, RetryPolicy::default())
    }

    pub fn spawn_with_policy<R, F>(
        mut receiver: UnboundedReceiver<WorkflowEffect>,
        runner: R,
        private_db: Arc<LocalDb>,
        policy: RetryPolicy,
    ) -> JoinHandle<()>
    where
        R: Fn(Vec<WorkflowEffect>) -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), ChainFailure>> + Send + 'static,
    {
        assert!(policy.max_attempts > 0);
        let runner = Arc::new(runner);
        let lanes: Lanes = Arc::new(Mutex::new(HashMap::new()));
        cairn_common::task::spawn(async move {
            let mut workers = JoinSet::new();
            loop {
                tokio::select! {
                    effect = receiver.recv() => {
                        let Some(effect) = effect else { break };
                        let key = effect.execution_key().map(str::to_owned);
                        let mut queues = lanes.lock().unwrap();
                        if let Some(queue) = queues.get_mut(&key) {
                            queue.push_back(effect);
                            continue;
                        }
                        queues.insert(key.clone(), VecDeque::from([effect]));
                        let (lanes, runner, db) =
                            (lanes.clone(), runner.clone(), private_db.clone());
                        workers.spawn(async move {
                            loop {
                                let root = {
                                    let mut queues = lanes.lock().unwrap();
                                    let queue = queues.get_mut(&key).expect("live execution lane");
                                    match queue.pop_front() {
                                        Some(root) => root,
                                        None => {
                                            queues.remove(&key);
                                            return;
                                        }
                                    }
                                };
                                run_chain(&*runner, &db, key.as_deref(), root, policy).await;
                            }
                        });
                    }
                    result = workers.join_next(), if !workers.is_empty() => {
                        if let Some(Err(error)) = result {
                            log::error!("Effect lane task failed: {error}");
                        }
                    }
                }
            }
            while let Some(result) = workers.join_next().await {
                if let Err(error) = result {
                    log::error!("Effect lane task failed: {error}");
                }
            }
        })
    }
}

async fn run_chain<R, F>(
    runner: &R,
    db: &LocalDb,
    execution_id: Option<&str>,
    root: WorkflowEffect,
    policy: RetryPolicy,
) where
    R: Fn(Vec<WorkflowEffect>) -> F,
    F: Future<Output = Result<(), ChainFailure>>,
{
    let mut effects = vec![root];
    let mut debt: Vec<String> = Vec::new();
    let mut backoff = policy.initial_backoff.min(policy.max_backoff);
    for attempt in 1..=policy.max_attempts {
        // Finish unfinished work before the final re-derivation. Appending an
        // advance to the same batch could reduce twice before either reduction's
        // condition follow-ons have stored their evaluation rows.
        let result = async {
            if !effects.is_empty() {
                runner(effects).await?;
            }
            if let Some(execution_id) = execution_id {
                for id in &debt {
                    runner(vec![WorkflowEffect::AdvanceDag {
                        execution_id: execution_id.to_owned(),
                        outbox_entry_id: Some(id.clone()),
                    }])
                    .await?;
                }
            }
            Ok::<_, ChainFailure>(())
        }
        .await;
        let failure = match result {
            Ok(()) => return,
            Err(failure) => failure,
        };
        for id in failure.unacked_outbox_ids {
            if !debt.contains(&id) {
                debt.push(id);
            }
        }
        let retry_at = chrono::Utc::now()
            .timestamp()
            .saturating_add(backoff.as_secs().min(i64::MAX as u64) as i64);
        let persisted = if debt.is_empty() {
            match execution_id {
                Some(id) => outbox::ensure_retry_row_async(db, id, &failure.message, retry_at)
                    .await
                    .map(|id| debt.push(id)),
                None => {
                    log::error!(
                        "Unkeyed effect chain cannot record an advance retry: {}",
                        failure.message
                    );
                    return;
                }
            }
        } else {
            outbox::schedule_retry_async(db, &debt, &failure.message, retry_at).await
        };
        if let Err(error) = persisted {
            // Retain the unfinished work in this lane even if the private DB is
            // temporarily unavailable; existing unacknowledged rows remain owed.
            log::error!("Failed to persist effect retry for {execution_id:?}: {error}");
        }
        if attempt == policy.max_attempts {
            for id in &debt {
                if let Err(error) = outbox::mark_failed_async(db, id, &failure.message).await {
                    log::error!("Failed to mark exhausted effect retry {id}: {error}");
                }
            }
            log::error!(
                "Effect chain exhausted {attempt} attempts for {execution_id:?}: {}",
                failure.message
            );
            return;
        }
        log::warn!(
            "Retrying effect chain for {execution_id:?} after attempt {attempt}: {}",
            failure.message
        );
        tokio::time::sleep(backoff).await;
        backoff = backoff.saturating_mul(2).min(policy.max_backoff);
        effects = failure.unexecuted;
        // A retry's first phase must not acknowledge debt: all unfinished work
        // must settle before the final debt-carrying advance runs to quiescence.
        for effect in &mut effects {
            if let WorkflowEffect::AdvanceDag {
                outbox_entry_id, ..
            } = effect
            {
                if let Some(id) = outbox_entry_id.take() {
                    if !debt.contains(&id) {
                        debt.push(id);
                    }
                }
            }
        }
    }
}
