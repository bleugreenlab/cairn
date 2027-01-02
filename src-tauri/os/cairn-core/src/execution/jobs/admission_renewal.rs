use crate::agent_process::process::AgentProcessState;
use cairn_core_base::storage::{LeaseRenewal, LocalDb};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

const RENEWAL_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
pub(crate) struct RenewedLease {
    pub request_id: String,
    pub owner: String,
    pub generation: i64,
    pub lease_seconds: i64,
    pub still_current: Option<String>,
}

#[doc(hidden)]
pub struct AdmissionRenewal {
    db: Arc<LocalDb>,
    process_state: Arc<AgentProcessState>,
    leases: Mutex<HashMap<(String, i64), RenewedLease>>,
    started: AtomicBool,
    interval: Duration,
}

impl AdmissionRenewal {
    pub(crate) fn new(db: Arc<LocalDb>, process_state: Arc<AgentProcessState>) -> Arc<Self> {
        Self::with_interval(db, process_state, RENEWAL_INTERVAL)
    }

    fn with_interval(
        db: Arc<LocalDb>,
        process_state: Arc<AgentProcessState>,
        interval: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            db,
            process_state,
            leases: Mutex::default(),
            started: AtomicBool::new(false),
            interval,
        })
    }

    fn leases(&self) -> std::sync::MutexGuard<'_, HashMap<(String, i64), RenewedLease>> {
        self.leases
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn start(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        if self.started.swap(true, Ordering::SeqCst) {
            return;
        }
        cairn_common::task::spawn_on(
            handle,
            renew_every_interval(Arc::downgrade(self), self.interval),
        );
    }

    pub(crate) fn register(self: &Arc<Self>, lease: RenewedLease) {
        self.leases()
            .insert((lease.request_id.clone(), lease.generation), lease);
        if !self.started.load(Ordering::SeqCst) {
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => self.start(&handle),
                Err(_) => {
                    log::warn!("admission lease renewal has no Tokio runtime to run on")
                }
            }
        }
    }

    pub(crate) async fn renew_once(&self, now: i64) -> usize {
        let batch: Vec<((String, i64), LeaseRenewal)> = {
            let mut leases = self.leases();
            leases.retain(|_, lease| {
                lease.still_current.as_deref().is_none_or(|run_id| {
                    self.process_state.admission_claim_is_current(
                        run_id,
                        &lease.request_id,
                        lease.generation,
                    )
                })
            });
            leases
                .iter()
                .map(|(key, lease)| {
                    (
                        key.clone(),
                        LeaseRenewal {
                            request_id: lease.request_id.clone(),
                            owner: lease.owner.clone(),
                            generation: lease.generation,
                            expires_at: now.saturating_add(lease.lease_seconds),
                        },
                    )
                })
                .collect()
        };
        if batch.is_empty() {
            return 0;
        }
        let renewals: Vec<LeaseRenewal> = batch.iter().map(|(_, lease)| lease.clone()).collect();
        match cairn_core_base::storage::renew_admission_leases(&self.db, &renewals, now).await {
            Ok(renewed) => {
                let mut leases = self.leases();
                let mut count = 0;
                for ((key, _), renewed) in batch.into_iter().zip(renewed) {
                    if renewed {
                        count += 1;
                    } else {
                        leases.remove(&key);
                    }
                }
                count
            }
            Err(error) => {
                log::warn!(
                    "admission lease renewal of {} leases failed; retrying next tick: {error}",
                    renewals.len()
                );
                0
            }
        }
    }

    #[cfg(test)]
    fn registered(&self) -> usize {
        self.leases().len()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn is_registered(&self, request_id: &str, generation: i64) -> bool {
        self.leases()
            .contains_key(&(request_id.to_string(), generation))
    }
}

async fn renew_every_interval(renewal: Weak<AdmissionRenewal>, interval: Duration) {
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // WHY: Tokio's first interval tick is immediate; registration must not renew yet.
    tick.tick().await;
    loop {
        tick.tick().await;
        let Some(renewal) = renewal.upgrade() else {
            return;
        };
        renewal.renew_once(chrono::Utc::now().timestamp()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_process::process::ProcessAdmissionClaim;

    const OWNER: &str = "ordinary-session-promoter@1";

    async fn active_rows(name: &str, count: usize) -> Arc<LocalDb> {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        let mut script = String::new();
        for i in 0..count {
            script.push_str(&format!(
                "INSERT INTO runtime_admission_requests(\
                    request_id,workspace_key,resource_lane,launch_key,claim_json,priority,\
                    enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at\
                 ) VALUES(\
                    'request-{i}','private-runtime','codex','ordinary:run-{i}',\
                    '{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,\
                    {seq},'active','{OWNER}',7,300,0,0\
                 );",
                seq = i + 1,
            ));
        }
        db.execute_script(script).await.unwrap();
        Arc::new(db)
    }

    fn lease(i: usize, still_current: Option<String>) -> RenewedLease {
        RenewedLease {
            request_id: format!("request-{i}"),
            owner: OWNER.into(),
            generation: 7,
            lease_seconds: 300,
            still_current,
        }
    }

    fn claim(state: &AgentProcessState, i: usize, owner: &str, generation: i64) {
        state.prepare_admission_claim(
            format!("run-{i}"),
            ProcessAdmissionClaim {
                request_id: format!("request-{i}"),
                workspace_key: "private-runtime".into(),
                launch_key: format!("ordinary:run-{i}"),
                owner: owner.into(),
                generation,
            },
        );
    }

    async fn expiry(db: &LocalDb, i: usize) -> Option<i64> {
        cairn_core_base::storage::get_admission_request(db, &format!("request-{i}"))
            .await
            .unwrap()
            .unwrap()
            .lease_expires_at
    }

    #[tokio::test]
    async fn fifty_leases_renew_in_one_write_and_outlive_their_original_lifetime() {
        let db = active_rows("renewal-fifty.db", 50).await;
        let renewal = AdmissionRenewal::new(db.clone(), Arc::default());
        for i in 0..50 {
            renewal.register(lease(i, None));
        }
        let writes = db.write_transaction_count();
        assert_eq!(renewal.renew_once(240).await, 50);
        assert_eq!(db.write_transaction_count() - writes, 1);
        assert_eq!(renewal.renew_once(480).await, 50);
        for i in 0..50 {
            assert_eq!(expiry(&db, i).await, Some(780));
        }
        assert_eq!(
            cairn_core_base::storage::reap_expired_admissions(&db, 601)
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn a_replaced_generation_misses_once_and_leaves_the_registry() {
        let db = active_rows("renewal-replaced.db", 2).await;
        let renewal = AdmissionRenewal::new(db.clone(), Arc::default());
        renewal.register(lease(0, None));
        renewal.register(lease(1, None));
        db.execute(
            "UPDATE runtime_admission_requests SET lease_generation=8 WHERE request_id='request-1'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(renewal.renew_once(240).await, 1);
        assert_eq!(renewal.registered(), 1);
        assert_eq!(expiry(&db, 0).await, Some(540));
        assert_eq!(
            expiry(&db, 1).await,
            Some(300),
            "the replacement is untouched"
        );
    }

    #[tokio::test]
    async fn a_private_lease_whose_claim_moved_on_is_dropped_without_a_write() {
        let db = active_rows("renewal-not-current.db", 2).await;
        let state = Arc::new(AgentProcessState::default());
        claim(&state, 0, OWNER, 7);
        claim(&state, 1, "replacement", 8);
        let renewal = AdmissionRenewal::new(db.clone(), state.clone());
        renewal.register(lease(0, Some("run-0".into())));
        renewal.register(lease(1, Some("run-1".into())));
        assert_eq!(renewal.renew_once(240).await, 1);
        assert_eq!(renewal.registered(), 1);
        assert_eq!(expiry(&db, 1).await, Some(300));

        claim(&state, 0, "replacement", 8);
        let writes = db.write_transaction_count();
        assert_eq!(renewal.renew_once(300).await, 0);
        assert_eq!(
            db.write_transaction_count(),
            writes,
            "nothing current, nothing written"
        );
        assert_eq!(renewal.registered(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_renewal_parked_across_many_ticks_is_the_only_renewal_in_flight() {
        use crate::execution::jobs::parked_writes::{
            hold_the_only_write_slot, until, waiting_from,
        };
        let db = active_rows("renewal-parked.db", 3).await;
        let (release, holder) = hold_the_only_write_slot(&db).await;
        let renewal = AdmissionRenewal::with_interval(db.clone(), Arc::default(), TEST_INTERVAL);
        renewal.start(&tokio::runtime::Handle::current());
        for i in 0..3 {
            renewal.register(lease(i, None));
        }
        until("the first renewal parks", || {
            waiting_from(&db, "runtime_admission/leases.rs") == 1
        })
        .await;
        let requested = db.write_transaction_count();
        tokio::time::sleep(TEST_INTERVAL * 5).await;
        assert_eq!(
            waiting_from(&db, "runtime_admission/leases.rs"),
            1,
            "five more intervals start no second renewal"
        );
        assert_eq!(db.write_transaction_count(), requested);

        release.add_permits(1);
        holder.await.unwrap();
        let mut committed = false;
        for _ in 0..2_000 {
            if expiry(&db, 0).await.unwrap() > 300 {
                committed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(committed, "the parked renewal never committed");
        let landed = db.write_transaction_count();
        for i in 0..3 {
            assert!(expiry(&db, i).await.unwrap() > 300, "lease {i} renewed");
        }
        until(
            "renewal resumes on its interval once the slot frees",
            || db.write_transaction_count() > landed,
        )
        .await;
    }

    const TEST_INTERVAL: Duration = Duration::from_millis(200);
}
