use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[doc(hidden)]
pub struct LaneKey {
    pub project_id: String,
    pub check_name: String,
    pub input_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ClaimedElsewhere {
    pub check_name: String,
    pub commit: String,
}

#[derive(Debug, Default)]
struct State {
    next_wave: u64,
    claims: HashMap<LaneKey, HashMap<u64, String>>,
    planning: HashMap<String, HashSet<u64>>,
}

impl State {
    fn leave_planning(&mut self, job_id: &str, wave: u64) {
        if let Some(waves) = self.planning.get_mut(job_id) {
            waves.remove(&wave);
            if waves.is_empty() {
                self.planning.remove(job_id);
            }
        }
    }
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct LaneClaims {
    state: Mutex<State>,
    changed: tokio::sync::Notify,
}

impl LaneClaims {
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn waves_opened_for_test(&self) -> u64 {
        self.lock().next_wave
    }

    #[doc(hidden)]
    pub fn open_wave(self: &Arc<Self>, job_id: &str) -> WaveClaims {
        let mut state = self.lock();
        let wave = state.next_wave;
        state.next_wave += 1;
        state
            .planning
            .entry(job_id.to_string())
            .or_default()
            .insert(wave);
        drop(state);
        WaveClaims {
            registry: self.clone(),
            wave,
            job_id: job_id.to_string(),
            held: HashSet::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[doc(hidden)]
pub struct WaveClaims {
    registry: Arc<LaneClaims>,
    wave: u64,
    job_id: String,
    held: HashSet<LaneKey>,
}

impl WaveClaims {
    #[doc(hidden)]
    pub fn claim(&mut self, keys: impl IntoIterator<Item = LaneKey>, commit: &str) {
        let mut state = self.registry.lock();
        for key in keys {
            state
                .claims
                .entry(key.clone())
                .or_default()
                .insert(self.wave, commit.to_string());
            self.held.insert(key);
        }
        state.leave_planning(&self.job_id, self.wave);
        drop(state);
        self.registry.changed.notify_waiters();
    }

    pub(crate) fn release(&mut self, keys: impl IntoIterator<Item = LaneKey>) {
        let mut state = self.registry.lock();
        let mut released = false;
        for key in keys {
            if self.held.remove(&key) {
                release_key(&mut state, &key, self.wave);
                released = true;
            }
        }
        drop(state);
        if released {
            self.registry.changed.notify_waiters();
        }
    }

    pub(crate) async fn await_other_waves(
        &mut self,
        keys: &[LaneKey],
        bound: Duration,
    ) -> Vec<ClaimedElsewhere> {
        let deadline = tokio::time::Instant::now() + bound;
        let mut seen: Vec<ClaimedElsewhere> = Vec::new();
        loop {
            // WHY: registered before the state is read, so a release between the
            // read and the await still wakes this wait.
            let notified = self.registry.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (blocked, released) = {
                let mut state = self.registry.lock();
                let sibling_planning = state
                    .planning
                    .get(&self.job_id)
                    .is_some_and(|waves| waves.iter().any(|wave| *wave != self.wave));
                let mut claimed = false;
                for key in keys {
                    let claimant = state.claims.get(key).and_then(|waves| {
                        waves
                            .iter()
                            .filter(|(wave, _)| **wave != self.wave)
                            .min_by_key(|(wave, _)| **wave)
                    });
                    if let Some((_, commit)) = claimant {
                        claimed = true;
                        if !seen.iter().any(|lane| lane.check_name == key.check_name) {
                            seen.push(ClaimedElsewhere {
                                check_name: key.check_name.clone(),
                                commit: commit.clone(),
                            });
                        }
                    }
                }
                let blocked = sibling_planning || claimed;
                let released = blocked && !self.held.is_empty();
                if released {
                    for key in std::mem::take(&mut self.held) {
                        release_key(&mut state, &key, self.wave);
                    }
                }
                (blocked, released)
            };
            if released {
                self.registry.changed.notify_waiters();
            }
            if !blocked {
                return seen;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                log::info!(
                    "write wave for job {}: stopped waiting for other waves' lanes after {}s",
                    self.job_id,
                    bound.as_secs()
                );
                return seen;
            }
        }
    }
}

fn release_key(state: &mut State, key: &LaneKey, wave: u64) {
    if let Some(waves) = state.claims.get_mut(key) {
        waves.remove(&wave);
        if waves.is_empty() {
            state.claims.remove(key);
        }
    }
}

impl Drop for WaveClaims {
    fn drop(&mut self) {
        let mut state = self.registry.lock();
        for key in std::mem::take(&mut self.held) {
            release_key(&mut state, &key, self.wave);
        }
        state.leave_planning(&self.job_id, self.wave);
        drop(state);
        self.registry.changed.notify_waiters();
    }
}

#[cfg(feature = "test-utils")]
impl WaveClaims {
    pub fn release_for_test(&mut self, key: LaneKey) {
        self.release([key]);
    }

    pub async fn await_other_waves_for_test(
        &mut self,
        keys: &[LaneKey],
        bound: Duration,
    ) -> Vec<ClaimedElsewhere> {
        self.await_other_waves(keys, bound).await
    }
}
