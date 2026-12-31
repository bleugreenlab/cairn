use std::collections::HashMap;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;

use cairn_models::discovery::{Deadline, DiscoveryFailure};
use cairn_models::interface::DiscoveryActivity;
use cairn_models::types::catalog::{custom_account_id, DiscoveredModel, ProviderModelCatalog};

use super::Orchestrator;
use crate::backends::backend_for_name;
use crate::backends::inference::INFERENCE_BACKEND_KEY;

const LONGEST_RETRY_AFTER: Duration = Duration::from_secs(60 * 60);

pub struct Discovered {
    pub models: Vec<DiscoveredModel>,
    pub failure: Option<DiscoveryFailure>,
    pub once_accepted: Option<Box<dyn FnOnce() + Send>>,
}

impl From<(Vec<DiscoveredModel>, Option<DiscoveryFailure>)> for Discovered {
    fn from((models, failure): (Vec<DiscoveredModel>, Option<DiscoveryFailure>)) -> Self {
        Self {
            models,
            failure,
            once_accepted: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DiscoveryTiming {
    pub limit: Duration,
    pub listing: Vec<Duration>,
    pub partial: Vec<Duration>,
}

impl Default for DiscoveryTiming {
    fn default() -> Self {
        let secs = |delays: &[u64]| delays.iter().copied().map(Duration::from_secs).collect();
        Self {
            limit: Duration::from_secs(90),
            listing: secs(&[5, 10, 20, 40, 80, 120]),
            // WHY: OpenRouter's refresh costs one request per image model on top of its
            // listings, so a record that keeps failing may not set the pace for all of them.
            partial: secs(&[60, 5 * 60, 30 * 60]),
        }
    }
}

impl DiscoveryTiming {
    fn delay(&self, failure: &DiscoveryFailure, misses: usize) -> Duration {
        let schedule = if failure.partial {
            &self.partial
        } else {
            &self.listing
        };
        let backoff = schedule
            .get(misses)
            .or(schedule.last())
            .copied()
            .unwrap_or(LONGEST_RETRY_AFTER);
        let asked = failure.retry_after.unwrap_or_default();
        backoff.max(asked.min(LONGEST_RETRY_AFTER))
    }
}

#[cfg(any(test, feature = "test-utils"))]
type DiscoveryStub = Arc<dyn Fn(&str, Deadline) -> Discovered + Send + Sync>;

#[derive(Default)]
pub struct CatalogDiscovery {
    slots: Mutex<HashMap<String, Arc<Slot>>>,
    timing: RwLock<DiscoveryTiming>,
    #[cfg(any(test, feature = "test-utils"))]
    stub: RwLock<Option<DiscoveryStub>>,
}

#[derive(Default)]
struct Slot {
    state: Mutex<State>,
    finished: Condvar,
}

#[derive(Default)]
struct State {
    running: bool,
    queued: usize,
    asked: u64,
    covered: u64,
    epoch: u64,
    timer: u64,
    retry_at: Option<i64>,
    misses: usize,
    failing: Option<FailureClass>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FailureClass {
    transient: bool,
    partial: bool,
}

impl Slot {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn supersede(&self) {
        let mut state = self.state();
        state.epoch += 1;
        state.timer += 1;
        state.retry_at = None;
    }

    fn begin(self: &Arc<Self>, timer: Option<u64>) -> Option<Run> {
        let mut state = self.state();
        if timer.is_some_and(|timer| timer != state.timer) {
            return None;
        }
        state.asked += 1;
        let ticket = state.asked;
        while state.running {
            state = self
                .finished
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if state.covered >= ticket {
            return None;
        }
        state.running = true;
        state.covered = state.asked;
        state.timer += 1;
        state.retry_at = None;
        Some(Run {
            epoch: state.epoch,
            slot: self.clone(),
        })
    }
}

struct Run {
    slot: Arc<Slot>,
    epoch: u64,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.slot.state().running = false;
        self.slot.finished.notify_all();
    }
}

pub(super) struct Queued(Arc<Slot>);

impl Drop for Queued {
    fn drop(&mut self) {
        self.0.state().queued -= 1;
    }
}

impl CatalogDiscovery {
    fn slot(&self, provider: &str) -> Arc<Slot> {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(provider.to_string())
            .or_default()
            .clone()
    }

    pub(super) fn queue(&self, provider: &str) -> Queued {
        let slot = self.slot(provider);
        slot.state().queued += 1;
        Queued(slot)
    }

    pub(super) fn supersede(&self, provider: &str) {
        self.slot(provider).supersede();
    }

    pub(super) fn supersede_all(&self) {
        let slots: Vec<Arc<Slot>> = self
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for slot in slots {
            slot.supersede();
        }
    }

    pub fn activity(&self, provider: &str) -> Option<DiscoveryActivity> {
        let slot = self
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(provider)?
            .clone();
        let state = slot.state();
        if state.running || state.queued > 0 {
            return Some(DiscoveryActivity::Running);
        }
        state.retry_at.map(|at| DiscoveryActivity::Retrying { at })
    }

    fn timing(&self) -> DiscoveryTiming {
        self.timing
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_timing_for_test(&self, timing: DiscoveryTiming) {
        *self.timing.write().unwrap() = timing;
    }

    #[cfg(test)]
    pub(crate) fn misses_for_test(&self, provider: &str) -> usize {
        self.slot(provider).state().misses
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn stub_for_test<D: Into<Discovered>>(
        &self,
        stub: impl Fn(&str, Deadline) -> D + Send + Sync + 'static,
    ) {
        *self.stub.write().unwrap() = Some(Arc::new(move |provider, deadline| {
            stub(provider, deadline).into()
        }));
    }
}

impl Orchestrator {
    #[doc(hidden)]
    pub fn refresh_provider_model_catalog_blocking(&self, provider: &str) -> ProviderModelCatalog {
        self.refresh_provider(provider, self.discovers(provider))
    }

    // WHY: a caller can wait here for the run ahead of it, so a provider that was installed
    // when it was asked for is checked again once the wait ends and before publishing.
    pub(super) fn refresh_provider(&self, provider: &str, installed: bool) -> ProviderModelCatalog {
        // WHY: a run overtaken by a credential change publishes nothing, and its caller
        // asked for the catalog those new credentials reach.
        for _ in 0..2 {
            let run = self.catalog_discovery.slot(provider).begin(None);
            let Some(run) = run else { break };
            if self.withdrawn(provider, installed)
                || self.run_discovery(provider, run, installed).is_some()
            {
                break;
            }
        }
        self.stored_catalog(provider)
            .unwrap_or_else(|| ProviderModelCatalog {
                backend: provider.to_string(),
                models: Vec::new(),
                options: backend_for_name(Some(provider)).option_descriptors(),
                refreshed_at: None,
                error: None,
            })
    }

    fn stored_catalog(&self, provider: &str) -> Option<ProviderModelCatalog> {
        self.model_catalog.read().ok()?.get(provider).cloned()
    }

    fn discovers(&self, provider: &str) -> bool {
        provider == INFERENCE_BACKEND_KEY || self.provider_enabled(provider)
    }

    fn withdrawn(&self, provider: &str, installed: bool) -> bool {
        installed && !self.discovers(provider)
    }

    fn run_discovery(&self, provider: &str, run: Run, installed: bool) -> Option<bool> {
        let Discovered {
            models,
            failure,
            once_accepted,
        } = self.discover_within(provider, self.catalog_discovery.timing().limit);
        let changed = self.publish_discovery(
            provider,
            &run,
            installed,
            models,
            failure.as_ref(),
            once_accepted,
        )?;
        let retry = self.settle_discovery(provider, &run, failure.as_ref());
        // WHY: what follows a refresh may refresh this provider again, which waits for this run.
        drop(run);
        if let Some((delay, timer)) = retry {
            self.schedule_discovery_retry(provider, delay, timer);
        }
        if let Some(entry) = self.stored_catalog(provider) {
            crate::token_meters::set_offer_tokenizers(provider, &entry.models);
        }
        self.retry_workspace_embedding_for(provider);
        Some(changed)
    }

    fn publish_discovery(
        &self,
        provider: &str,
        run: &Run,
        installed: bool,
        mut models: Vec<DiscoveredModel>,
        failure: Option<&DiscoveryFailure>,
        once_accepted: Option<Box<dyn FnOnce() + Send>>,
    ) -> Option<bool> {
        let options = backend_for_name(Some(provider)).option_descriptors();
        let mut catalog = self.model_catalog.write().ok()?;
        // WHY: a credential change or removal raises the epoch under this lock, so holding it
        // until everything is written leaves neither publication able to follow one.
        let state = run.slot.state();
        if state.epoch != run.epoch || self.withdrawn(provider, installed) {
            return None;
        }
        let previous = catalog.get(provider);
        let mut refreshed_at = failure.is_none().then(|| chrono::Utc::now().timestamp());
        if let (Some(previous), Some(_)) = (previous, failure) {
            if models.is_empty() {
                models = previous.models.clone();
                refreshed_at = previous.refreshed_at;
            } else if custom_account_id(provider).is_some() {
                for model in &previous.models {
                    if !models.iter().any(|known| known.id == model.id) {
                        models.push(model.clone());
                    }
                }
            }
        }
        let error = failure.map(|failure| failure.message.clone());
        let changed = error.is_none()
            || previous.is_none_or(|previous| previous.error != error || previous.models != models);
        catalog.insert(
            provider.to_string(),
            ProviderModelCatalog {
                backend: provider.to_string(),
                models,
                options,
                refreshed_at,
                error,
            },
        );
        drop(catalog);
        if let Some(once_accepted) = once_accepted {
            once_accepted();
        }
        drop(state);
        Some(changed)
    }

    fn settle_discovery(
        &self,
        provider: &str,
        run: &Run,
        failure: Option<&DiscoveryFailure>,
    ) -> Option<(Duration, u64)> {
        let retries = self.catalog_rediscovery && self.discovers(provider);
        let timing = self.catalog_discovery.timing();
        let mut state = run.slot.state();
        let class = failure.map(|failure| FailureClass {
            transient: failure.transient,
            partial: failure.partial,
        });
        let was = std::mem::replace(&mut state.failing, class);
        if was != class {
            state.misses = 0;
        }
        match failure {
            Some(failure) if was != class => log::warn!(
                "models: {provider} discovery failed ({}): {}",
                match (failure.transient, retries) {
                    (true, true) => "Cairn retries it",
                    (true, false) => "passing",
                    (false, _) => "not retried",
                },
                cairn_common::security::sanitize::clean_failure_text(&failure.message)
            ),
            None if was.is_some() => log::info!("models: {provider} discovery recovered"),
            _ => {}
        }
        let failure = failure.filter(|failure| failure.transient && retries)?;
        if state.epoch != run.epoch {
            return None;
        }
        let delay = timing.delay(failure, state.misses);
        state.misses += 1;
        state.timer += 1;
        state.retry_at =
            Some((chrono::Utc::now() + chrono::Duration::from_std(delay).ok()?).timestamp());
        Some((delay, state.timer))
    }

    fn schedule_discovery_retry(&self, provider: &str, delay: Duration, timer: u64) {
        let orch = self.clone();
        let provider = provider.to_string();
        self.spawn_detached(async move {
            tokio::time::sleep(delay).await;
            std::thread::spawn(move || orch.retry_discovery(&provider, timer));
        });
    }

    fn retry_discovery(&self, provider: &str, timer: u64) {
        let slot = self.catalog_discovery.slot(provider);
        if !self.discovers(provider) {
            slot.supersede();
            return;
        }
        let Some(run) = slot.begin(Some(timer)) else {
            return;
        };
        if self.run_discovery(provider, run, true) == Some(true) {
            self.model_catalog_refreshed();
        }
    }

    pub(super) fn forget_provider_models(&self, provider: &str) {
        if provider == INFERENCE_BACKEND_KEY {
            return;
        }
        self.catalog_discovery.supersede(provider);
        if let Ok(mut catalog) = self.model_catalog.write() {
            catalog.remove(provider);
        }
    }

    fn discover_within(&self, provider: &str, limit: Duration) -> Discovered {
        let deadline = Deadline::after(limit - limit / 10);
        let (answer, answered) = std::sync::mpsc::channel();
        let orch = self.clone();
        let name = provider.to_string();
        std::thread::spawn(move || {
            let _ = answer.send(orch.discover_provider(&name, deadline));
        });
        let failed =
            |message: String| (Vec::new(), Some(DiscoveryFailure::transient(message))).into();
        match answered.recv_timeout(limit) {
            Ok(discovered) => discovered,
            Err(RecvTimeoutError::Timeout) => failed(format!(
                "model discovery did not finish within {} seconds",
                limit.as_secs()
            )),
            Err(RecvTimeoutError::Disconnected) => {
                failed("model discovery stopped unexpectedly".to_string())
            }
        }
    }

    fn discover_provider(&self, provider: &str, deadline: Deadline) -> Discovered {
        #[cfg(any(test, feature = "test-utils"))]
        {
            let stub = self.catalog_discovery.stub.read().unwrap().clone();
            if let Some(stub) = stub {
                return stub(provider, deadline);
            }
        }
        if let Some(account_id) = custom_account_id(provider) {
            return match crate::backends::custom::CustomProviderConfig::resolve_with_access(
                self,
                account_id,
                None,
                crate::credentials::CredentialAccess::NoPrompt,
            ) {
                Ok(config) => crate::backends::custom::models::discover_blocking(&config),
                Err(error) => (Vec::new(), Some(DiscoveryFailure::settled(error))),
            }
            .into();
        }
        let previous = || {
            self.stored_catalog(provider)
                .map(|entry| entry.models)
                .unwrap_or_default()
        };
        match provider {
            "claude" => crate::backends::claude::discover_catalog_blocking(self),
            "codex" => return crate::backends::codex::discover_catalog_blocking(self, deadline),
            "ollama" => crate::backends::ollama::models::discover_catalog_blocking(self, deadline),
            crate::backends::actual::ACTUAL_BACKEND_KEY => {
                crate::backends::actual::models::discover_catalog_blocking(
                    self,
                    &previous(),
                    deadline,
                )
            }
            INFERENCE_BACKEND_KEY => {
                crate::backends::inference::discover_catalog_blocking(self, deadline)
            }
            crate::backends::openrouter::OPENROUTER_BACKEND_KEY => {
                crate::backends::openrouter::discover_catalog_blocking(&previous(), deadline)
            }
            crate::backends::opencode::OPENCODE_BACKEND_KEY => {
                match crate::backends::opencode::models::discover_models_blocking(deadline) {
                    Ok(models) => (models, None),
                    Err(failure) => (Vec::new(), Some(failure)),
                }
            }
            crate::backends::typesafe::TYPESAFE_BACKEND_KEY => {
                crate::backends::typesafe::discover_catalog_blocking(self, &previous())
            }
            _ => match backend_for_name(Some(provider)).discover_models() {
                Ok(models) => (models, None),
                Err(error) => (Vec::new(), Some(DiscoveryFailure::settled(error))),
            },
        }
        .into()
    }
}
