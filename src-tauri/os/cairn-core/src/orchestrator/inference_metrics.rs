use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use cairn_inference::control::Phase;
use cairn_inference::metrics::{self, EngineSample, EngineSummary};
use cairn_inference::{Addresses, DeploymentId};

use cairn_common::executor_protocol::DeploymentApiKey;

use super::inference::load_inventory;
use super::inference_control::deployment_phases;
use super::inference_keys::{self, Keyed as _};
use super::Orchestrator;

pub const SCRAPE_EVERY: Duration = Duration::from_secs(10);
pub const KEPT_MS: u64 = 10 * 60_000;
pub const RATE_WINDOW_MS: u64 = 60_000;
const SCRAPE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Default)]
struct Window {
    url: String,
    samples: VecDeque<(u64, EngineSample)>,
}

impl Window {
    fn record(&mut self, url: &str, at: u64, sample: EngineSample) {
        if self.url != url {
            self.url = url.to_string();
            self.samples.clear();
        }
        self.samples.push_back((at, sample));
        while self
            .samples
            .front()
            .is_some_and(|(first, _)| at.saturating_sub(*first) > KEPT_MS)
        {
            self.samples.pop_front();
        }
    }

    fn summary(&self) -> EngineSummary {
        let samples: Vec<_> = self.samples.iter().cloned().collect();
        metrics::summarize(&samples, RATE_WINDOW_MS)
    }
}

static WINDOWS: Mutex<BTreeMap<DeploymentId, Window>> = Mutex::new(BTreeMap::new());

fn windows() -> MutexGuard<'static, BTreeMap<DeploymentId, Window>> {
    WINDOWS.lock().unwrap_or_else(|error| error.into_inner())
}

pub fn summaries() -> BTreeMap<DeploymentId, EngineSummary> {
    windows()
        .iter()
        .filter(|(_, window)| !window.samples.is_empty())
        .map(|(id, window)| (id.clone(), window.summary()))
        .collect()
}

fn retain(healthy: &BTreeSet<DeploymentId>) {
    windows().retain(|id, _| healthy.contains(id));
}

async fn scrape(
    client: &reqwest::Client,
    url: &str,
    key: Option<&DeploymentApiKey>,
) -> Option<String> {
    match client.get(url).keyed(key).send().await {
        Ok(response) if response.status().is_success() => response.text().await.ok(),
        _ => None,
    }
}

async fn scrape_once(orch: &Orchestrator, client: &reqwest::Client) -> Result<(), String> {
    let db = &orch.db.local;
    let inventory = load_inventory(db).await?;
    let healthy: BTreeSet<DeploymentId> = deployment_phases(db)
        .await?
        .into_iter()
        .filter(|(_, phase)| matches!(phase, Phase::Healthy { .. }))
        .map(|(id, _)| id)
        .collect();
    retain(&healthy);
    let network = orch.fleet.network();
    let addresses = Addresses::new(&inventory, &network);
    for id in &healthy {
        let Some(deployment) = inventory.deployments.get(id) else {
            continue;
        };
        let Some(head) = addresses.from_orch(&deployment.head) else {
            continue;
        };
        let key = match inference_keys::key(id) {
            Ok(key) => key,
            Err(why) => {
                log::debug!("inference: could not scrape {id}: {why}");
                continue;
            }
        };
        let url = deployment.metrics_url(&head.address);
        let body = scrape(client, &url, key.as_ref()).await;
        let Some(sample) = body
            .map(|body| metrics::parse(&body))
            .filter(|s| s.dialect.is_some())
        else {
            continue;
        };
        windows()
            .entry(id.clone())
            .or_default()
            .record(&url, cairn_fleet::unix_time_ms(), sample);
    }
    Ok(())
}

pub fn spawn_engine_metrics(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let Ok(client) = cairn_tls::client_builder().timeout(SCRAPE_TIMEOUT).build() else {
            log::warn!("inference: no HTTP client for engine metrics");
            return;
        };
        loop {
            if let Err(error) = scrape_once(&orch, &client).await {
                log::debug!("inference: engine metrics scrape failed: {error}");
            }
            tokio::time::sleep(SCRAPE_EVERY).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(prompt: f64) -> EngineSample {
        metrics::parse(&format!("llamacpp:prompt_tokens_total {prompt}\n"))
    }

    #[test]
    fn a_window_keeps_ten_minutes_and_restarts_when_the_endpoint_moves() {
        let mut window = Window::default();
        window.record("http://a/metrics", 0, sample(0.0));
        window.record("http://a/metrics", 300_000, sample(300.0));
        window.record("http://a/metrics", 660_000, sample(660.0));
        let kept: Vec<u64> = window.samples.iter().map(|(at, _)| *at).collect();
        assert_eq!(kept, [300_000, 660_000]);
        assert_eq!(window.summary().prompt_tokens_per_sec, Some(1.0));

        window.record("http://b/metrics", 670_000, sample(5.0));
        assert_eq!(window.samples.len(), 1);
        assert_eq!(window.summary().prompt_tokens_per_sec, None);
    }
}
