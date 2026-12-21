use std::sync::{Arc, OnceLock, RwLock};

use cairn_inference::engine_pins::{self, EnginePins};
use cairn_models::managed::follow::Follow;
use cairn_models::managed::spec::published_url;
use cairn_models::managed::{PinOrigin, PublishedPin, UPDATE_INTERVAL};

static CURRENT: RwLock<Option<(Arc<EnginePins>, PinOrigin)>> = RwLock::new(None);

fn embedded() -> Arc<EnginePins> {
    static EMBEDDED: OnceLock<Arc<EnginePins>> = OnceLock::new();
    EMBEDDED
        .get_or_init(|| Arc::new(EnginePins::embedded().clone()))
        .clone()
}

pub fn current() -> Arc<EnginePins> {
    match &*CURRENT
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
    {
        Some((pins, _)) => pins.clone(),
        None => embedded(),
    }
}

fn follow_once() {
    let source = PublishedPin::new(
        published_url(&engine_pins::release_tag(), engine_pins::ENGINE_PINS_FILE),
        "engine-pins",
    );
    let cache_dir = cairn_common::paths::cairn_home()
        .join("inference")
        .join("engine-pins");
    let (pins, origin) = Follow {
        name: "engine pins",
        source: &source,
        cache_dir: &cache_dir,
        embedded: EnginePins::embedded(),
        prefer_embedded: cairn_common::paths::is_dev(),
    }
    .effective(EnginePins::parse, |_| true);
    let mut current = CURRENT
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let changed = current
        .as_ref()
        .is_none_or(|(was, was_origin)| **was != pins || *was_origin != origin);
    if changed {
        log::info!("engine pins: following the {origin} engine pins");
    }
    *current = Some((Arc::new(pins), origin));
}

impl super::Orchestrator {
    pub fn spawn_engine_pins_follow(&self) {
        cairn_common::task::spawn(async move {
            let mut interval = tokio::time::interval(UPDATE_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                if let Err(error) = tokio::task::spawn_blocking(follow_once).await {
                    log::warn!("engine pins: the follow task failed: {error}");
                }
            }
        });
    }
}
