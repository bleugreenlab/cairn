use std::sync::Mutex;

use cairn_inference::engine_pins::{self, EnginePins};
use cairn_models::managed::follow::Follow;
use cairn_models::managed::spec::published_url;
use cairn_models::managed::{PinOrigin, PublishedPin, UPDATE_INTERVAL};

static FOLLOWED: Mutex<Option<PinOrigin>> = Mutex::new(None);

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
    let mut followed = FOLLOWED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let was = engine_pins::install(pins.clone());
    let changed = was.is_none_or(|was| *was != pins) || *followed != Some(origin);
    if changed {
        log::info!("engine pins: following the {origin} engine pins");
    }
    *followed = Some(origin);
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
