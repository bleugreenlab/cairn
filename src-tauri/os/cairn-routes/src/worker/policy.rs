use std::collections::HashMap;
use std::time::Duration;

use cairn_core_base::storage::WakeWindow;

#[doc(hidden)]
pub const DAY_MS: i64 = 86_400_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventLogPolicy {
    #[doc(hidden)]
    pub default_retention_ms: i64,
    #[doc(hidden)]
    pub retention_ms: HashMap<String, i64>,
    #[doc(hidden)]
    pub dispatch_timeout: Duration,
    pub(crate) max_dispatch_age_ms: i64,
    pub(crate) default_wake_settle_ms: i64,
    pub(crate) wake_settle_ms: HashMap<String, i64>,
    #[doc(hidden)]
    pub wake_max_window_ms: i64,
}

impl Default for EventLogPolicy {
    fn default() -> Self {
        Self {
            default_retention_ms: 30 * DAY_MS,
            retention_ms: HashMap::from([("file_changed".to_string(), 14 * DAY_MS)]),
            dispatch_timeout: Duration::from_secs(120),
            max_dispatch_age_ms: 15 * 60_000,
            default_wake_settle_ms: 30_000,
            wake_settle_ms: HashMap::from([("file_changed".to_string(), 60_000)]),
            wake_max_window_ms: 5 * 60_000,
        }
    }
}

impl EventLogPolicy {
    #[doc(hidden)]
    pub fn load(config_dir: &std::path::Path) -> Self {
        let settings = cairn_core::config::settings::load_event_log_settings(config_dir);
        let mut policy = Self::default();
        let parse =
            |key: &str, value: &str| match cairn_core_base::duration::parse_duration_ms(value) {
                Ok(ms) if ms > 0 => Some(ms.min(i64::MAX as u64) as i64),
                _ => {
                    log::warn!("ignoring eventLog.{key} = {value:?}: not a positive duration");
                    None
                }
            };
        let per_source = |key: &str,
                          values: &HashMap<String, String>,
                          default: &mut i64,
                          by_source: &mut HashMap<String, i64>| {
            for (source, value) in values {
                let Some(ms) = parse(&format!("{key}.{source}"), value) else {
                    continue;
                };
                if source == "default" {
                    *default = ms;
                } else {
                    by_source.insert(source.clone(), ms);
                }
            }
        };
        per_source(
            "retention",
            &settings.retention,
            &mut policy.default_retention_ms,
            &mut policy.retention_ms,
        );
        per_source(
            "wakeSettle",
            &settings.wake_settle,
            &mut policy.default_wake_settle_ms,
            &mut policy.wake_settle_ms,
        );
        if let Some(ms) = settings
            .wake_max_window
            .as_deref()
            .and_then(|value| parse("wakeMaxWindow", value))
        {
            policy.wake_max_window_ms = ms;
        }
        if let Some(ms) = settings
            .dispatch_timeout
            .as_deref()
            .and_then(|value| parse("dispatchTimeout", value))
        {
            policy.dispatch_timeout = Duration::from_millis(ms as u64);
        }
        if let Some(ms) = settings
            .max_dispatch_age
            .as_deref()
            .and_then(|value| parse("maxDispatchAge", value))
        {
            policy.max_dispatch_age_ms = ms;
        }
        policy
    }

    #[doc(hidden)]
    pub fn wake_window(&self, source: &str) -> WakeWindow {
        WakeWindow {
            settle_ms: self
                .wake_settle_ms
                .get(source)
                .copied()
                .unwrap_or(self.default_wake_settle_ms),
            max_window_ms: self.wake_max_window_ms,
        }
    }
}
