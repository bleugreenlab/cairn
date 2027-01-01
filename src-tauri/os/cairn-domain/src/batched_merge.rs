use serde::de::{Deserializer, Error, Unexpected, Visitor};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Duration;

pub const MAX_BATCH_PRS: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct BatchedMergeSettings {
    #[serde(deserialize_with = "enabled")]
    pub enabled: bool,
    #[serde(deserialize_with = "min")]
    pub min: u32,
    #[serde(deserialize_with = "max_lines")]
    pub max_lines: u32,
    #[serde(deserialize_with = "every_minutes")]
    pub every_minutes: u32,
}

impl Default for BatchedMergeSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            min: 2,
            max_lines: 1000,
            every_minutes: 15,
        }
    }
}

impl BatchedMergeSettings {
    pub fn every(&self) -> Duration {
        Duration::from_secs(u64::from(self.every_minutes) * 60)
    }

    pub fn lone_pr_flush_after(&self) -> Duration {
        self.every() * 2
    }
}

fn enabled<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    struct Switch;

    impl Visitor<'_> for Switch {
        type Value = bool;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("batchedMerge.enabled to be true or false")
        }

        fn visit_bool<E: Error>(self, value: bool) -> Result<bool, E> {
            Ok(value)
        }
    }

    deserializer.deserialize_bool(Switch)
}

fn min<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    deserializer.deserialize_u32(AtLeastOne("min"))
}

fn max_lines<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    deserializer.deserialize_u32(AtLeastOne("maxLines"))
}

fn every_minutes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    deserializer.deserialize_u32(AtLeastOne("everyMinutes"))
}

// WHY: serde_json reports a bad value without its path, so the settings
// transport names the field only if the expectation does.
struct AtLeastOne(&'static str);

impl Visitor<'_> for AtLeastOne {
    type Value = u32;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "batchedMerge.{} to be a whole number from 1 to {}",
            self.0,
            u32::MAX
        )
    }

    fn visit_u64<E: Error>(self, value: u64) -> Result<u32, E> {
        u32::try_from(value)
            .ok()
            .filter(|value| *value >= 1)
            .ok_or_else(|| E::invalid_value(Unexpected::Unsigned(value), &self))
    }

    fn visit_i64<E: Error>(self, value: i64) -> Result<u32, E> {
        match u64::try_from(value) {
            Ok(value) => self.visit_u64(value),
            Err(_) => Err(E::invalid_value(Unexpected::Signed(value), &self)),
        }
    }
}
