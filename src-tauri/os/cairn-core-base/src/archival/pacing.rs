use std::time::{Duration, Instant};

use super::rewrite::ARCHIVAL_GATE;

pub fn switch_enabled(setting: Option<&str>) -> bool {
    !matches!(
        setting
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("off" | "0" | "false" | "no")
    )
}

pub(crate) async fn acquire_gate(
    waited: &mut Duration,
) -> Result<tokio::sync::SemaphorePermit<'static>, String> {
    let started = Instant::now();
    let permit = ARCHIVAL_GATE
        .acquire()
        .await
        .map_err(|error| format!("archival gate closed: {error}"))?;
    *waited += started.elapsed();
    Ok(permit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_switch_turns_off_only_on_an_explicit_value() {
        for off in ["off", " 0 ", "false", "No"] {
            assert!(!switch_enabled(Some(off)), "{off}");
        }
        for on in [None, Some("offline")] {
            assert!(switch_enabled(on), "{on:?}");
        }
    }
}
