//! What every archival maintenance pass shares: the operator's off switch and
//! the archival permit. Folding the logical log by the shared rule is
//! `crate::storage::fold_if_due`.

use std::time::{Duration, Instant};

use super::rewrite::ARCHIVAL_GATE;

/// Whether a pass with an environment switch runs, given the switch's value:
/// unless explicitly turned off (`off`, `0`, `false` or `no`, any case).
pub fn switch_enabled(setting: Option<&str>) -> bool {
    !matches!(
        setting
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("off" | "0" | "false" | "no")
    )
}

/// Take the process-wide archival permit, adding the wait to `waited`.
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
