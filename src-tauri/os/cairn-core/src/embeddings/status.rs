//! The one answer to "where is embedding at?", for the Settings page, the
//! `cairn://models/embeddings` resource and agents alike.
//!
//! It reads three things that already exist rather than keeping a status of
//! its own: the selection and consent (the setting and the account), the
//! health gate (`super::embedder`), and how much of each corpus holds a
//! vector of the active space, counted within the consent scope. The turn
//! count is SQL over an index; the resource count is the resource sweep's
//! last walk (`super::resources`), because artifact and memory URIs are
//! derived and cannot be counted in SQL. Whether the active model has vibe
//! axes yet, and how far learning them is, is the recompute's last report
//! (`super::vibe_recompute`).

use std::time::{SystemTime, UNIX_EPOCH};

use super::embedder::{Corpus, EmbedHealth, EmbedSpace};
use super::space::{ResourceProgress, SpaceKeeper};
use super::turns::TurnProgress;
use super::vibe_recompute::VibeAxesProgress;

/// Where embedding is.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum EmbeddingState {
    /// History is still being embedded into the active space.
    Running,
    /// The provider failed; nothing is sent until `retry_at`.
    #[serde(rename_all = "camelCase")]
    Paused {
        since: Option<i64>,
        last_error: Option<String>,
        retry_at: i64,
    },
    /// History is still short of the active space, and the operator paused
    /// the backfill: new turns, producers' writes and queries still embed.
    BackfillPaused,
    /// Every eligible turn and resource holds a vector of the active space,
    /// and the space's vibe axes are not being learned.
    Complete,
    NotSet,
    Verifying,
    /// The selection cannot be embedded with on this device.
    Unavailable {
        reason: String,
    },
}

/// The health gate as a status read shows it. Times are epoch milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthStatus {
    pub configured: bool,
    pub unavailable_since: Option<i64>,
    pub last_error: Option<String>,
    pub retry_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingStatus {
    /// The model, as `provider/model`.
    pub selection: Option<String>,
    /// Whether history that predates this install is in scope.
    pub consented: bool,
    /// The space the selection embeds into, when it resolves.
    pub space: Option<EmbedSpace>,
    pub health: HealthStatus,
    /// Whether the operator paused the history backfill, whatever the state.
    pub backfill_paused: bool,
    pub state: EmbeddingState,
    /// `None` when the selection does not resolve.
    pub turns: Option<TurnProgress>,
    /// `None` until the resource sweep has walked the corpus in this space.
    pub resources: Option<ResourceProgress>,
    /// Vibe colour axes for this space; `None` until the recompute has looked.
    pub vibes: Option<VibeAxesProgress>,
}

fn millis(at: SystemTime) -> i64 {
    at.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

/// What the counts and the gate add up to.
#[allow(clippy::too_many_arguments)]
fn state_of(
    space: Option<&EmbedSpace>,
    health: &EmbedHealth,
    turns: Option<&TurnProgress>,
    resources: Option<&ResourceProgress>,
    vibes: Option<&VibeAxesProgress>,
    backfill_paused: bool,
    now: SystemTime,
    unavailable: impl FnOnce() -> String,
) -> EmbeddingState {
    if space.is_none() || !health.configured {
        return EmbeddingState::Unavailable {
            reason: unavailable(),
        };
    }
    if let Some(retry_at) = health.retry_at.filter(|at| *at > now) {
        return EmbeddingState::Paused {
            since: health.unavailable_since.map(millis),
            last_error: health.last_error.clone(),
            retry_at: millis(retry_at),
        };
    }
    let turns_short = turns.is_none_or(|turns| turns.embedded < turns.eligible);
    let resources_short = resources.is_none_or(|resources| resources.embedded < resources.eligible);
    let learning_vibes = matches!(
        vibes,
        Some(VibeAxesProgress::Sampling | VibeAxesProgress::Embedding { .. })
    );
    if backfill_paused && (turns_short || resources_short) {
        EmbeddingState::BackfillPaused
    } else if turns_short || resources_short || learning_vibes {
        EmbeddingState::Running
    } else {
        EmbeddingState::Complete
    }
}

/// The status of `keeper`'s stores for the selection `selection`.
/// `unavailable` says why, when the selection cannot be embedded with.
pub async fn embedding_status(
    keeper: &SpaceKeeper,
    selection: Option<&str>,
    unavailable: impl FnOnce(&str) -> Option<String>,
) -> EmbeddingStatus {
    let embedder = keeper.embedder();
    let space = selection.and_then(|_| embedder.space());
    let health = selection.map(|_| embedder.health()).unwrap_or_default();
    let turns = match space.as_ref() {
        Some(space) => match keeper.turn_progress(&space.key(Corpus::Turns), None).await {
            Ok(progress) => Some(progress),
            Err(error) => {
                log::debug!("embedding status: counting turns failed: {error}");
                None
            }
        },
        None => None,
    };
    let resources = space.as_ref().and(keeper.resource_progress());
    let vibes = space.as_ref().and(keeper.vibe_progress());
    let backfill_paused = keeper.backfill_paused().await.unwrap_or_else(|error| {
        log::debug!("embedding status: reading the backfill pause failed: {error}");
        false
    });
    let state = selection.map_or(EmbeddingState::NotSet, |selection| {
        let reason = if space.is_none() || !health.configured {
            let Some(reason) = unavailable(selection) else {
                return EmbeddingState::Verifying;
            };
            reason
        } else {
            String::new()
        };
        state_of(
            space.as_ref(),
            &health,
            turns.as_ref(),
            resources.as_ref(),
            vibes.as_ref(),
            backfill_paused,
            SystemTime::now(),
            || reason,
        )
    });
    EmbeddingStatus {
        selection: selection.map(str::to_string),
        consented: selection.is_some(),
        space,
        health: HealthStatus {
            configured: health.configured,
            unavailable_since: health.unavailable_since.map(millis),
            last_error: health.last_error.clone(),
            retry_at: health.retry_at.map(millis),
        },
        backfill_paused,
        state,
        turns,
        resources,
        vibes,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::embeddings::embedder::stub::StubEmbed;
    use crate::embeddings::space::tests::keeper;
    use crate::embeddings::Trigger;

    fn space() -> EmbedSpace {
        EmbedSpace {
            provider: "p".into(),
            model: "m".into(),
            turn_dims: Some(4),
            resource_dims: Some(4),
        }
    }

    fn configured() -> EmbedHealth {
        EmbedHealth {
            configured: true,
            ..EmbedHealth::default()
        }
    }

    fn progress(embedded: u64, eligible: u64) -> (TurnProgress, ResourceProgress) {
        (
            TurnProgress {
                embedded,
                eligible,
                deferred: 0,
            },
            ResourceProgress { embedded, eligible },
        )
    }

    #[test]
    fn the_state_follows_the_gate_then_the_counts() {
        let now = SystemTime::now();
        let reason = || "no token".to_string();
        assert_eq!(
            state_of(None, &configured(), None, None, None, false, now, reason),
            EmbeddingState::Unavailable {
                reason: "no token".into()
            }
        );
        assert!(matches!(
            state_of(
                Some(&space()),
                &EmbedHealth::default(),
                None,
                None,
                None,
                false,
                now,
                reason
            ),
            EmbeddingState::Unavailable { .. }
        ));

        let paused = EmbedHealth {
            unavailable_since: Some(now - Duration::from_secs(60)),
            last_error: Some("HTTP 503".into()),
            retry_at: Some(now + Duration::from_secs(30)),
            ..configured()
        };
        let (turns, resources) = progress(1, 2);
        assert_eq!(
            state_of(
                Some(&space()),
                &paused,
                Some(&turns),
                Some(&resources),
                None,
                false,
                now,
                reason
            ),
            EmbeddingState::Paused {
                since: paused.unavailable_since.map(millis),
                last_error: Some("HTTP 503".into()),
                retry_at: millis(now + Duration::from_secs(30)),
            }
        );

        let running_with = |turns: TurnProgress,
                            resources: Option<ResourceProgress>,
                            vibes: Option<VibeAxesProgress>| {
            state_of(
                Some(&space()),
                &configured(),
                Some(&turns),
                resources.as_ref(),
                vibes.as_ref(),
                false,
                now,
                reason,
            )
        };
        let running = |turns, resources| running_with(turns, resources, None);
        let (short, done) = (progress(1, 2).0, progress(2, 2));
        assert_eq!(running(short, Some(done.1)), EmbeddingState::Running);
        assert_eq!(
            running(done.0, None),
            EmbeddingState::Running,
            "resources not yet counted"
        );
        assert_eq!(
            running(done.0, Some(progress(0, 3).1)),
            EmbeddingState::Running
        );
        assert_eq!(running(done.0, Some(done.1)), EmbeddingState::Complete);
        assert_eq!(
            running_with(
                done.0,
                Some(done.1),
                Some(VibeAxesProgress::Embedding {
                    embedded: 3,
                    total: 9
                })
            ),
            EmbeddingState::Running,
            "learning vibe axes is still work under way"
        );
        assert_eq!(
            running_with(done.0, Some(done.1), Some(VibeAxesProgress::Ready)),
            EmbeddingState::Complete
        );

        // An operator's pause reads as such while history is short, gives
        // way to a provider outage, and says nothing once history is done.
        let held = |turns: TurnProgress, health: &EmbedHealth| {
            state_of(
                Some(&space()),
                health,
                Some(&turns),
                Some(&done.1),
                None,
                true,
                now,
                reason,
            )
        };
        assert_eq!(held(short, &configured()), EmbeddingState::BackfillPaused);
        assert!(matches!(
            held(short, &paused),
            EmbeddingState::Paused { .. }
        ));
        assert_eq!(held(done.0, &configured()), EmbeddingState::Complete);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unresolved_selection_reads_unavailable_with_its_reason() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("status-unresolved.db").await);
        let stub = Arc::new(StubEmbed::new("m", 4));
        stub.set_unresolved();
        let (keeper, _worker) = keeper(db, stub);
        let unset = embedding_status(&keeper, None, |_| panic!("no model to diagnose")).await;
        assert_eq!(unset.state, EmbeddingState::NotSet);
        assert_eq!(unset.selection, None);
        let verifying = embedding_status(&keeper, Some("x/y"), |_| None).await;
        assert_eq!(verifying.state, EmbeddingState::Verifying);
        assert_eq!(verifying.space, None);

        let status = embedding_status(&keeper, Some("x/y"), |_| Some("x is offline".into())).await;
        assert_eq!(
            status.state,
            EmbeddingState::Unavailable {
                reason: "x is offline".into()
            }
        );
        assert_eq!(
            (status.space, status.turns, status.resources),
            (None, None, None)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_fresh_switch_reads_running_with_nothing_embedded() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("status-switch.db").await);
        let stub = Arc::new(StubEmbed::new("m", 4));
        let (keeper, _worker) = keeper(db, stub);
        keeper.reconcile(Trigger::Startup).await.unwrap();
        let status = embedding_status(&keeper, Some("p/m"), |_| None).await;
        assert_eq!(status.state, EmbeddingState::Running);
        assert_eq!(status.turns.map(|turns| turns.embedded), Some(0));
        assert_eq!(status.resources, None);
        let json = serde_json::to_value(&status).unwrap();
        assert_eq!(json["state"]["kind"], "running");
        assert_eq!(json["space"]["turnDims"], 4);
    }
}
