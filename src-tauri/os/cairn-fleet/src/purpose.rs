use crate::callback_sink::lock_through_poison;
use crate::coalescing::Detachment;
use crate::execution_lifetime::CancelCause;
use crate::runtime::FleetRuntime;
use crate::{compact_duration, Fleet};
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_config::fleet::FleetConfig;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cairn_core_base::storage::{LocalDb, RowExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::{unix_time_ms, RequestIdentity};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PurposeKey(String);

impl PurposeKey {
    pub fn main_cadence(project_id: &str, check: &str, platform: &str) -> Self {
        Self(format!("main-cadence:{project_id}:{check}:{platform}"))
    }

    pub fn from_persisted(key: String) -> Self {
        Self(key)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_merge_queue_lane(&self) -> bool {
        self.as_str().starts_with(MERGE_QUEUE_LANE_PURPOSE_PREFIX)
    }

    pub fn main_cadence_lane(&self) -> Option<(&str, &str)> {
        let rest = self.0.strip_prefix("main-cadence:")?;
        let (rest, platform) = rest.rsplit_once(':')?;
        let (_, check) = rest.rsplit_once(':')?;
        Some((check, platform))
    }
}

impl std::fmt::Display for PurposeKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub fn stamp(unix_ms: u64) -> String {
    cairn_platform::clock::stamp_millis_with_seconds(unix_ms as i64)
        .unwrap_or_else(|| format!("unix ms {unix_ms}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemPhase {
    Preparing,
    Dispatched,
}

impl ItemPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Dispatched => "dispatched",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "preparing" => Some(Self::Preparing),
            "dispatched" => Some(Self::Dispatched),
            _ => None,
        }
    }

    pub fn describe_retirement(self) -> &'static str {
        match self {
            Self::Preparing => "before it reached a machine",
            Self::Dispatched => "after it was granted to a machine",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebtPlacement {
    pub executor_id: String,
    pub generation: u64,
    pub dispatched_at_unix_ms: u64,
    pub awaiting_post_boot_account: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RetirementCause {
    Displaced { by: RequestIdentity },
    Retracted,
    Unanswered,
    Reloaded,
}

impl RetirementCause {
    pub fn describe(&self) -> String {
        match self {
            Self::Displaced { by } => {
                format!("displaced by request {} attempt {}", by.0, by.1)
            }
            Self::Retracted => "retracted with nothing replacing it".into(),
            Self::Unanswered => {
                "nothing displaced it; its attempt ended without the machine answering".into()
            }
            Self::Reloaded => "it was the live answer when the runner last stopped".into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum UnconfirmedReason {
    GrantAbandoned { detail: String },
    LeaderVanished,
    RunnerRestarted { at_unix_ms: u64 },
}

impl UnconfirmedReason {
    pub fn describe(&self) -> String {
        match self {
            Self::GrantAbandoned { detail } => format!("grant abandoned by the runner: {detail}"),
            Self::LeaderVanished => "leader task vanished".into(),
            Self::RunnerRestarted { at_unix_ms } => {
                format!("runner restarted at {}", stamp(*at_unix_ms))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum Confirmation {
    Awaiting,
    Unconfirmed {
        since_unix_ms: u64,
        reason: UnconfirmedReason,
    },
}

impl Confirmation {
    pub fn describe(&self) -> String {
        match self {
            Self::Awaiting => "awaiting its own terminal outcome".into(),
            Self::Unconfirmed {
                reason: reason @ UnconfirmedReason::RunnerRestarted { .. },
                ..
            } => format!("unconfirmed: {}", reason.describe()),
            Self::Unconfirmed {
                since_unix_ms,
                reason,
            } => format!(
                "unconfirmed since {}: {}",
                stamp(*since_unix_ms),
                reason.describe()
            ),
        }
    }
}

#[derive(Clone, Debug)]
struct LiveItem {
    request: RequestIdentity,
    phase: ItemPhase,
    armed_at_unix_ms: u64,
    placement: Option<DebtPlacement>,
}

#[derive(Clone, Debug)]
struct RetiringItem {
    request: RequestIdentity,
    phase: ItemPhase,
    placement: Option<DebtPlacement>,
    cause: RetirementCause,
    confirmation: Confirmation,
    retired_at_unix_ms: u64,
}

impl RetiringItem {
    fn from_live(
        live: LiveItem,
        cause: RetirementCause,
        confirmation: Confirmation,
        at_unix_ms: u64,
    ) -> Self {
        Self {
            request: live.request,
            phase: live.phase,
            placement: live.placement,
            cause,
            confirmation,
            retired_at_unix_ms: at_unix_ms,
        }
    }

    fn view(&self, key: &PurposeKey) -> PurposeDebtView {
        PurposeDebtView {
            key: key.clone(),
            request: self.request.clone(),
            phase: self.phase,
            placement: self.placement.clone(),
            cause: self.cause.clone(),
            confirmation: self.confirmation.clone(),
            retired_at_unix_ms: self.retired_at_unix_ms,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurposeDebtView {
    pub key: PurposeKey,
    pub request: RequestIdentity,
    pub phase: ItemPhase,
    pub placement: Option<DebtPlacement>,
    pub cause: RetirementCause,
    pub confirmation: Confirmation,
    pub retired_at_unix_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DebtRowState {
    Live,
    Retiring,
}

impl DebtRowState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Retiring => "retiring",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurposeDebtRow {
    pub key: PurposeKey,
    pub request: RequestIdentity,
    pub state: DebtRowState,
    pub phase: ItemPhase,
    pub placement: DebtPlacement,
    pub cause: Option<RetirementCause>,
    pub confirmation: Option<Confirmation>,
    pub retired_at_unix_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DebtChange {
    Upsert(PurposeDebtRow),
    Delete {
        key: PurposeKey,
        request: RequestIdentity,
    },
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PostBootAccount {
    pub settled: Vec<PurposeDebtView>,
    pub still_running: Vec<RequestIdentity>,
}

#[derive(Default)]
struct PurposeState {
    live: Option<LiveItem>,
    retiring: Vec<RetiringItem>,
}

impl PurposeState {
    fn is_vacant(&self) -> bool {
        self.live.is_none() && self.retiring.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    Admitted,
    Replaced {
        retire: RequestIdentity,
        phase: ItemPhase,
    },
    Superseded {
        holder: RequestIdentity,
    },
}

#[derive(Default)]
pub struct PurposeRegistry {
    items: HashMap<PurposeKey, PurposeState>,
    regeneration_owners: HashSet<String>,
    regeneration_warnings: HashMap<String, u64>,
    journal: Option<mpsc::UnboundedSender<DebtChange>>,
    lost_before_reload: Option<HashSet<String>>,
}

pub struct RegenerationLease {
    pub owner: String,
    pub stop: crate::execution_lifetime::PlacementStop,
}

pub fn is_regeneration_owner(id: &str) -> bool {
    id.strip_prefix("regen-")
        .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
}

const MERGE_QUEUE_LANE_PURPOSE_PREFIX: &str = "merge-queue-lane:";

pub fn merge_queue_lane_purpose(lane_id: &str) -> PurposeKey {
    PurposeKey::from_persisted(format!("{MERGE_QUEUE_LANE_PURPOSE_PREFIX}{lane_id}"))
}

impl PurposeRegistry {
    pub fn add_regeneration_owner(&mut self, owner: &str) -> bool {
        self.regeneration_owners.insert(owner.to_owned())
    }

    pub fn remove_regeneration_owner(&mut self, owner: &str) {
        self.regeneration_owners.remove(owner);
    }

    pub fn regeneration_warnings(&mut self, owner: &str, now: u64) -> (bool, Vec<PurposeDebtView>) {
        let active = self.regeneration_owners.contains(owner);
        let debts = self.debts_for(&merge_queue_lane_purpose(owner));
        let warnings = if debts.is_empty() {
            self.regeneration_warnings.remove(owner);
            Vec::new()
        } else {
            let next = self
                .regeneration_warnings
                .entry(owner.to_owned())
                .or_default();
            if now >= *next {
                *next = now.saturating_add(300_000);
                debts
            } else {
                Vec::new()
            }
        };
        (active, warnings)
    }

    pub fn expect_reload(&mut self) {
        self.lost_before_reload = Some(HashSet::new());
    }

    pub fn machine_lost(&mut self, executor_id: &str) -> Vec<PurposeDebtView> {
        if let Some(lost) = self.lost_before_reload.as_mut() {
            lost.insert(executor_id.to_string());
        }
        let merge_queue = self.merge_queue_attempts();
        self.settle_on_machine(executor_id, |key, _| !merge_queue.contains(key))
    }

    pub fn attach_journal(&mut self, journal: mpsc::UnboundedSender<DebtChange>) {
        self.journal = Some(journal);
    }

    fn placed(&self, request: &RequestIdentity) -> bool {
        self.items.values().any(|state| {
            state
                .live
                .as_ref()
                .is_some_and(|live| &live.request == request && live.placement.is_some())
                || state
                    .retiring
                    .iter()
                    .any(|item| &item.request == request && item.placement.is_some())
        })
    }

    fn journal_item(&self, key: &PurposeKey, request: &RequestIdentity, was_placed: bool) {
        let Some(journal) = &self.journal else {
            return;
        };
        let row = self.items.get(key).and_then(|state| {
            if let Some(live) = state.live.as_ref().filter(|live| &live.request == request) {
                return live.placement.clone().map(|placement| PurposeDebtRow {
                    key: key.clone(),
                    request: request.clone(),
                    state: DebtRowState::Live,
                    phase: live.phase,
                    placement,
                    cause: None,
                    confirmation: None,
                    retired_at_unix_ms: None,
                });
            }
            state
                .retiring
                .iter()
                .find(|item| &item.request == request)
                .and_then(|item| {
                    item.placement.clone().map(|placement| PurposeDebtRow {
                        key: key.clone(),
                        request: request.clone(),
                        state: DebtRowState::Retiring,
                        phase: item.phase,
                        placement,
                        cause: Some(item.cause.clone()),
                        confirmation: Some(item.confirmation.clone()),
                        retired_at_unix_ms: Some(item.retired_at_unix_ms),
                    })
                })
        });
        let change = match row {
            Some(row) => DebtChange::Upsert(row),
            None if was_placed => DebtChange::Delete {
                key: key.clone(),
                request: request.clone(),
            },
            None => return,
        };
        let _ = journal.send(change);
    }

    fn journal_removed(&self, key: &PurposeKey, request: &RequestIdentity) {
        if let Some(journal) = &self.journal {
            let _ = journal.send(DebtChange::Delete {
                key: key.clone(),
                request: request.clone(),
            });
        }
    }

    fn prune(&mut self) {
        self.items.retain(|_, state| !state.is_vacant());
    }

    pub fn admit(
        &mut self,
        key: PurposeKey,
        request: RequestIdentity,
        armed_at_unix_ms: u64,
    ) -> Admission {
        let state = self.items.entry(key.clone()).or_default();
        let Some(existing) = state.live.as_mut() else {
            state.live = Some(LiveItem {
                request,
                phase: ItemPhase::Preparing,
                armed_at_unix_ms,
                placement: None,
            });
            return Admission::Admitted;
        };
        if existing.request == request {
            return Admission::Admitted;
        }
        // WHY: ties go to the incumbent; two items armed in the same millisecond would
        // otherwise replace each other indefinitely.
        if existing.armed_at_unix_ms >= armed_at_unix_ms {
            return Admission::Superseded {
                holder: existing.request.clone(),
            };
        }
        let displaced = state
            .live
            .replace(LiveItem {
                request: request.clone(),
                phase: ItemPhase::Preparing,
                armed_at_unix_ms,
                placement: None,
            })
            .expect("the live item was just read");
        let retire = displaced.request.clone();
        let phase = displaced.phase;
        let was_placed = displaced.placement.is_some();
        state.retiring.push(RetiringItem::from_live(
            displaced,
            RetirementCause::Displaced { by: request },
            Confirmation::Awaiting,
            armed_at_unix_ms,
        ));
        self.journal_item(&key, &retire, was_placed);
        Admission::Replaced { retire, phase }
    }

    pub fn retire(&mut self, request: &RequestIdentity, at_unix_ms: u64) -> bool {
        self.retire_live(
            request,
            RetirementCause::Retracted,
            Confirmation::Awaiting,
            at_unix_ms,
        )
    }

    fn retire_live(
        &mut self,
        request: &RequestIdentity,
        cause: RetirementCause,
        confirmation: Confirmation,
        at_unix_ms: u64,
    ) -> bool {
        let Some((key, state)) = self.items.iter_mut().find(|(_, state)| {
            state
                .live
                .as_ref()
                .is_some_and(|live| &live.request == request)
        }) else {
            return false;
        };
        let key = key.clone();
        let live = state.live.take().expect("the live item was just matched");
        let was_placed = live.placement.is_some();
        state.retiring.push(RetiringItem::from_live(
            live,
            cause,
            confirmation,
            at_unix_ms,
        ));
        self.journal_item(&key, request, was_placed);
        true
    }

    pub fn owe_for_joined(
        &mut self,
        key: &PurposeKey,
        joined: RequestIdentity,
        placement: Option<DebtPlacement>,
        cause: RetirementCause,
        at_unix_ms: u64,
    ) {
        let state = self.items.entry(key.clone()).or_default();
        if state.retiring.iter().any(|item| item.request == joined) {
            return;
        }
        let phase = if placement.is_some() {
            ItemPhase::Dispatched
        } else {
            ItemPhase::Preparing
        };
        state.retiring.push(RetiringItem {
            request: joined.clone(),
            phase,
            placement,
            cause,
            confirmation: Confirmation::Awaiting,
            retired_at_unix_ms: at_unix_ms,
        });
        self.journal_item(key, &joined, false);
    }

    pub fn is_live_holder(&self, key: &PurposeKey, request: &RequestIdentity) -> bool {
        self.items
            .get(key)
            .and_then(|state| state.live.as_ref())
            .is_some_and(|live| &live.request == request)
    }

    pub fn cadence_lane(&self, identity: &RequestIdentity) -> Option<(String, String)> {
        self.live_key_of(identity)
            .and_then(PurposeKey::main_cadence_lane)
            .map(|(check, platform)| (check.to_string(), platform.to_string()))
    }

    pub fn live_key_of(&self, request: &RequestIdentity) -> Option<&PurposeKey> {
        self.items.iter().find_map(|(key, state)| {
            state
                .live
                .as_ref()
                .filter(|live| &live.request == request)
                .map(|_| key)
        })
    }

    pub fn main_cadence_holders(&self) -> HashMap<RequestIdentity, PurposeKey> {
        self.items
            .iter()
            .filter(|(key, _)| key.main_cadence_lane().is_some())
            .filter_map(|(key, state)| {
                let live = state.live.as_ref()?;
                Some((live.request.clone(), key.clone()))
            })
            .collect()
    }

    pub fn pending_retirements(&self, key: &PurposeKey) -> usize {
        self.items
            .get(key)
            .map(|state| state.retiring.len())
            .unwrap_or(0)
    }

    pub fn debts_for(&self, key: &PurposeKey) -> Vec<PurposeDebtView> {
        let mut debts: Vec<_> = self
            .items
            .get(key)
            .map(|state| state.retiring.iter().map(|item| item.view(key)).collect())
            .unwrap_or_default();
        debts.sort_by_key(|debt| debt.retired_at_unix_ms);
        debts
    }

    pub fn debts(&self) -> Vec<PurposeDebtView> {
        let mut debts: Vec<_> = self
            .items
            .iter()
            .flat_map(|(key, state)| state.retiring.iter().map(move |item| item.view(key)))
            .collect();
        debts.sort_by(|left, right| {
            (&left.key, left.retired_at_unix_ms).cmp(&(&right.key, right.retired_at_unix_ms))
        });
        debts
    }

    pub fn dispatched(
        &mut self,
        request: &RequestIdentity,
        executor_id: &str,
        generation: u64,
        at_unix_ms: u64,
    ) -> bool {
        let placement = DebtPlacement {
            executor_id: executor_id.to_string(),
            generation,
            dispatched_at_unix_ms: at_unix_ms,
            awaiting_post_boot_account: false,
        };
        let mut touched = Vec::new();
        for (key, state) in &mut self.items {
            if let Some(live) = state.live.as_mut().filter(|live| &live.request == request) {
                live.phase = ItemPhase::Dispatched;
                live.placement = Some(placement.clone());
                touched.push(key.clone());
            }
            for item in state
                .retiring
                .iter_mut()
                .filter(|item| &item.request == request)
            {
                item.phase = ItemPhase::Dispatched;
                item.placement = Some(placement.clone());
                touched.push(key.clone());
            }
        }
        for key in &touched {
            self.journal_item(key, request, false);
        }
        !touched.is_empty()
    }

    pub fn end_unconfirmed(
        &mut self,
        request: &RequestIdentity,
        reason: UnconfirmedReason,
        at_unix_ms: u64,
    ) -> bool {
        let unconfirmed = Confirmation::Unconfirmed {
            since_unix_ms: at_unix_ms,
            reason,
        };
        let mut touched = Vec::new();
        for (key, state) in &mut self.items {
            if state
                .live
                .as_ref()
                .is_some_and(|live| &live.request == request)
            {
                let live = state.live.take().expect("the live item was just matched");
                let was_placed = live.placement.is_some();
                if was_placed {
                    state.retiring.push(RetiringItem::from_live(
                        live,
                        RetirementCause::Unanswered,
                        unconfirmed.clone(),
                        at_unix_ms,
                    ));
                }
                touched.push((key.clone(), was_placed));
                continue;
            }
            let mut was_placed = false;
            let mut matched = false;
            state.retiring.retain_mut(|item| {
                if &item.request != request {
                    return true;
                }
                matched = true;
                if item.placement.is_none() {
                    return false;
                }
                was_placed = true;
                item.confirmation = unconfirmed.clone();
                true
            });
            if matched {
                touched.push((key.clone(), was_placed));
            }
        }
        for (key, was_placed) in &touched {
            self.journal_item(key, request, *was_placed);
        }
        self.prune();
        !touched.is_empty()
    }

    pub fn finish(&mut self, request: &RequestIdentity) -> bool {
        if self.merge_queue_placement(request).is_some() {
            return self.end_unconfirmed(
                request,
                UnconfirmedReason::LeaderVanished,
                unix_time_ms(),
            );
        }
        self.finish_confirmed(request)
    }

    pub fn merge_queue_attempts(&self) -> HashSet<RequestIdentity> {
        self.items
            .iter()
            .filter(|(key, _)| key.as_str().starts_with(MERGE_QUEUE_LANE_PURPOSE_PREFIX))
            .flat_map(|(_, state)| {
                state
                    .live
                    .iter()
                    .map(|item| item.request.clone())
                    .chain(state.retiring.iter().map(|item| item.request.clone()))
            })
            .collect()
    }

    pub fn merge_queue_placement(&self, request: &RequestIdentity) -> Option<&DebtPlacement> {
        self.items
            .iter()
            .filter(|(key, _)| key.as_str().starts_with(MERGE_QUEUE_LANE_PURPOSE_PREFIX))
            .find_map(|(_, state)| {
                state
                    .live
                    .iter()
                    .map(|item| (&item.request, item.placement.as_ref()))
                    .chain(
                        state
                            .retiring
                            .iter()
                            .map(|item| (&item.request, item.placement.as_ref())),
                    )
                    .find_map(|(active, placement)| {
                        (active == request).then_some(placement).flatten()
                    })
            })
    }

    pub fn finish_confirmed(&mut self, request: &RequestIdentity) -> bool {
        let was_placed = self.placed(request);
        let mut cleared_keys = Vec::new();
        for (key, state) in &mut self.items {
            let mut cleared = false;
            if state
                .live
                .as_ref()
                .is_some_and(|live| &live.request == request)
            {
                state.live = None;
                cleared = true;
            }
            let before = state.retiring.len();
            state.retiring.retain(|item| &item.request != request);
            cleared |= state.retiring.len() != before;
            if cleared {
                cleared_keys.push(key.clone());
            }
        }
        if was_placed {
            for key in &cleared_keys {
                self.journal_removed(key, request);
            }
        }
        self.prune();
        !cleared_keys.is_empty()
    }

    pub fn settle_on_machine(
        &mut self,
        executor_id: &str,
        evidence: impl Fn(&RequestIdentity, &DebtPlacement) -> bool,
    ) -> Vec<PurposeDebtView> {
        let mut settled = Vec::new();
        for (key, state) in &mut self.items {
            state.retiring.retain(|item| {
                let covered = item.placement.as_ref().is_some_and(|placement| {
                    placement.executor_id == executor_id && evidence(&item.request, placement)
                });
                if covered {
                    settled.push(item.view(key));
                }
                !covered
            });
        }
        for debt in &settled {
            self.journal_removed(&debt.key, &debt.request);
        }
        self.prune();
        settled
    }

    pub fn post_boot_account(
        &mut self,
        executor_id: &str,
        generation: u64,
        lists: impl Fn(&RequestIdentity) -> bool,
    ) -> PostBootAccount {
        let mut account = PostBootAccount::default();
        let mut rebased = Vec::new();
        for (key, state) in &mut self.items {
            state.retiring.retain_mut(|item| {
                let Some(placement) = item.placement.as_mut().filter(|placement| {
                    placement.executor_id == executor_id && placement.awaiting_post_boot_account
                }) else {
                    return true;
                };
                if lists(&item.request) {
                    placement.awaiting_post_boot_account = false;
                    placement.generation = generation;
                    account.still_running.push(item.request.clone());
                    rebased.push((key.clone(), item.request.clone()));
                    true
                } else {
                    account.settled.push(item.view(key));
                    false
                }
            });
        }
        for debt in &account.settled {
            self.journal_removed(&debt.key, &debt.request);
        }
        for (key, request) in &rebased {
            self.journal_item(key, request, true);
        }
        self.prune();
        account
    }

    pub fn readopt(&mut self, key: &PurposeKey, request: &RequestIdentity) -> bool {
        let Some(state) = self.items.get_mut(key) else {
            return false;
        };
        if let Some(live) = &state.live {
            return &live.request == request;
        }
        let Some(index) = state
            .retiring
            .iter()
            .position(|item| &item.request == request)
        else {
            return false;
        };
        let item = state.retiring.remove(index);
        let mut placement = item.placement;
        if let Some(placement) = &mut placement {
            placement.awaiting_post_boot_account = false;
        }
        state.live = Some(LiveItem {
            request: item.request,
            phase: item.phase,
            armed_at_unix_ms: placement
                .as_ref()
                .map_or(item.retired_at_unix_ms, |p| p.dispatched_at_unix_ms),
            placement,
        });
        self.journal_item(key, request, true);
        true
    }

    pub fn authorize_overlap(
        &mut self,
        key: &PurposeKey,
        request: &RequestIdentity,
        executor_id: Option<&str>,
    ) -> Result<PurposeDebtView, String> {
        let outstanding = self.debts_for(key);
        let matches = |debt: &PurposeDebtView| {
            &debt.request == request
                && debt
                    .placement
                    .as_ref()
                    .map(|placement| placement.executor_id.as_str())
                    == executor_id
        };
        let Some(debt) = outstanding.iter().find(|debt| matches(debt)).cloned() else {
            let listed = if outstanding.is_empty() {
                "it owes none".to_string()
            } else {
                outstanding
                    .iter()
                    .map(|debt| {
                        format!(
                            "request {} attempt {} on {}",
                            debt.request.0,
                            debt.request.1,
                            debt.placement
                                .as_ref()
                                .map_or("no machine", |placement| placement.executor_id.as_str())
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ")
            };
            return Err(format!(
                "purpose {key} owes no debt for request {} attempt {} on {}; its outstanding debts: {listed}",
                request.0,
                request.1,
                executor_id.unwrap_or("no machine"),
            ));
        };
        if let Some(state) = self.items.get_mut(key) {
            state.retiring.retain(|item| &item.request != request);
        }
        if debt.placement.is_some() {
            self.journal_removed(key, request);
        }
        self.prune();
        Ok(debt)
    }

    pub fn reload(&mut self, rows: Vec<PurposeDebtRow>, boot_unix_ms: u64) -> Vec<PurposeDebtView> {
        let lost = self.lost_before_reload.take().unwrap_or_default();
        let mut settled = Vec::new();
        for row in rows {
            let key = row.key;
            if self.items.get(&key).is_some_and(|state| {
                state
                    .retiring
                    .iter()
                    .any(|item| item.request == row.request)
            }) {
                continue;
            }
            let item = RetiringItem {
                request: row.request,
                phase: row.phase,
                placement: Some(DebtPlacement {
                    awaiting_post_boot_account: true,
                    ..row.placement
                }),
                cause: match row.state {
                    DebtRowState::Live => RetirementCause::Reloaded,
                    DebtRowState::Retiring => row.cause.unwrap_or(RetirementCause::Reloaded),
                },
                confirmation: Confirmation::Unconfirmed {
                    since_unix_ms: boot_unix_ms,
                    reason: UnconfirmedReason::RunnerRestarted {
                        at_unix_ms: boot_unix_ms,
                    },
                },
                retired_at_unix_ms: row.retired_at_unix_ms.unwrap_or(boot_unix_ms),
            };
            if item
                .placement
                .as_ref()
                .is_some_and(|placement| lost.contains(&placement.executor_id))
                && !key.as_str().starts_with(MERGE_QUEUE_LANE_PURPOSE_PREFIX)
            {
                self.journal_removed(&key, &item.request);
                settled.push(item.view(&key));
                continue;
            }
            self.items.entry(key).or_default().retiring.push(item);
        }
        settled
    }

    #[cfg(test)]
    pub fn machines_awaiting_post_boot_account(&self) -> Vec<String> {
        let mut machines: Vec<String> = self
            .items
            .values()
            .flat_map(|state| state.retiring.iter())
            .filter_map(|item| item.placement.as_ref())
            .filter(|placement| placement.awaiting_post_boot_account)
            .map(|placement| placement.executor_id.clone())
            .collect();
        machines.sort();
        machines.dedup();
        machines
    }

    pub fn live(&self, key: &PurposeKey) -> Option<&RequestIdentity> {
        self.items
            .get(key)
            .and_then(|state| state.live.as_ref())
            .map(|item| &item.request)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.items.len()
    }
}

pub async fn load_rows(db: &LocalDb) -> Result<Vec<PurposeDebtRow>, String> {
    let rows = db
        .query_all(
            "SELECT purpose_key, request_id, attempt_id, state, phase, executor_id, generation,
                    dispatched_at, cause_json, confirmation_json, retired_at
               FROM purpose_debts",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.i64(6)?,
                    row.i64(7)?,
                    row.opt_text(8)?,
                    row.opt_text(9)?,
                    row.opt_i64(10)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("load purpose debts: {error}"))?;
    let mut parsed = Vec::with_capacity(rows.len());
    for (
        key,
        request_id,
        attempt_id,
        state,
        phase,
        executor_id,
        generation,
        dispatched_at,
        cause,
        confirmation,
        retired_at,
    ) in rows
    {
        // WHY: a row this build cannot fully parse still names a machine that may be running
        // something, so it reloads rather than being dropped.
        let state = if state == "live" {
            DebtRowState::Live
        } else {
            DebtRowState::Retiring
        };
        parsed.push(PurposeDebtRow {
            key: PurposeKey::from_persisted(key),
            request: (request_id, attempt_id),
            state,
            phase: ItemPhase::parse(&phase).unwrap_or(ItemPhase::Dispatched),
            placement: DebtPlacement {
                executor_id,
                generation: u64::try_from(generation).unwrap_or_default(),
                dispatched_at_unix_ms: u64::try_from(dispatched_at).unwrap_or_default(),
                awaiting_post_boot_account: false,
            },
            cause: cause.and_then(|cause| serde_json::from_str(&cause).ok()),
            confirmation: confirmation
                .and_then(|confirmation| serde_json::from_str(&confirmation).ok()),
            retired_at_unix_ms: retired_at.and_then(|at| u64::try_from(at).ok()),
        });
    }
    Ok(parsed)
}

pub async fn apply_changes(
    db: &LocalDb,
    changes: Vec<DebtChange>,
    now_unix_ms: u64,
) -> Result<(), String> {
    db.write(move |conn| {
        let changes = changes.clone();
        Box::pin(async move {
            for change in &changes {
                match change {
                    DebtChange::Upsert(row) => {
                        conn.execute(
                            "INSERT OR REPLACE INTO purpose_debts(
                                 purpose_key, request_id, attempt_id, state, phase, executor_id,
                                 generation, dispatched_at, cause_json, confirmation_json,
                                 retired_at, updated_at)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                            (
                                row.key.as_str(),
                                row.request.0.as_str(),
                                row.request.1.as_str(),
                                row.state.as_str(),
                                row.phase.as_str(),
                                row.placement.executor_id.as_str(),
                                row.placement.generation as i64,
                                row.placement.dispatched_at_unix_ms as i64,
                                row.cause
                                    .as_ref()
                                    .and_then(|cause| serde_json::to_string(cause).ok()),
                                row.confirmation.as_ref().and_then(|confirmation| {
                                    serde_json::to_string(confirmation).ok()
                                }),
                                row.retired_at_unix_ms.map(|at| at as i64),
                                now_unix_ms as i64,
                            ),
                        )
                        .await?;
                    }
                    DebtChange::Delete { key, request } => {
                        conn.execute(
                            "DELETE FROM purpose_debts
                              WHERE purpose_key = ?1 AND request_id = ?2 AND attempt_id = ?3",
                            (key.as_str(), request.0.as_str(), request.1.as_str()),
                        )
                        .await?;
                    }
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("purpose debt journal write failed: {error}"))
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub fn journaled() -> (PurposeRegistry, mpsc::UnboundedReceiver<DebtChange>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut registry = PurposeRegistry::default();
        registry.attach_journal(sender);
        (registry, receiver)
    }

    pub fn drain(receiver: &mut mpsc::UnboundedReceiver<DebtChange>) -> Vec<DebtChange> {
        let mut changes = Vec::new();
        while let Ok(change) = receiver.try_recv() {
            changes.push(change);
        }
        changes
    }

    pub fn rows_of(changes: Vec<DebtChange>) -> Vec<PurposeDebtRow> {
        let mut rows: Vec<PurposeDebtRow> = Vec::new();
        for change in changes {
            match change {
                DebtChange::Upsert(row) => {
                    rows.retain(|held| held.request != row.request);
                    rows.push(row);
                }
                DebtChange::Delete { request, .. } => rows.retain(|held| held.request != request),
            }
        }
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;

    fn request(id: &str) -> RequestIdentity {
        (id.to_string(), format!("{id}-attempt"))
    }

    #[test]
    fn replacement_reports_the_phase_the_displaced_item_had_reached() {
        for phase in [ItemPhase::Preparing, ItemPhase::Dispatched] {
            let mut registry = PurposeRegistry::default();
            let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
            registry.admit(key.clone(), request("old"), 10);
            if phase == ItemPhase::Dispatched {
                assert!(registry.dispatched(&request("old"), "machine", 1, 12));
            }

            assert_eq!(
                registry.admit(key, request("new"), 20),
                Admission::Replaced {
                    retire: request("old"),
                    phase,
                },
                "a {phase:?} item is displaced by the same transition as any other"
            );
        }
    }

    #[test]
    fn an_item_older_than_the_live_one_is_refused_rather_than_dispatched() {
        let mut registry = PurposeRegistry::default();
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        registry.admit(key.clone(), request("newer"), 50);

        assert_eq!(
            registry.admit(key.clone(), request("older"), 20),
            Admission::Superseded {
                holder: request("newer")
            }
        );
        assert_eq!(registry.live(&key), Some(&request("newer")));
    }

    #[test]
    fn a_tie_leaves_the_incumbent_in_place() {
        let mut registry = PurposeRegistry::default();
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        registry.admit(key.clone(), request("first"), 10);

        assert_eq!(
            registry.admit(key.clone(), request("second"), 10),
            Admission::Superseded {
                holder: request("first")
            }
        );
        assert_eq!(registry.live(&key), Some(&request("first")));
    }

    #[test]
    fn readmitting_the_live_item_is_not_a_replacement() {
        let mut registry = PurposeRegistry::default();
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        registry.admit(key.clone(), request("item"), 10);

        assert_eq!(
            registry.admit(key.clone(), request("item"), 30),
            Admission::Admitted
        );
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn a_displaced_item_finishing_late_clears_only_its_own_debt() {
        let mut registry = PurposeRegistry::default();
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        registry.admit(key.clone(), request("old"), 10);
        registry.admit(key.clone(), request("new"), 20);

        assert!(registry.finish(&request("old")));
        assert_eq!(registry.live(&key), Some(&request("new")));
        assert_eq!(registry.pending_retirements(&key), 0);

        assert!(registry.finish(&request("new")));
        assert_eq!(registry.len(), 0);
    }

    #[test]
    fn every_displaced_item_is_owed_its_own_death() {
        let mut registry = PurposeRegistry::default();
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");

        registry.admit(key.clone(), request("tip-x"), 10);
        registry.admit(key.clone(), request("tip-x1"), 20);
        registry.admit(key.clone(), request("tip-x2"), 30);
        assert_eq!(registry.pending_retirements(&key), 2);

        registry.finish(&request("tip-x1"));
        assert_eq!(registry.pending_retirements(&key), 1);
        registry.finish(&request("tip-x"));
        assert_eq!(registry.pending_retirements(&key), 0);
    }

    #[test]
    fn cancelling_the_live_item_leaves_the_question_owing_a_death() {
        let mut registry = PurposeRegistry::default();
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        registry.admit(key.clone(), request("item"), 10);

        assert!(registry.retire(&request("item"), 15));
        assert_eq!(registry.live(&key), None);
        assert_eq!(
            registry.pending_retirements(&key),
            1,
            "a cancelled item is stopping, not stopped"
        );

        registry.finish(&request("item"));
        assert_eq!(registry.pending_retirements(&key), 0);
        assert_eq!(registry.len(), 0, "the question is free only once it is");
    }

    #[test]
    fn a_finished_answer_does_not_free_a_question_that_still_owes_a_death() {
        let mut registry = PurposeRegistry::default();
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        registry.admit(key.clone(), request("old"), 10);
        registry.admit(key.clone(), request("new"), 20);

        registry.finish(&request("new"));
        assert_eq!(registry.live(&key), None);
        assert_eq!(registry.pending_retirements(&key), 1);
        assert_eq!(registry.len(), 1);

        registry.finish(&request("old"));
        assert_eq!(registry.len(), 0);
    }

    #[test]
    fn questions_about_different_projects_are_different_questions() {
        let mut registry = PurposeRegistry::default();
        registry.admit(
            PurposeKey::main_cadence("one", "rust-tests", "linux"),
            request("a"),
            10,
        );
        assert_eq!(
            registry.admit(
                PurposeKey::main_cadence("two", "rust-tests", "linux"),
                request("b"),
                10,
            ),
            Admission::Admitted
        );
        assert_eq!(registry.len(), 2);
    }

    fn key() -> PurposeKey {
        PurposeKey::main_cadence("project", "rust-tests", "linux")
    }

    #[test]
    fn a_debt_records_its_phase_its_machine_and_what_displaced_it() {
        let mut registry = PurposeRegistry::default();
        registry.admit(key(), request("old"), 10);
        registry.dispatched(&request("old"), "machine-a", 3, 11);
        registry.admit(key(), request("new"), 20);

        let debts = registry.debts_for(&key());
        assert_eq!(debts.len(), 1);
        let debt = &debts[0];
        assert_eq!(debt.phase, ItemPhase::Dispatched);
        let placement = debt.placement.as_ref().expect("the debt names its machine");
        assert_eq!(placement.executor_id, "machine-a");
        assert_eq!(placement.generation, 3);
        assert_eq!(
            debt.cause,
            RetirementCause::Displaced { by: request("new") }
        );
        assert_eq!(debt.confirmation, Confirmation::Awaiting);

        registry.admit(key(), request("newer"), 30);
        registry.retire(&request("newer"), 31);
        let retracted = registry
            .debts_for(&key())
            .into_iter()
            .find(|debt| debt.request == request("newer"))
            .unwrap();
        assert_eq!(retracted.phase, ItemPhase::Preparing);
        assert_eq!(retracted.placement, None);
        assert_eq!(retracted.cause, RetirementCause::Retracted);
    }

    #[test]
    fn a_grant_to_an_already_retired_item_is_recorded_on_its_debt() {
        let mut registry = PurposeRegistry::default();
        registry.admit(key(), request("old"), 10);
        registry.admit(key(), request("new"), 20);
        assert!(registry.dispatched(&request("old"), "machine-a", 1, 21));
        assert_eq!(
            registry.debts_for(&key())[0]
                .placement
                .as_ref()
                .map(|placement| placement.executor_id.as_str()),
            Some("machine-a")
        );
    }

    #[test]
    fn ending_unconfirmed_clears_an_unplaced_item_and_keeps_a_placed_one() {
        let mut registry = PurposeRegistry::default();
        registry.admit(key(), request("old"), 10);
        registry.admit(key(), request("new"), 20);
        assert!(registry.end_unconfirmed(&request("old"), UnconfirmedReason::LeaderVanished, 25));
        assert_eq!(
            registry.pending_retirements(&key()),
            0,
            "nothing was running for an item that never reached a machine"
        );

        registry.dispatched(&request("new"), "machine-a", 2, 26);
        registry.admit(key(), request("newest"), 30);
        registry.end_unconfirmed(
            &request("new"),
            UnconfirmedReason::GrantAbandoned {
                detail: "silent".into(),
            },
            31,
        );
        let debts = registry.debts_for(&key());
        assert_eq!(debts.len(), 1);
        assert_eq!(
            debts[0].confirmation,
            Confirmation::Unconfirmed {
                since_unix_ms: 31,
                reason: UnconfirmedReason::GrantAbandoned {
                    detail: "silent".into()
                },
            }
        );
    }

    #[test]
    fn an_abandoned_live_answer_becomes_a_debt() {
        let mut registry = PurposeRegistry::default();
        registry.admit(key(), request("only"), 10);
        registry.dispatched(&request("only"), "machine-a", 1, 11);
        registry.end_unconfirmed(&request("only"), UnconfirmedReason::LeaderVanished, 20);

        assert_eq!(registry.live(&key()), None);
        let debts = registry.debts_for(&key());
        assert_eq!(debts.len(), 1);
        assert_eq!(debts[0].cause, RetirementCause::Unanswered);
        assert_eq!(
            registry.admit(key(), request("next"), 30),
            Admission::Admitted
        );
        assert_eq!(registry.pending_retirements(&key()), 1);
    }

    #[test]
    fn machine_evidence_settles_only_that_machines_debts() {
        let mut registry = PurposeRegistry::default();
        let other = PurposeKey::main_cadence("project", "rust-tests", "macos");
        registry.admit(key(), request("a"), 10);
        registry.dispatched(&request("a"), "machine-a", 1, 11);
        registry.admit(key(), request("a2"), 20);
        registry.admit(other.clone(), request("b"), 10);
        registry.dispatched(&request("b"), "machine-b", 1, 11);
        registry.admit(other.clone(), request("b2"), 20);
        registry.admit(key(), request("a3"), 30);

        let settled = registry.settle_on_machine("machine-a", |_, _| true);
        assert_eq!(settled.len(), 1);
        assert_eq!(settled[0].request, request("a"));
        assert_eq!(
            registry.pending_retirements(&key()),
            1,
            "the never-placed debt is not this machine's to settle"
        );
        assert_eq!(registry.pending_retirements(&other), 1);
    }

    #[test]
    fn authorizing_an_overlap_requires_the_exact_item_and_machine() {
        let mut registry = PurposeRegistry::default();
        registry.admit(key(), request("old"), 10);
        registry.dispatched(&request("old"), "machine-a", 1, 11);
        registry.admit(key(), request("new"), 20);

        registry
            .authorize_overlap(&key(), &request("old"), Some("machine-b"))
            .unwrap_err();
        assert!(registry
            .authorize_overlap(&key(), &request("other"), Some("machine-a"))
            .is_err());
        assert!(registry
            .authorize_overlap(&key(), &request("old"), None)
            .is_err());
        assert_eq!(registry.pending_retirements(&key()), 1);

        let settled = registry
            .authorize_overlap(&key(), &request("old"), Some("machine-a"))
            .unwrap();
        assert_eq!(settled.request, request("old"));
        assert_eq!(registry.pending_retirements(&key()), 0);
    }

    #[test]
    fn the_journal_follows_placed_items_from_the_grant_to_settlement() {
        let (mut registry, mut journal) = journaled();
        registry.admit(key(), request("unplaced"), 5);
        registry.finish(&request("unplaced"));
        assert_eq!(drain(&mut journal), Vec::new());

        registry.admit(key(), request("old"), 10);
        assert_eq!(drain(&mut journal), Vec::new());
        registry.dispatched(&request("old"), "machine-a", 1, 11);
        let changes = drain(&mut journal);
        assert!(
            matches!(&changes[..], [DebtChange::Upsert(row)] if row.state == DebtRowState::Live),
            "{changes:?}"
        );
        registry.admit(key(), request("new"), 20);
        let changes = drain(&mut journal);
        assert!(
            matches!(&changes[..], [DebtChange::Upsert(row)]
                if row.state == DebtRowState::Retiring
                    && row.cause == Some(RetirementCause::Displaced { by: request("new") })),
            "{changes:?}"
        );
        registry.finish(&request("old"));
        assert_eq!(
            drain(&mut journal),
            vec![DebtChange::Delete {
                key: key(),
                request: request("old")
            }]
        );

        for settle in 0..3 {
            let item = request(&format!("settled-{settle}"));
            registry.admit(key(), item.clone(), 100 + settle);
            registry.dispatched(&item, "machine-a", 1, 100 + settle);
            registry.end_unconfirmed(&item, UnconfirmedReason::LeaderVanished, 100 + settle);
            drain(&mut journal);
            match settle {
                0 => {
                    registry.settle_on_machine("machine-a", |_, _| true);
                }
                1 => {
                    registry
                        .authorize_overlap(&key(), &item, Some("machine-a"))
                        .unwrap();
                }
                _ => {
                    registry.finish(&item);
                }
            }
            assert_eq!(
                drain(&mut journal),
                vec![DebtChange::Delete {
                    key: key(),
                    request: item
                }]
            );
        }
        registry.finish(&request("new"));
        assert_eq!(drain(&mut journal), Vec::new());
    }

    #[test]
    fn a_restart_reloads_a_dispatched_debt_that_only_the_machine_can_settle() {
        let (mut before, mut journal) = journaled();
        before.admit(key(), request("gone"), 10);
        before.dispatched(&request("gone"), "machine-a", 7, 11);
        before.admit(key(), request("running"), 20);
        before.dispatched(&request("running"), "machine-a", 7, 21);
        let rows = rows_of(drain(&mut journal));
        drop(before);
        assert_eq!(rows.len(), 2);

        let mut after = PurposeRegistry::default();
        after.reload(rows, 1_000);
        let debts = after.debts_for(&key());
        assert_eq!(debts.len(), 2);
        for debt in &debts {
            assert_eq!(
                debt.confirmation,
                Confirmation::Unconfirmed {
                    since_unix_ms: 1_000,
                    reason: UnconfirmedReason::RunnerRestarted { at_unix_ms: 1_000 },
                }
            );
            assert_eq!(
                debt.placement.as_ref().unwrap().executor_id,
                "machine-a",
                "a reloaded debt still names its machine"
            );
        }
        assert_eq!(
            debts
                .iter()
                .find(|debt| debt.request == request("running"))
                .unwrap()
                .cause,
            RetirementCause::Reloaded
        );
        assert_eq!(
            after.admit(key(), request("successor"), 2_000),
            Admission::Admitted
        );
        assert_eq!(
            after.pending_retirements(&key()),
            2,
            "the question is still owed"
        );
        assert_eq!(
            after.machines_awaiting_post_boot_account(),
            vec!["machine-a".to_string()]
        );

        let account = after.post_boot_account("machine-a", 1, |item| item == &request("running"));
        assert_eq!(account.settled.len(), 1);
        assert_eq!(account.settled[0].request, request("gone"));
        assert_eq!(account.still_running, vec![request("running")]);
        assert_eq!(after.pending_retirements(&key()), 1);
        assert!(after.machines_awaiting_post_boot_account().is_empty());

        let settled = after.settle_on_machine("machine-a", |item, placement| {
            item == &request("running") && placement.generation == 1
        });
        assert_eq!(settled.len(), 1);
        assert_eq!(after.pending_retirements(&key()), 0);
    }

    #[test]
    fn readoption_restores_the_exact_holder_and_journals_it_live() {
        let (mut before, mut journal) = journaled();
        before.admit(key(), request("survivor"), 10);
        before.dispatched(&request("survivor"), "machine-a", 7, 11);
        let rows = rows_of(drain(&mut journal));
        let (mut after, mut journal) = journaled();
        after.reload(rows, 100);
        after.post_boot_account("machine-a", 1, |_| true);
        assert!(after.readopt(&key(), &request("survivor")));
        assert!(after.is_live_holder(&key(), &request("survivor")));
        assert_eq!(after.pending_retirements(&key()), 0);
        assert!(after.machines_awaiting_post_boot_account().is_empty());
        let rows = rows_of(drain(&mut journal));
        assert!(rows
            .iter()
            .any(|row| matches!(row.state, DebtRowState::Live)
                && row.request == request("survivor")
                && row.placement.generation == 1
                && !row.placement.awaiting_post_boot_account));
        assert!(
            after.readopt(&key(), &request("survivor")),
            "binding is idempotent"
        );
    }

    #[test]
    fn readoption_does_not_displace_another_live_holder() {
        let mut registry = PurposeRegistry::default();
        registry.admit(key(), request("old"), 10);
        registry.dispatched(&request("old"), "machine", 1, 11);
        registry.admit(key(), request("new"), 20);
        assert!(!registry.readopt(&key(), &request("old")));
        assert!(registry.is_live_holder(&key(), &request("new")));
        assert_eq!(registry.pending_retirements(&key()), 1);
        assert!(!registry.readopt(&key(), &request("unknown")));
    }

    #[test]
    fn a_machine_lost_during_the_reload_settles_the_rows_that_name_it() {
        let (mut registry, mut journal) = journaled();
        registry.expect_reload();
        assert!(registry.machine_lost("machine-a").is_empty());
        let row = |id: &str, machine: &str| PurposeDebtRow {
            key: key(),
            request: request(id),
            state: DebtRowState::Live,
            phase: ItemPhase::Dispatched,
            placement: DebtPlacement {
                executor_id: machine.into(),
                generation: 3,
                dispatched_at_unix_ms: 5,
                awaiting_post_boot_account: false,
            },
            cause: None,
            confirmation: None,
            retired_at_unix_ms: None,
        };

        let settled = registry.reload(
            vec![row("gone", "machine-a"), row("owed", "machine-b")],
            1_000,
        );

        assert_eq!(settled.len(), 1);
        assert_eq!(settled[0].request, request("gone"));
        let debts = registry.debts_for(&key());
        assert_eq!(debts.len(), 1);
        assert_eq!(debts[0].request, request("owed"));
        assert!(drain(&mut journal).iter().any(|change| matches!(
            change,
            DebtChange::Delete { request: deleted, .. } if *deleted == request("gone")
        )));
        registry.machine_lost("machine-c");
        assert!(registry.lost_before_reload.is_none());
    }

    #[tokio::test]
    async fn the_journal_round_trips_through_the_database() {
        let db = cairn_core_base::storage::migrated_test_db("purpose_debt_journal.db").await;
        let (mut registry, mut journal) = journaled();
        registry.admit(key(), request("settled"), 10);
        registry.dispatched(&request("settled"), "machine-a", 1, 11);
        registry.admit(key(), request("owed"), 20);
        registry.dispatched(&request("owed"), "machine-b", 4, 21);
        registry.admit(key(), request("live"), 30);
        registry.finish(&request("settled"));
        registry.end_unconfirmed(
            &request("owed"),
            UnconfirmedReason::GrantAbandoned {
                detail: "silent".into(),
            },
            32,
        );
        apply_changes(&db, drain(&mut journal), 40).await.unwrap();

        let rows = load_rows(&db).await.unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        let row = &rows[0];
        assert_eq!(row.request, request("owed"));
        assert_eq!(row.state, DebtRowState::Retiring);
        assert_eq!(row.phase, ItemPhase::Dispatched);
        assert_eq!(row.placement.executor_id, "machine-b");
        assert_eq!(row.placement.generation, 4);
        assert_eq!(
            row.cause,
            Some(RetirementCause::Displaced {
                by: request("live")
            })
        );
        assert_eq!(
            row.confirmation,
            Some(Confirmation::Unconfirmed {
                since_unix_ms: 32,
                reason: UnconfirmedReason::GrantAbandoned {
                    detail: "silent".into()
                },
            })
        );

        let mut reloaded = PurposeRegistry::default();
        reloaded.reload(rows, 1_000);
        assert_eq!(reloaded.pending_retirements(&key()), 1);
    }

    #[test]
    fn a_purpose_key_names_the_question_and_not_the_answer() {
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        assert_eq!(key.main_cadence_lane(), Some(("rust-tests", "linux")));
        assert_eq!(
            PurposeKey::main_cadence("a:b", "rust-tests", "macos").main_cadence_lane(),
            Some(("rust-tests", "macos"))
        );
        assert_eq!(
            PurposeKey::from_persisted("other:x".into()).main_cadence_lane(),
            None
        );
    }

    #[test]
    fn main_cadence_holders_are_the_live_items_only() {
        let mut registry = PurposeRegistry::default();
        let rust = PurposeKey::main_cadence("p", "rust-tests", "linux");
        let lint = PurposeKey::main_cadence("p", "lint", "linux");
        registry.admit(rust.clone(), request("old"), 1);
        registry.admit(lint.clone(), request("lint"), 1);
        assert!(matches!(
            registry.admit(rust.clone(), request("new"), 2),
            Admission::Replaced { .. }
        ));
        let holders = registry.main_cadence_holders();
        assert_eq!(holders.len(), 2, "{holders:?}");
        assert_eq!(holders.get(&request("new")), Some(&rust));
        assert_eq!(holders.get(&request("lint")), Some(&lint));
        assert!(!holders.contains_key(&request("old")));
    }
}

#[cfg(test)]
mod input_contract_tests {
    use super::*;
    #[test]
    fn only_the_live_main_cadence_holder_supplies_restart_inputs() {
        let mut purposes = PurposeRegistry::default();
        let main = ("main".to_string(), "attempt".to_string());
        let review = ("review".to_string(), "attempt".to_string());
        assert_eq!(purposes.cadence_lane(&review), None);
        let key = PurposeKey::main_cadence("p", "rust-tests", "linux");
        purposes.admit(key.clone(), main.clone(), 0);
        assert_eq!(
            purposes.cadence_lane(&main),
            Some(("rust-tests".into(), "linux".into()))
        );
        assert_eq!(purposes.cadence_lane(&review), None);
        purposes.admit(key, review.clone(), 1);
        assert_eq!(
            purposes.cadence_lane(&main),
            None,
            "a displaced holder is not a live cadence input"
        );
    }
}

#[derive(Clone)]
pub struct PurposeDebtsLoaded(pub Arc<tokio::sync::watch::Sender<bool>>);

pub type PurposeJoiners = HashMap<RequestIdentity, (PurposeKey, Vec<RequestIdentity>)>;

impl Default for PurposeDebtsLoaded {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(true).0))
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub async fn await_purpose_debts_loaded(&self) {
        let mut loaded = self.purpose_debts_loaded.0.subscribe();
        let _ = loaded.wait_for(|loaded| *loaded).await;
    }

    pub fn purpose_debt_journal_error(&self) -> Option<String> {
        self.purpose_debt_journal_error.lock().unwrap().clone()
    }

    pub async fn purpose_debt_cleared(&self, key: &PurposeKey) {
        loop {
            let quiesced = self.purpose_quiesced.notified();
            if self.purposes.lock().unwrap().pending_retirements(key) == 0 {
                return;
            }
            quiesced.await;
        }
    }

    pub fn runner_stopping_since(&self) -> Option<u64> {
        self.runner_stop.at()
    }

    pub fn purpose_owes(&self, key: &PurposeKey) -> bool {
        self.purposes.lock().unwrap().pending_retirements(key) > 0
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn admit_purpose_for_test(
        &self,
        key: &PurposeKey,
        request: &RequestIdentity,
        armed_at_unix_ms: u64,
    ) {
        self.purposes
            .lock()
            .unwrap()
            .admit(key.clone(), request.clone(), armed_at_unix_ms);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn reload_purpose_debts_for_test(&self, rows: Vec<PurposeDebtRow>, boot_unix_ms: u64) {
        self.purposes.lock().unwrap().reload(rows, boot_unix_ms);
    }

    pub fn purpose_debts(&self) -> Vec<PurposeDebtView> {
        self.purposes.lock().unwrap().debts()
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn start_purpose_debt_journal<F>(
        &self,
        db: std::sync::Arc<LocalDb>,
        preload: impl FnOnce(std::sync::Arc<LocalDb>) -> F,
    ) where
        F: std::future::Future<Output = Vec<PurposeDebtRow>> + Send + 'static,
    {
        let (sender, mut changes) = mpsc::unbounded_channel();
        self.purposes.lock().unwrap().attach_journal(sender);
        self.purpose_debts_loaded.0.send_replace(false);
        self.purposes.lock().unwrap().expect_reload();
        let boot_unix_ms = unix_time_ms();
        let preload = preload(db.clone());
        // WHY: weak, because the registry owns the journal's sender, and a strong handle would
        // keep the channel and the database open for the life of the process.
        let registry = std::sync::Arc::downgrade(&self.purposes);
        let errors = std::sync::Arc::downgrade(&self.purpose_debt_journal_error);
        let loaded = self.purpose_debts_loaded.clone();
        let failed_loaded = loaded.clone();
        let failed_errors = errors.clone();
        cairn_common::task::spawn_onto(
            tokio::runtime::Handle::try_current().ok().as_ref(),
            async move {
                let adopted = preload.await;
                match load_rows(&db).await {
                    Ok(mut rows) => {
                        rows.extend(adopted);
                        if !rows.is_empty() {
                            log::warn!(
                                "reloaded {} purpose debt(s) a previous runner process left on machines; each blocks its question until that machine accounts for it",
                                rows.len()
                            );
                        }
                        if let Some(registry) = registry.upgrade() {
                            let settled = registry.lock().unwrap().reload(rows, boot_unix_ms);
                            for debt in settled {
                                log::info!(
                                    "purpose {} debt for request {} attempt {} settled as it reloaded: its machine was lost while the journal was being read",
                                    debt.key,
                                    debt.request.0,
                                    debt.request.1,
                                );
                            }
                        }
                    }
                    Err(error) => {
                        log::error!("{error}");
                        if let Some(registry) = registry.upgrade() {
                            registry.lock().unwrap().reload(adopted, boot_unix_ms);
                        }
                        if let Some(errors) = errors.upgrade() {
                            *errors.lock().unwrap() = Some(error);
                        }
                    }
                }
                loaded.0.send_replace(true);
                while let Some(first) = changes.recv().await {
                    let mut batch = vec![first];
                    while let Ok(next) = changes.try_recv() {
                        batch.push(next);
                    }
                    if let Err(error) = apply_changes(&db, batch, unix_time_ms()).await {
                        log::warn!("{error}");
                        if let Some(errors) = errors.upgrade() {
                            *errors.lock().unwrap() = Some(error);
                        }
                    }
                }
            },
            move || {
                failed_loaded.0.send_replace(true);
                let error =
                    "purpose debt journal could not start; debts stay in memory only".to_string();
                log::error!("{error}");
                if let Some(errors) = failed_errors.upgrade() {
                    *errors.lock().unwrap() = Some(error);
                }
            },
        );
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn confirm_merge_queue_attempt(
        &self,
        request: &RequestIdentity,
        executor_id: Option<&str>,
    ) {
        let mut registry = self.purposes.lock().unwrap();
        if registry
            .merge_queue_placement(request)
            .is_some_and(|placement| {
                executor_id.is_none_or(|executor_id| executor_id == placement.executor_id)
            })
        {
            registry.finish_confirmed(request);
            self.purpose_quiesced.notify_waiters();
        }
    }
}

const RETIREMENT_CONFIRMATION_BUDGET: std::time::Duration = std::time::Duration::from_secs(120);

// WHY: the main cadence recognises a purpose hold by this text.
pub const PURPOSE_OWES_DEATH: &str = "still owes a confirmed death";

pub enum PurposeGate {
    Clear,
    Displaced,
    Owed { outstanding: Vec<PurposeDebtView> },
}

pub struct PurposeAdmissionGuard<H: Send + 'static> {
    pub pool: Fleet<H>,
    pub item: RequestIdentity,
    pub armed: bool,
}

impl<H: Send + 'static> Drop for PurposeAdmissionGuard<H> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if !std::thread::panicking() {
            self.pool.withdraw_joiner_check_consumers(&self.item);
        }
        lock_through_poison(&self.pool.purpose_joiners).remove(&self.item);
        lock_through_poison(&self.pool.cancelled_leaders).remove(&self.item);
        if lock_through_poison(&self.pool.purposes).finish(&self.item) {
            self.pool.purpose_quiesced.notify_waiters();
        }
    }
}

pub struct RegenerationOwner {
    purposes: Arc<std::sync::Mutex<PurposeRegistry>>,
    owner: String,
}

impl Drop for RegenerationOwner {
    fn drop(&mut self) {
        lock_through_poison(&self.purposes).remove_regeneration_owner(&self.owner);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockedQuestion {
    pub question: String,
    pub request_id: String,
    pub attempt_id: String,
    pub phase: String,
    pub executor_id: Option<String>,
    pub machine: Option<String>,
    pub placement: String,
    pub retired_at_unix_ms: u64,
    pub retired_ago: String,
    pub cause: String,
    pub confirmation: String,
    pub unconfirmed: bool,
    pub settles_when: String,
}

pub fn default_wait_horizon_unix_ms(config: &FleetConfig) -> u64 {
    unix_time_ms().saturating_add(config.capacity_wait_horizon_ms())
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub(crate) fn has_live_purpose_alias(
        &self,
        purpose: &PurposeKey,
        physical: &RequestIdentity,
    ) -> bool {
        let alias_interests: Vec<_> = self
            .purpose_joiners
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (key, _))| key == purpose)
            .map(|(alias, (_, subscribers))| (alias.clone(), subscribers.clone()))
            .collect();
        for (alias, subscribers) in alias_interests {
            let shares = {
                let registry = self.in_flight.lock().unwrap();
                subscribers.iter().any(|subscriber| {
                    registry
                        .subscriber_keys
                        .get(subscriber)
                        .is_some_and(|shared| &shared.leader == physical)
                })
            };
            if shares
                && self
                    .purposes
                    .lock()
                    .unwrap()
                    .is_live_holder(purpose, &alias)
            {
                return true;
            }
        }
        false
    }

    fn withdraw_joiner_check_consumers(self: &Arc<Self>, request: &RequestIdentity) {
        let joining = self.purpose_joiners.lock().unwrap().get(request).cloned();
        if let Some((key, subscribers)) = joining {
            let physical: HashSet<_> = {
                let registry = self.in_flight.lock().unwrap();
                subscribers
                    .iter()
                    .filter_map(|subscriber| {
                        registry
                            .subscriber_keys
                            .get(subscriber)
                            .map(|shared| shared.leader.clone())
                    })
                    .collect()
            };
            for physical in physical {
                self.withdraw_check_purpose(&key, &physical);
            }
        }
    }
    pub fn hold_regeneration_owner(&self, owner: &str) -> RegenerationOwner {
        assert!(is_regeneration_owner(owner));
        assert!(self.purposes.lock().unwrap().add_regeneration_owner(owner));
        RegenerationOwner {
            purposes: self.purposes.clone(),
            owner: owner.to_owned(),
        }
    }

    pub async fn orphaned_regeneration_drained(
        self: &Arc<Self>,
        owner: &str,
    ) -> Result<bool, String> {
        self.await_restart_adoptions_loaded().await;
        let (active, warnings) = self
            .purposes
            .lock()
            .unwrap()
            .regeneration_warnings(owner, unix_time_ms());
        for debt in warnings {
            log::warn!(
                "regeneration pin {owner} still holds request {} attempt {} {} until executor settlement",
                debt.request.0,
                debt.request.1,
                self.purpose_debt_machine(&debt)
            );
        }
        if active {
            return Ok(false);
        }
        self.cancel_and_check_merge_queue_lane(owner)
    }

    pub fn cancel_and_check_merge_queue_lane(
        self: &Arc<Self>,
        lane_id: &str,
    ) -> Result<bool, String> {
        if let Some(error) = self.purpose_debt_journal_error() {
            return Err(error);
        }
        let key = merge_queue_lane_purpose(lane_id);
        let (live, debts) = {
            let registry = self.purposes.lock().unwrap();
            let live = registry.live(&key).cloned();
            (live, registry.debts_for(&key))
        };
        if let Some(request) = &live {
            self.retire_item(request, CancelCause::OperatorRetracted);
        }
        for debt in &debts {
            let Some(placement) = &debt.placement else {
                continue;
            };
            if let Some(generation) = self.link_generation(&placement.executor_id) {
                let _ = self.send_to(
                    &placement.executor_id,
                    generation,
                    ExecutorMessage::Cancel {
                        request_id: debt.request.0.clone(),
                        attempt_id: debt.request.1.clone(),
                    },
                );
            }
        }
        Ok(live.is_none() && debts.is_empty())
    }
    pub async fn await_purpose_quiescent(
        &self,
        key: &PurposeKey,
        me: &RequestIdentity,
    ) -> PurposeGate {
        let deadline = tokio::time::Instant::now() + RETIREMENT_CONFIRMATION_BUDGET;
        loop {
            // WHY: created before the registry read, because a `Notified` hears every later
            // `notify_waiters` without being polled; a debt cleared in between still wakes it.
            let quiesced = self.purpose_quiesced.notified();
            {
                let mut registry = self.purposes.lock().unwrap();
                // WHY: an item displaced while waiting here is itself in the debt set, and has
                // not been coalesced, placed or submitted, so it settles now instead of waiting
                // on a death nothing will produce.
                if !registry.is_live_holder(key, me) {
                    registry.finish(me);
                    drop(registry);
                    self.purpose_quiesced.notify_waiters();
                    return PurposeGate::Displaced;
                }
                if registry.pending_retirements(key) == 0 {
                    return PurposeGate::Clear;
                }
            }
            if tokio::time::timeout_at(deadline, quiesced).await.is_err() {
                let outstanding = self.purposes.lock().unwrap().debts_for(key);
                if outstanding.is_empty() {
                    continue;
                }
                return PurposeGate::Owed { outstanding };
            }
        }
    }

    pub fn retire_item(self: &Arc<Self>, request: &RequestIdentity, cause: CancelCause) {
        let keys: Vec<_> = self
            .purposes
            .lock()
            .unwrap()
            .debts()
            .into_iter()
            .filter(|debt| &debt.request == request)
            .map(|debt| debt.key)
            .collect();
        for key in keys {
            self.withdraw_check_purpose(&key, request);
        }
        self.cancelled_leaders
            .lock()
            .unwrap()
            .insert(request.clone());
        self.cancel_causes
            .lock()
            .unwrap()
            .record(request.clone(), cause.clone());
        self.retirements.notify_waiters();
        self.detach_purpose_joiner(request, cause);
        if let Some((executor_id, generation)) = self.queue.binding_of(request) {
            let _ = self.send_to(
                &executor_id,
                generation,
                ExecutorMessage::Cancel {
                    request_id: request.0.clone(),
                    attempt_id: request.1.clone(),
                },
            );
        }
    }

    pub fn detach_purpose_joiner(self: &Arc<Self>, request: &RequestIdentity, cause: CancelCause) {
        self.withdraw_joiner_check_consumers(request);
        let Some((key, subscribers)) = self.purpose_joiners.lock().unwrap().remove(request) else {
            return;
        };
        let retirement = self
            .purposes
            .lock()
            .unwrap()
            .debts_for(&key)
            .into_iter()
            .find(|debt| &debt.request == request)
            .map(|debt| debt.cause)
            .unwrap_or(RetirementCause::Retracted);
        for subscriber in subscribers {
            if let Detachment::Retired { leader: joined } =
                self.detach_coalesced_subscriber(&subscriber, Some(cause.clone()))
            {
                let placement =
                    self.queue
                        .claimed_binding_of(&joined)
                        .map(|(executor_id, generation)| DebtPlacement {
                            executor_id,
                            generation,
                            dispatched_at_unix_ms: unix_time_ms(),
                            awaiting_post_boot_account: false,
                        });
                self.purposes.lock().unwrap().owe_for_joined(
                    &key,
                    joined,
                    placement,
                    retirement.clone(),
                    unix_time_ms(),
                );
            }
        }
    }

    pub fn settle_leader_purpose(&self, leader: &RequestIdentity, abandoned_grant: Option<String>) {
        let changed = {
            let mut registry = self.purposes.lock().unwrap();
            match abandoned_grant {
                Some(detail) => registry.end_unconfirmed(
                    leader,
                    UnconfirmedReason::GrantAbandoned { detail },
                    unix_time_ms(),
                ),
                None => registry.finish(leader),
            }
        };
        if changed {
            self.purpose_quiesced.notify_waiters();
        }
    }

    fn purpose_debt_settles_when(&self, debt: &PurposeDebtView) -> String {
        let Some(placement) = &debt.placement else {
            return "this runner ends its own attempt, which it does as soon as the retirement reaches it".to_string();
        };
        let machine = self.executor_name_for_text(&placement.executor_id);
        let escape = "or an operator authorizes the overlap with authorize_overlap from the app";
        if let Some(claim) = self
            .check_claim(&debt.request)
            .filter(|_| self.adoption_owner(&debt.request).is_some())
        {
            return format!(
                "awaiting adoption on {} since {}; the lane re-arms when the machine reports or is removed; the operator may authorize the overlap with authorize_overlap",
                claim.machine,
                stamp(claim.granted_at_ms as u64)
            );
        }
        if placement.awaiting_post_boot_account {
            return format!(
                "{machine} next reports without it or reports it ended, or {machine} is removed; {escape}"
            );
        }
        let own = match debt.confirmation {
            Confirmation::Awaiting => "its own terminal outcome arrives, ",
            Confirmation::Unconfirmed { .. } => "",
        };
        format!(
            "{own}{machine} reports it ended or its next connection does not list it, or {machine} is removed or its process recycled; {escape}"
        )
    }

    // WHY: `checks_main::hold_debts` keys an unchanged hold on the opening `request {id}
    // attempt {id},`.
    pub fn describe_purpose_debt(&self, debt: &PurposeDebtView, now_unix_ms: u64) -> String {
        format!(
            "request {} attempt {}, retired {} ago {}, {}; {}; {}; settles when {}",
            debt.request.0,
            debt.request.1,
            compact_duration(now_unix_ms.saturating_sub(debt.retired_at_unix_ms)),
            debt.phase.describe_retirement(),
            self.purpose_debt_machine(debt),
            debt.cause.describe(),
            debt.confirmation.describe(),
            self.purpose_debt_settles_when(debt),
        )
    }

    pub fn purpose_refusal_diagnostic(
        &self,
        key: &PurposeKey,
        outstanding: &[PurposeDebtView],
    ) -> String {
        let now = unix_time_ms();
        let owed = outstanding
            .iter()
            .map(|debt| self.describe_purpose_debt(debt, now))
            .collect::<Vec<_>>()
            .join(" | ");
        format!(
            "purpose {key} {PURPOSE_OWES_DEATH} after {}s; refusing to dispatch a second answer to one question. Outstanding: {owed}",
            RETIREMENT_CONFIRMATION_BUDGET.as_secs()
        )
    }

    pub fn blocked_questions(
        &self,
        executor_id: Option<&str>,
        now_unix_ms: u64,
    ) -> Vec<BlockedQuestion> {
        self.purpose_debts()
            .into_iter()
            .filter(|debt| {
                executor_id.is_none_or(|executor_id| {
                    debt.placement
                        .as_ref()
                        .is_some_and(|placement| placement.executor_id == executor_id)
                })
            })
            .map(|debt| BlockedQuestion {
                question: debt.key.to_string(),
                request_id: debt.request.0.clone(),
                attempt_id: debt.request.1.clone(),
                phase: debt.phase.describe_retirement().to_string(),
                executor_id: debt
                    .placement
                    .as_ref()
                    .map(|placement| placement.executor_id.clone()),
                machine: debt
                    .placement
                    .as_ref()
                    .map(|placement| self.executor_name_for_text(&placement.executor_id)),
                placement: self.purpose_debt_machine(&debt),
                retired_at_unix_ms: debt.retired_at_unix_ms,
                retired_ago: compact_duration(now_unix_ms.saturating_sub(debt.retired_at_unix_ms)),
                cause: debt.cause.describe(),
                confirmation: debt.confirmation.describe(),
                unconfirmed: matches!(debt.confirmation, Confirmation::Unconfirmed { .. }),
                settles_when: self.purpose_debt_settles_when(&debt),
            })
            .collect()
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::testing::{drain, journaled, rows_of};
    use super::*;
    use crate::coalescing::{
        CoalescedSubscriber, CoalescedWaitError, CoalescingKey, PlacementDemand,
    };
    use crate::enrollment::ExecutorDisconnectOrigin;
    use crate::testing::{completion_of, result_identity};
    use cairn_common::executor_protocol::FleetSnapshot;
    use cairn_common::wire_vocabulary::CellPriority;
    use tokio::sync::oneshot;
    #[tokio::test]
    async fn a_successor_does_not_run_until_what_it_displaced_is_confirmed_dead() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        let older: RequestIdentity = ("tip-x".into(), "tip-x-attempt".into());
        let newer: RequestIdentity = ("tip-x1".into(), "tip-x1-attempt".into());

        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), older.clone(), 10);
        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), newer.clone(), 20);

        let mut waiting = {
            let fleet = fleet.clone();
            let (key, newer) = (key.clone(), newer.clone());
            cairn_common::task::spawn(
                async move { fleet.await_purpose_quiescent(&key, &newer).await },
            )
        };

        // WHY: this timeout also parks the waiter on its wakeup, so the
        // notification below cannot fire before anyone is listening for it.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut waiting)
                .await
                .is_err(),
            "the successor must not proceed while the item it displaced is still alive"
        );

        fleet.purposes.lock().unwrap().finish(&older);
        fleet.purpose_quiesced.notify_waiters();

        let gate = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
            .await
            .expect("a confirmed death must release the successor")
            .expect("the waiting task must not panic");
        assert!(matches!(gate, PurposeGate::Clear));
    }

    #[tokio::test]
    async fn an_item_displaced_while_waiting_to_dispatch_settles_instead_of_deadlocking() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        let a: RequestIdentity = ("tip-a".into(), "a".into());
        let b: RequestIdentity = ("tip-b".into(), "b".into());
        let c: RequestIdentity = ("tip-c".into(), "c".into());

        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), a.clone(), 10);
        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), b.clone(), 20);

        let mut b_gate = {
            let fleet = fleet.clone();
            let (key, b) = (key.clone(), b.clone());
            cairn_common::task::spawn(async move { fleet.await_purpose_quiescent(&key, &b).await })
        };
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut b_gate)
                .await
                .is_err(),
            "B must wait for A"
        );

        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), c.clone(), 30);
        fleet.purpose_quiesced.notify_waiters();

        let gate = tokio::time::timeout(std::time::Duration::from_secs(5), b_gate)
            .await
            .expect("a displaced waiter must not wait out the budget on itself")
            .expect("the waiting task must not panic");
        assert!(
            matches!(gate, PurposeGate::Displaced),
            "B never dispatched, so it is settled rather than owed a death"
        );

        let registry = fleet.purposes.lock().unwrap();
        assert_eq!(registry.pending_retirements(&key), 1);
        assert!(registry.is_live_holder(&key, &c));
    }

    #[tokio::test(start_paused = true)]
    async fn a_debt_that_never_clears_refuses_rather_than_dispatching_beside_it() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        let newer: RequestIdentity = ("tip-x1".into(), "attempt".into());
        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), ("tip-x".into(), "attempt".into()), 10);
        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), newer.clone(), 20);

        let gate = fleet.await_purpose_quiescent(&key, &newer).await;
        assert!(
            matches!(gate, PurposeGate::Owed { .. }),
            "an unpaid debt must refuse the successor, not wave it through"
        );
        assert_eq!(
            fleet.purposes.lock().unwrap().pending_retirements(&key),
            1,
            "the debt is still owed; the gate never pretended it was paid"
        );
    }

    #[test]
    fn arming_a_newer_answer_retires_the_older_before_it_can_dispatch() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        let older: RequestIdentity = ("tip-x".into(), "tip-x-attempt".into());
        let newer: RequestIdentity = ("tip-x1".into(), "tip-x1-attempt".into());

        assert_eq!(
            fleet
                .purposes
                .lock()
                .unwrap()
                .admit(key.clone(), older.clone(), 10),
            Admission::Admitted
        );
        let admission = fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), newer.clone(), 20);
        let Admission::Replaced { retire, .. } = admission else {
            panic!("a newer answer to one question must displace the older, got {admission:?}");
        };
        assert_eq!(retire, older);

        fleet.retire_item(&retire, CancelCause::Superseded);
        assert!(
            fleet.cancelled_leaders.lock().unwrap().contains(&older),
            "a retirement must be recorded even with no executor to deliver it to"
        );

        assert!(fleet.cancelled_leaders.lock().unwrap().remove(&older));
        assert!(!fleet.cancelled_leaders.lock().unwrap().contains(&newer));
    }

    #[test]
    fn an_answer_older_than_the_live_one_never_becomes_the_live_one() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let key = PurposeKey::main_cadence("project", "rust-tests", "linux");
        let newer: RequestIdentity = ("newer".into(), "newer-attempt".into());
        let older: RequestIdentity = ("older".into(), "older-attempt".into());

        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(key.clone(), newer.clone(), 50);
        assert_eq!(
            fleet
                .purposes
                .lock()
                .unwrap()
                .admit(key.clone(), older.clone(), 20),
            Admission::Superseded {
                holder: newer.clone()
            }
        );
        assert!(
            !fleet.cancelled_leaders.lock().unwrap().contains(&newer),
            "refusing a stale arrival must not retire the live item it lost to"
        );
    }

    fn debt_key() -> PurposeKey {
        PurposeKey::main_cadence("project", "rust-tests", "linux")
    }

    fn unconfirmed_debt_on(
        fleet: &Fleet,
        id: &str,
        executor_id: &str,
        generation: u64,
        at: u64,
    ) -> RequestIdentity {
        let item: RequestIdentity = (id.into(), format!("{id}-attempt"));
        let mut registry = fleet.purposes.lock().unwrap();
        registry.admit(debt_key(), item.clone(), at);
        registry.dispatched(&item, executor_id, generation, at);
        registry.end_unconfirmed(&item, UnconfirmedReason::LeaderVanished, at);
        item
    }

    #[test]
    fn machine_evidence_settles_an_unconfirmed_debt_and_nothing_else_does() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let owes = |fleet: &Fleet| {
            fleet
                .purposes
                .lock()
                .unwrap()
                .pending_retirements(&debt_key())
        };

        unconfirmed_debt_on(&fleet, "a", "remote-x", 3, 10);
        fleet.settle_purpose_debts_from_account("remote-x", 3, false, &FleetSnapshot::default());
        fleet.settle_purpose_debts_from_account("remote-x", 3, true, &FleetSnapshot::default());
        fleet.settle_purpose_debts_from_account("remote-x", 4, false, &FleetSnapshot::default());
        assert_eq!(
            owes(&fleet),
            1,
            "only a newer connection's first report is an account"
        );
        fleet.settle_purpose_debts_from_account("remote-x", 4, true, &FleetSnapshot::default());
        assert_eq!(
            owes(&fleet),
            0,
            "a newer connection that does not list it settles it"
        );

        let b = unconfirmed_debt_on(&fleet, "b", "remote-x", 4, 20);
        let mut listing = FleetSnapshot::default();
        listing.recent_completions.push(completion_of(&b));
        fleet.settle_purpose_debts_from_account("remote-x", 4, false, &listing);

        unconfirmed_debt_on(&fleet, "c", "remote-x", 5, 30);
        fleet.end_link_generation_observed(
            "remote-x",
            5,
            &ExecutorDisconnectOrigin::PeerOrIo,
            || {},
        );
        assert_eq!(
            owes(&fleet),
            1,
            "a link that went away is not a machine that did"
        );
        fleet.end_link_generation_observed(
            "remote-x",
            5,
            &ExecutorDisconnectOrigin::RunnerInitiated,
            || {},
        );
        assert_eq!(owes(&fleet), 0, "the runner recycled the machine's process");

        unconfirmed_debt_on(&fleet, "d", "remote-x", 6, 40);
        unconfirmed_debt_on(&fleet, "e", "remote-y", 1, 50);
        fleet.settle_purpose_debts_for_lost_machine("remote-x", "remote-x was removed");
        assert_eq!(
            owes(&fleet),
            1,
            "removing one machine settles only its debts"
        );
    }

    #[tokio::test]
    async fn a_retired_joiner_ends_its_subscription_and_owes_the_execution_it_retired() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let joiner: RequestIdentity = ("joiner".into(), "joiner-attempt".into());
        let joined_leader: RequestIdentity = ("other".into(), "other-attempt".into());
        let subscription: RequestIdentity =
            ("joiner:check-0".into(), "joiner-attempt:check-0".into());
        let (waiter, delivered) = oneshot::channel();
        fleet.in_flight.lock().unwrap().open(
            CoalescingKey::new(result_identity(), joined_leader.clone()),
            PlacementDemand::default(),
            HashMap::from([(
                subscription.clone(),
                CoalescedSubscriber {
                    waiter,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: None,
                    seat: crate::seat::Seat::Ordinary,
                },
            )]),
        );
        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(debt_key(), joiner.clone(), 10);
        let admission_guard = PurposeAdmissionGuard {
            pool: fleet.clone(),
            item: joiner.clone(),
            armed: true,
        };
        fleet
            .purpose_joiners
            .lock()
            .unwrap()
            .insert(joiner.clone(), (debt_key(), vec![subscription]));

        let successor: RequestIdentity = ("successor".into(), "successor-attempt".into());
        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(debt_key(), successor, 20);
        fleet.retire_item(&joiner, CancelCause::Superseded);
        assert!(
            matches!(
                delivered.await,
                Ok(Err(CoalescedWaitError::Cancelled(CancelCause::Superseded)))
            ),
            "the joiner's own wait ends at once"
        );
        drop(admission_guard);

        let debts = fleet.purpose_debts();
        assert_eq!(
            debts.iter().map(|debt| &debt.request).collect::<Vec<_>>(),
            vec![&joined_leader],
            "the joiner settled; the execution it retired is owed in its place"
        );
        fleet.settle_leader_purpose(&joined_leader, None);
        assert!(fleet.purpose_debts().is_empty());
    }

    fn request(id: &str) -> RequestIdentity {
        (id.to_string(), format!("{id}-attempt"))
    }

    #[tokio::test]
    async fn orphaned_regeneration_waits_for_reloaded_grant() {
        let owner = format!("regen-{}", uuid::Uuid::new_v4());
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let hold = fleet.hold_regeneration_owner(&owner);
        assert!(!fleet.orphaned_regeneration_drained(&owner).await.unwrap());
        drop(hold);
        assert!(fleet.orphaned_regeneration_drained(&owner).await.unwrap());

        let key = merge_queue_lane_purpose(&owner);
        let attempt = request("regeneration");
        let (mut registry, mut journal) = journaled();
        registry.admit(key, attempt.clone(), 10);
        registry.dispatched(&attempt, "machine", 3, 11);
        fleet.reload_purpose_debts_for_test(rows_of(drain(&mut journal)), 20);
        fleet.settle_purpose_debts_for_lost_machine("machine", "link removed");
        assert!(!fleet.orphaned_regeneration_drained(&owner).await.unwrap());
        fleet.confirm_merge_queue_attempt(&attempt, Some("machine"));
        assert!(fleet.orphaned_regeneration_drained(&owner).await.unwrap());
    }

    #[test]
    fn merge_queue_drain_requires_machine_evidence_after_cancel_and_restart() {
        let lane = "mq:batch:lane";
        let key = merge_queue_lane_purpose(lane);
        let attempt = request("physical");
        let (mut registry, mut journal) = journaled();
        registry.admit(key, attempt.clone(), 10);
        registry.dispatched(&attempt, "machine", 3, 11);

        let fleet = Arc::new(FleetRuntime::<()>::default());
        let placed = rows_of(drain(&mut journal));
        *fleet.purposes.lock().unwrap() = registry;
        assert!(!fleet.cancel_and_check_merge_queue_lane(lane).unwrap());
        fleet.settle_leader_purpose(&attempt, None);
        fleet.settle_purpose_debts_for_lost_machine("machine", "link removed");
        assert!(!fleet.cancel_and_check_merge_queue_lane(lane).unwrap());

        let restarted = Arc::new(FleetRuntime::<()>::default());
        restarted.reload_purpose_debts_for_test(placed, 20);
        assert!(!restarted.cancel_and_check_merge_queue_lane(lane).unwrap());
        restarted.confirm_merge_queue_attempt(&attempt, Some("wrong-machine"));
        assert!(!restarted.cancel_and_check_merge_queue_lane(lane).unwrap());
        restarted.confirm_merge_queue_attempt(&attempt, Some("machine"));
        assert!(restarted.cancel_and_check_merge_queue_lane(lane).unwrap());
    }
}
