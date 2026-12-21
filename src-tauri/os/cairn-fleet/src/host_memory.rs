//! Sampled host residual history. Boot-time slots align independently started
//! daemons; receipt time anchors freshness, never alignment.
//!
//! A complete census is still not an atomic ownership observation. In
//! particular, ownership can change between two reads with identical endpoints.
use cairn_common::executor_protocol::{
    SharedMemoryObservation, SharedMemoryTransient, SHARED_MEMORY_CGROUP_BASIS,
    SHARED_MEMORY_REPLAY_DEPTH,
};
use std::collections::{BTreeMap, VecDeque};

pub const PERIOD_MS: u64 = 5_000;
pub const SKEW_MS: u64 = 1_000;
pub const STALE_MS: u64 = 2 * PERIOD_MS;
const WINDOW_MS: u64 = 60 * 60 * 1_000;
/// Room for a member that runs a whole replay ahead of a sibling whose
/// carrier is about to deliver the same slots from its own replay.
const RING_LIMIT: usize = 2 * SHARED_MEMORY_REPLAY_DEPTH;

fn slot_of(received: &Received) -> u64 {
    received.observation.start_ms / PERIOD_MS
}

pub fn elapsed_ms() -> u64 {
    static START: std::sync::OnceLock<(std::time::Instant, u64)> = std::sync::OnceLock::new();
    let (start, epoch) = START.get_or_init(|| {
        (
            std::time::Instant::now(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(u64::MAX as u128) as u64,
        )
    });
    epoch.saturating_add(start.elapsed().as_millis().min(u64::MAX as u128) as u64)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observation {
    /// Validated host hash, boot identity, and host-level memory source.
    pub domain: String,
    pub incarnation: String,
    pub account_uid: u32,
    pub sequence: u64,
    pub start_ms: u64,
    pub end_ms: u64,
    pub total_bytes: u64,
    pub used_bytes: u64,
    /// Includes the daemon, once.
    pub attributed_bytes: u64,
    pub complete: bool,
    pub cgroup: Option<cairn_common::executor_protocol::SharedMemoryCgroup>,
}

#[derive(Clone, Debug)]
struct Received {
    observation: Observation,
    at_ms: u64,
    host_only: bool,
}

#[derive(Default, Debug)]
struct Member {
    ring: VecDeque<Received>,
    last: Option<Received>,
    anchor: Option<(u64, u64)>,
}

#[derive(Default, Debug)]
struct Group {
    members: BTreeMap<String, Member>,
    /// (boot-relative slot, residual). Bounded to one hour.
    history: VecDeque<(u64, u64)>,
    first_slot: Option<u64>,
    joined_slot: Option<u64>,
    active_gap: bool,
    current_service_deduction_bytes: u64,
    newest_received_ms: Option<u64>,
    consumed_slot: Option<u64>,
    domain: Option<String>,
    total_bytes: Option<u64>,
    reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    pub group_id: String,
    pub member_ids: Vec<String>,
    pub standing_bytes: Option<u64>,
    pub coverage_ms: u64,
    pub newest_age_ms: Option<u64>,
    pub fallback_reason: Option<String>,
    pub total_bytes: Option<u64>,
    pub current_residual_bytes: Option<u64>,
    /// The largest residual since coverage last began, warm or not.
    pub observed_peak_bytes: Option<u64>,
    pub owned_bytes: Option<u64>,
    pub current_service_deduction_bytes: u64,
    attribution_gap: bool,
}

impl Projection {
    pub fn effective_standing(&self, raw: Option<u64>) -> Option<u64> {
        if self.attribution_gap {
            raw.max(self.observed_peak_bytes)
        } else {
            self.standing_bytes.or(raw)
        }
    }
}

impl Group {
    fn invalidate(&mut self, reason: &str) {
        self.history.clear();
        self.first_slot = None;
        self.joined_slot = None;
        self.active_gap = false;
        self.current_service_deduction_bytes = 0;
        self.newest_received_ms = None;
        self.reason = Some(reason.into());
        for member in self.members.values_mut() {
            member.ring.clear();
        }
    }

    fn expire(&mut self, now: u64) {
        if self
            .newest_received_ms
            .is_some_and(|at| now.saturating_sub(at) > STALE_MS)
            || self.members.values().any(|m| {
                m.last
                    .as_ref()
                    .is_some_and(|r| now.saturating_sub(r.at_ms) > STALE_MS)
            })
        {
            self.invalidate("a member census is stale or a sample slot is missing");
        }
        let newest_slot = self
            .members
            .values()
            .filter_map(|member| member.last.as_ref().map(slot_of))
            .max();
        while self.history.front().is_some_and(|(slot, _)| {
            newest_slot.is_some_and(|newest| newest.saturating_sub(*slot) > WINDOW_MS / PERIOD_MS)
        }) {
            self.history.pop_front();
        }
    }

    /// `gap` names why an incomplete census is one. `frame_end_ms` is the
    /// newest end the posting frame carried: a member's clock anchor is taken
    /// from it, not from the oldest replayed census, which would understate
    /// the member's boot clock at receipt by the whole replay.
    fn observe(
        &mut self,
        id: &str,
        observation: Observation,
        gap: Option<&str>,
        host_only: bool,
        frame_end_ms: u64,
        now: u64,
    ) {
        self.expire(now);
        let Some(member) = self.members.get(id) else {
            return;
        };
        if let Some(last) = &member.last {
            let old = &last.observation;
            if old.incarnation == observation.incarnation
                && old.domain == observation.domain
                && old.account_uid == observation.account_uid
                && old.cgroup == observation.cgroup
            {
                if observation.sequence <= old.sequence || observation.end_ms <= old.end_ms {
                    return;
                }
                let (boot_ms, at_ms) = member.anchor.unwrap_or((old.end_ms, last.at_ms));
                let estimated_boot_ms = boot_ms.saturating_add(now.saturating_sub(at_ms));
                if frame_end_ms > estimated_boot_ms.saturating_add(STALE_MS) {
                    self.invalidate("a member census is future-dated");
                    return;
                }
                if estimated_boot_ms.saturating_sub(frame_end_ms) > STALE_MS {
                    self.invalidate("a member census is stale");
                    return;
                }
            } else {
                let changed_domain = old.domain != observation.domain;
                self.invalidate("a member boot, domain, or daemon incarnation changed");
                if changed_domain {
                    self.consumed_slot = None;
                }
                self.domain = None;
                self.total_bytes = None;
                self.members.get_mut(id).unwrap().anchor = None;
            }
        }
        if !observation.complete && !host_only {
            self.invalidate(gap.unwrap_or("a member census is incomplete or incompatible"));
            // Remembered, so the replay re-posting it is a no-op rather than a
            // second reset; the member reads as not fresh until a complete
            // census follows it.
            self.members.get_mut(id).unwrap().last = Some(Received {
                observation,
                at_ms: now,
                host_only: false,
            });
            return;
        }
        if observation.total_bytes == 0
            || observation.used_bytes > observation.total_bytes
            || observation.attributed_bytes > observation.total_bytes
            || observation.start_ms > observation.end_ms
            || observation.end_ms - observation.start_ms > SKEW_MS
            || observation.domain.is_empty()
            || observation.incarnation.is_empty()
        {
            self.invalidate("a member census is incomplete or incompatible");
            return;
        }
        if self
            .domain
            .as_ref()
            .is_some_and(|d| d != &observation.domain)
            || self
                .total_bytes
                .is_some_and(|t| t != observation.total_bytes)
        {
            self.invalidate("configured members disagree on host, boot, memory source, or total");
            // Preserve the original epoch so conflicting members cannot alternate
            // between supplying two independently valid histories.
            return;
        }
        if self.members.iter().any(|(other, member)| {
            other != id
                && member.last.as_ref().is_some_and(|last| {
                    last.observation.domain == observation.domain
                        && last.observation.account_uid == observation.account_uid
                        && now.saturating_sub(last.at_ms) <= STALE_MS
                })
        }) {
            self.invalidate("configured members do not prove disjoint own-account attribution");
            return;
        }
        if let Some(cgroup) = &observation.cgroup {
            if self.members.iter().any(|(other, member)| {
                other != id
                    && member.last.as_ref().is_some_and(|last| {
                        last.observation.domain == observation.domain
                            && last
                                .observation
                                .cgroup
                                .as_ref()
                                .is_some_and(|other| !cgroup.disjoint_from(other))
                    })
            }) {
                self.invalidate("configured members do not prove disjoint service cgroups");
                return;
            }
        }
        self.domain
            .get_or_insert_with(|| observation.domain.clone());
        self.total_bytes.get_or_insert(observation.total_bytes);
        let received = Received {
            observation,
            at_ms: now,
            host_only,
        };
        let member = self.members.get_mut(id).unwrap();
        member
            .anchor
            .get_or_insert((frame_end_ms.max(received.observation.end_ms), now));
        member.last = Some(received.clone());
        member.ring.push_back(received);
        while member.ring.len() > RING_LIMIT {
            member.ring.pop_front();
        }
        self.join(now);
    }

    /// Consume, oldest first, every slot all members' rings now hold. A
    /// replay can complete several slots at once, and each is consumed
    /// exactly once, in order.
    fn join(&mut self, now: u64) {
        while let Some(slot) = self.next_common_slot() {
            if !self.consume(slot, now) {
                return;
            }
        }
    }

    fn next_common_slot(&self) -> Option<u64> {
        self.members
            .values()
            .next()?
            .ring
            .iter()
            .map(slot_of)
            .filter(|slot| self.consumed_slot.is_none_or(|old| *slot > old))
            .find(|slot| {
                self.members
                    .values()
                    .all(|m| m.ring.iter().any(|r| slot_of(r) == *slot))
            })
    }

    /// Answers whether history may go on consuming later slots.
    fn consume(&mut self, slot: u64, now: u64) -> bool {
        let selected: Vec<_> = self
            .members
            .values()
            .filter_map(|m| m.ring.iter().find(|r| slot_of(r) == slot).cloned())
            .collect();
        let mut accounts = std::collections::BTreeSet::new();
        if selected
            .iter()
            .any(|r| !accounts.insert(r.observation.account_uid))
        {
            self.invalidate("configured members do not prove disjoint own-account attribution");
            return false;
        }
        let start = selected
            .iter()
            .map(|r| r.observation.start_ms)
            .min()
            .unwrap();
        let end = selected.iter().map(|r| r.observation.end_ms).max().unwrap();
        if end - start > SKEW_MS {
            self.invalidate("member collection intervals exceed the one-second envelope");
            return false;
        }
        if self
            .joined_slot
            .is_some_and(|previous| slot != previous + 1)
        {
            self.history.clear();
            self.first_slot = None;
        }
        let used = selected
            .iter()
            .map(|r| r.observation.used_bytes)
            .max()
            .unwrap();
        let attributed = selected.iter().fold(0_u64, |sum, r| {
            sum.saturating_add(r.observation.attributed_bytes)
        });
        self.current_service_deduction_bytes =
            if selected.iter().all(|r| r.observation.cgroup.is_some()) {
                attributed.min(used)
            } else {
                0
            };
        let residual = used.saturating_sub(attributed);
        self.history.push_back((slot, residual));
        while self
            .history
            .front()
            .is_some_and(|(old, _)| slot - old > WINDOW_MS / PERIOD_MS)
        {
            self.history.pop_front();
        }
        self.first_slot.get_or_insert(slot);
        self.joined_slot = Some(slot);
        self.newest_received_ms = Some(now);
        self.consumed_slot = Some(slot);
        self.active_gap = selected.iter().any(|r| !r.observation.complete);
        self.reason = None;
        for m in self.members.values_mut() {
            while m.ring.front().is_some_and(|r| slot_of(r) <= slot) {
                m.ring.pop_front();
            }
        }
        true
    }

    fn project(&mut self, group_id: &str, now: u64) -> Projection {
        self.expire(now);
        let coverage = self
            .joined_slot
            .zip(self.first_slot)
            .map_or(0, |(last, first)| {
                last.saturating_sub(first)
                    .saturating_mul(PERIOD_MS)
                    .min(WINDOW_MS)
            });
        let all_fresh = self.members.values().all(|m| {
            m.last
                .as_ref()
                .is_some_and(|r| now.saturating_sub(r.at_ms) <= STALE_MS && r.observation.complete)
        });
        let attribution_gap = self.active_gap
            || self
                .members
                .values()
                .any(|member| member.last.as_ref().is_some_and(|r| r.host_only));
        let warm = coverage >= WINDOW_MS && all_fresh && !attribution_gap && self.reason.is_none();
        Projection {
            group_id: group_id.into(),
            member_ids: self.members.keys().cloned().collect(),
            standing_bytes: warm
                .then(|| self.history.iter().map(|(_, b)| *b).max())
                .flatten(),
            coverage_ms: coverage,
            newest_age_ms: self.newest_received_ms.map(|at| now.saturating_sub(at)),
            fallback_reason: if warm {
                None
            } else {
                Some(self.reason.clone().unwrap_or_else(|| {
                    if attribution_gap {
                        "a member missed its attribution budget".into()
                    } else {
                        "warming a complete hour of aligned member censuses".into()
                    }
                }))
            },
            total_bytes: self.total_bytes,
            current_residual_bytes: self.history.back().map(|(_, b)| *b),
            observed_peak_bytes: self.history.iter().map(|(_, b)| *b).max(),
            attribution_gap,
            current_service_deduction_bytes: self.current_service_deduction_bytes,
            owned_bytes: (all_fresh && !attribution_gap).then(|| {
                self.members.values().fold(0_u64, |sum, m| {
                    sum.saturating_add(m.last.as_ref().unwrap().observation.attributed_bytes)
                })
            }),
        }
    }
}

pub(crate) fn census_account(sample: &SharedMemoryObservation) -> Option<u32> {
    let domain = &sample.domain;
    if domain.version != 1
        || domain.kind != "linux-host-memavailable"
        || domain.host_id_hash.len() != 64
        || !domain.host_id_hash.bytes().all(|b| b.is_ascii_hexdigit())
        || domain.boot_id.is_empty()
        || domain.boot_id.len() > 128
        || domain.incarnation.is_empty()
        || domain.incarnation.len() > 128
        || !matches!(
            sample.basis.as_str(),
            "linux-private-anonymous-resident-v1" | SHARED_MEMORY_CGROUP_BASIS
        )
        || sample.sequence == 0
        || sample.daemon_bytes > sample.attributed_bytes
        || (sample.transient.is_some()
            && (sample.complete
                || sample.basis != SHARED_MEMORY_CGROUP_BASIS
                || sample.attributed_bytes != 0))
    {
        return None;
    }
    let uid = sample.account_uid?;
    match (&sample.cgroup, sample.basis.as_str()) {
        (Some(scope), SHARED_MEMORY_CGROUP_BASIS)
            if scope.device != 0
                && scope.inode != 0
                && scope.path
                    == cairn_common::executor_protocol::SharedMemoryCgroup::service_path(uid) =>
        {
            Some(uid)
        }
        (None, "linux-private-anonymous-resident-v1") => Some(uid),
        _ => None,
    }
}

#[derive(Default, Debug)]
pub struct History {
    groups: BTreeMap<String, Group>,
}

impl History {
    pub fn configure(&mut self, groups: BTreeMap<String, Vec<String>>) {
        self.groups.retain(|id, group| {
            groups.get(id).is_some_and(|members| {
                let mut members = members.clone();
                members.sort();
                members == group.members.keys().cloned().collect::<Vec<_>>()
            })
        });
        for (id, members) in groups {
            self.groups.entry(id).or_insert_with(|| Group {
                members: members
                    .into_iter()
                    .map(|id| (id, Member::default()))
                    .collect(),
                ..Group::default()
            });
        }
    }

    /// One census, straight in: what [`Self::observe_census`] does for each
    /// it carries.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn observe(&mut self, member: &str, observation: Observation, now: u64) {
        let end = observation.end_ms;
        for group in self
            .groups
            .values_mut()
            .filter(|g| g.members.contains_key(member))
        {
            group.observe(member, observation.clone(), None, false, end, now);
        }
    }

    /// Ingest the census a member posted: its replayed predecessors, then the
    /// newest, oldest first. Every path that carries a member's health posts
    /// it again, so a census already ingested, complete or not, is a no-op by
    /// sequence. `account_uid` is the posted census's, already verified.
    pub fn observe_census(
        &mut self,
        member: &str,
        account_uid: u32,
        census: &SharedMemoryObservation,
        now: u64,
    ) {
        for sample in census.in_order() {
            let compatible = census_account(sample) == Some(account_uid);
            let host_only = compatible
                && sample.transient == Some(SharedMemoryTransient::AttributionBudgetExceeded);
            let gap = if !compatible {
                Some("member has incompatible shared-memory evidence")
            } else if !sample.complete {
                Some(
                    sample
                        .gap
                        .as_deref()
                        .unwrap_or("incomplete own-account census"),
                )
            } else {
                None
            };
            let observation = Observation {
                account_uid,
                domain: format!(
                    "{}:{}:{}",
                    sample.domain.host_id_hash, sample.basis, sample.domain.boot_id
                ),
                incarnation: sample.domain.incarnation.clone(),
                sequence: sample.sequence,
                start_ms: sample.start_boot_ms,
                end_ms: sample.end_boot_ms,
                total_bytes: sample.total_bytes,
                used_bytes: sample.used_bytes,
                attributed_bytes: sample.attributed_bytes,
                complete: sample.complete && compatible,
                cgroup: sample.cgroup.clone(),
            };
            for group in self
                .groups
                .values_mut()
                .filter(|g| g.members.contains_key(member))
            {
                group.observe(
                    member,
                    observation.clone(),
                    gap,
                    host_only,
                    census.end_boot_ms,
                    now,
                );
            }
        }
    }

    pub fn invalidate_member(&mut self, member: &str, reason: &str) {
        for group in self
            .groups
            .values_mut()
            .filter(|g| g.members.contains_key(member))
        {
            group.invalidate(reason);
            group.members.get_mut(member).unwrap().last = None;
            group.members.get_mut(member).unwrap().anchor = None;
        }
    }

    pub fn projections(&mut self, now: u64) -> Vec<Projection> {
        self.groups
            .iter_mut()
            .map(|(id, group)| group.project(id, now))
            .collect()
    }

    pub fn projection(&mut self, member: &str, now: u64) -> Option<Projection> {
        let (id, group) = self
            .groups
            .iter_mut()
            .find(|(_, g)| g.members.contains_key(member))?;
        Some(group.project(id, now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const GIB: u64 = 1 << 30;
    fn history() -> History {
        let mut h = History::default();
        h.configure(BTreeMap::from([(
            "host".into(),
            vec!["general".into(), "publisher".into()],
        )]));
        h
    }
    fn sample(at: u64, own: u64, used: u64) -> Observation {
        Observation {
            domain: "hashed-host/boot/linux-host-meminfo".into(),
            incarnation: "daemon".into(),
            account_uid: 1000,
            sequence: at / PERIOD_MS + 1,
            start_ms: at,
            end_ms: at + 10,
            total_bytes: 128 * GIB,
            used_bytes: used,
            attributed_bytes: own,
            complete: true,
            cgroup: None,
        }
    }
    fn pair(h: &mut History, at: u64, a: u64, b: u64, used: u64) {
        h.observe("general", sample(at, a, used), at);
        let mut publisher = sample(at, b, used);
        publisher.account_uid = 1002;
        h.observe("publisher", publisher, at + 20);
    }
    #[test]
    fn complete_hour_removes_sibling_work_but_preserves_real_ambient_peak() {
        let mut h = history();
        for at in (0..=WINDOW_MS).step_by(PERIOD_MS as usize) {
            pair(&mut h, at, 60 * GIB, 40 * GIB, 110 * GIB);
            if at < WINDOW_MS {
                assert_eq!(
                    h.projection("publisher", at + 20).unwrap().standing_bytes,
                    None
                );
            }
        }
        assert_eq!(
            h.projection("publisher", WINDOW_MS + 20)
                .unwrap()
                .standing_bytes,
            Some(10 * GIB)
        );
        pair(&mut h, WINDOW_MS + PERIOD_MS, 30 * GIB, 20 * GIB, 100 * GIB);
        pair(&mut h, WINDOW_MS + 2 * PERIOD_MS, 0, 0, 10 * GIB);
        assert_eq!(
            h.projection("general", WINDOW_MS + 2 * PERIOD_MS + 20)
                .unwrap()
                .standing_bytes,
            Some(50 * GIB)
        );
        assert_eq!(
            h.projection("general", 2 * WINDOW_MS + 30_000)
                .unwrap()
                .standing_bytes,
            None
        );
    }
    #[test]
    fn gap_disconnect_membership_and_restart_require_rewarming() {
        let mut h = history();
        pair(&mut h, 0, 100 * GIB, 0, 110 * GIB);
        pair(&mut h, 2 * PERIOD_MS, 0, 0, 10 * GIB);
        assert_eq!(
            h.projection("general", 2 * PERIOD_MS + 20)
                .unwrap()
                .coverage_ms,
            0
        );
        h.invalidate_member("publisher", "disconnected");
        assert_eq!(
            h.projection("general", 2 * PERIOD_MS + 20)
                .unwrap()
                .standing_bytes,
            None
        );
        assert!(h
            .projection("general", 2 * PERIOD_MS + 20)
            .unwrap()
            .fallback_reason
            .unwrap()
            .contains("disconnected"));
        h.configure(BTreeMap::new());
        assert!(h.projection("general", 0).is_none());
        assert_eq!(history().projection("general", 0).unwrap().coverage_ms, 0);
    }
    #[test]
    fn sequential_peaks_epochs_and_future_frames_preserve_conservative_fallback() {
        let mut h = history();
        for at in (0..=WINDOW_MS).step_by(PERIOD_MS as usize) {
            let (a, b) = if at < WINDOW_MS / 2 {
                (100 * GIB, 0)
            } else {
                (0, 100 * GIB)
            };
            pair(&mut h, at, a, b, 110 * GIB);
        }
        assert_eq!(
            h.projection("publisher", WINDOW_MS + 20)
                .unwrap()
                .standing_bytes,
            Some(10 * GIB)
        );
        assert!(h.groups["host"].history.len() <= 721);
        let mut restart = sample(WINDOW_MS + PERIOD_MS, 0, 10 * GIB);
        restart.incarnation = "replacement-daemon".into();
        h.observe("publisher", restart, WINDOW_MS + PERIOD_MS);
        assert_eq!(
            h.projection("general", WINDOW_MS + PERIOD_MS)
                .unwrap()
                .standing_bytes,
            None
        );
        let mut h = history();
        pair(&mut h, 0, 0, 0, 10 * GIB);
        h.observe("general", sample(3 * PERIOD_MS, 0, 10 * GIB), 30);
        assert!(h
            .projection("general", 30)
            .unwrap()
            .fallback_reason
            .unwrap()
            .contains("future"));
        h.configure(BTreeMap::from([(
            "host".into(),
            vec!["general".into(), "new-member".into()],
        )]));
        let p = h.projection("general", 30).unwrap();
        assert_eq!(p.coverage_ms, 0);
        assert_eq!(p.member_ids, vec!["general", "new-member"]);
    }

    #[test]
    fn a_members_own_boot_account_or_daemon_change_drops_the_warm_hour() {
        for change in ["boot", "account", "daemon"] {
            let mut h = history();
            for at in (0..=WINDOW_MS).step_by(PERIOD_MS as usize) {
                pair(&mut h, at, 60 * GIB, 40 * GIB, 110 * GIB);
            }
            assert_eq!(
                h.projection("general", WINDOW_MS + 20)
                    .unwrap()
                    .standing_bytes,
                Some(10 * GIB),
                "{change}"
            );
            let at = WINDOW_MS + PERIOD_MS;
            let mut next = sample(at, 60 * GIB, 110 * GIB);
            match change {
                "boot" => next.domain = "hashed-host/reboot/linux-host-meminfo".into(),
                "account" => next.account_uid = 1003,
                _ => next.incarnation = "replacement-daemon".into(),
            }
            h.observe("general", next, at);
            let p = h.projection("general", at).unwrap();
            assert_eq!(p.standing_bytes, None, "{change}");
            assert_eq!(p.coverage_ms, 0, "{change}");
            assert!(
                p.fallback_reason
                    .unwrap()
                    .contains("boot, domain, or daemon incarnation changed"),
                "{change}"
            );
        }
    }

    #[test]
    fn duplicate_accounts_do_not_prove_disjoint_attribution() {
        let mut h = history();
        h.observe("general", sample(0, 60 * GIB, 110 * GIB), 0);
        h.observe("publisher", sample(0, 40 * GIB, 110 * GIB), 20);
        let p = h.projection("general", 20).unwrap();
        assert_eq!(p.standing_bytes, None);
        assert!(p.fallback_reason.unwrap().contains("disjoint own-account"));
    }

    #[test]
    fn conflicts_skew_incomplete_and_reordered_samples_cannot_give_relief() {
        let mut h = history();
        h.observe("general", sample(0, 100 * GIB, 110 * GIB), 0);
        let mut wrong = sample(0, 0, 110 * GIB);
        wrong.domain = "unrelated-equal-ram-host".into();
        h.observe("publisher", wrong, 20);
        assert!(h
            .projection("general", 20)
            .unwrap()
            .fallback_reason
            .unwrap()
            .contains("disagree"));
        let mut h = history();
        h.observe("general", sample(0, 100 * GIB, 110 * GIB), 0);
        let mut late = sample(1_100, 0, 110 * GIB);
        late.account_uid = 1002;
        late.sequence = 1;
        h.observe("publisher", late, 20);
        assert!(h
            .projection("general", 20)
            .unwrap()
            .fallback_reason
            .unwrap()
            .contains("envelope"));
        pair(&mut h, PERIOD_MS, 0, 0, 10 * GIB);
        pair(&mut h, 0, 0, 0, 10 * GIB);
        assert_eq!(
            h.projection("general", PERIOD_MS + 20).unwrap().coverage_ms,
            0
        );
        let mut bad = sample(2 * PERIOD_MS, 0, 10 * GIB);
        bad.complete = false;
        h.observe("publisher", bad, 2 * PERIOD_MS);
        assert!(h
            .projection("general", 2 * PERIOD_MS)
            .unwrap()
            .fallback_reason
            .unwrap()
            .contains("incomplete"));
    }

    /// A census as the collector publishes it, for `slot`'s boundary.
    fn test_cgroup(uid: u32) -> cairn_common::executor_protocol::SharedMemoryCgroup {
        cairn_common::executor_protocol::SharedMemoryCgroup {
            device: 1,
            inode: u64::from(uid),
            path: cairn_common::executor_protocol::SharedMemoryCgroup::service_path(uid),
        }
    }

    fn census(
        id: &str,
        slot: u64,
        start: u64,
        end: u64,
        own: u64,
        used: u64,
    ) -> SharedMemoryObservation {
        use cairn_common::executor_protocol::HostMemoryDomain;
        SharedMemoryObservation {
            account_uid: Some(if id == "general" { 1000 } else { 1002 }),
            sequence: slot,
            start_boot_ms: start,
            end_boot_ms: end,
            domain: HostMemoryDomain {
                version: 1,
                host_id_hash: "0".repeat(64),
                boot_id: "boot".into(),
                kind: "linux-host-memavailable".into(),
                incarnation: id.into(),
            },
            total_bytes: 128 * GIB,
            used_bytes: used,
            attributed_bytes: own,
            daemon_bytes: 0,
            complete: true,
            basis: "linux-private-anonymous-resident-v1".into(),
            cgroup: None,
            transient: None,
            gap: None,
            preceding: Vec::new(),
        }
    }

    #[test]
    fn three_member_budget_misses_keep_the_hour_and_age_out_by_slot() {
        use cairn_common::executor_protocol::SharedMemoryCensusLog;
        let members = ["general", "publisher", "third"];
        let mut h = History::default();
        h.configure(BTreeMap::from([(
            "host".into(),
            members.map(String::from).to_vec(),
        )]));
        let mut logs = members.map(|_| SharedMemoryCensusLog::new());
        let warm = WINDOW_MS / PERIOD_MS + 1;
        let spike = warm + 2;
        for slot in 1..=spike + warm + 2 {
            let at = slot * PERIOD_MS;
            for (index, (id, log)) in members.iter().zip(&mut logs).enumerate() {
                let uid = 1000 + index as u32;
                let start = at + 20 * index as u64;
                let mut next = census(id, slot, start, start + 10, 10 * GIB, 40 * GIB);
                next.account_uid = Some(uid);
                next.basis = SHARED_MEMORY_CGROUP_BASIS.into();
                next.cgroup = Some(test_cgroup(next.account_uid.unwrap()));
                if index == 2 && (slot == 4 || slot == spike) {
                    next.complete = false;
                    next.transient = Some(SharedMemoryTransient::AttributionBudgetExceeded);
                    next.attributed_bytes = 0;
                    if slot == spike {
                        next.used_bytes = 100 * GIB;
                    }
                }
                let old_frame = log.latest();
                log.publish(next);
                if index == 2 && slot == 12 {
                    continue;
                }
                let frame = log.latest().unwrap();
                h.observe_census(id, uid, &frame, at + 80);
                h.observe_census(id, uid, &frame, at + 80);
                if let Some(old) = old_frame {
                    h.observe_census(id, uid, &old, at + 80);
                }
            }
            let projection = h.projection("general", at + 80).unwrap();
            if slot == 4 {
                assert_eq!(projection.coverage_ms, 3 * PERIOD_MS);
                assert_eq!(projection.current_residual_bytes, Some(20 * GIB));
            } else if slot == warm {
                assert_eq!(projection.standing_bytes, Some(20 * GIB));
            } else if slot == spike {
                assert_eq!(projection.coverage_ms, WINDOW_MS);
                assert_eq!(projection.current_residual_bytes, Some(80 * GIB));
                assert_eq!(projection.standing_bytes, None);
                assert_eq!(
                    projection.effective_standing(Some(50 * GIB)),
                    Some(80 * GIB)
                );
            } else if slot > spike {
                let expected = if slot - spike <= WINDOW_MS / PERIOD_MS {
                    80
                } else {
                    10
                };
                assert_eq!(
                    projection.standing_bytes,
                    Some(expected * GIB),
                    "slot {slot}"
                );
            }
        }
        let consumed = spike + warm + 2;
        for slot in consumed + 1..=consumed + 2 {
            let at = slot * PERIOD_MS;
            for (index, id) in members.iter().enumerate() {
                if slot == consumed + 1 && index == 2 {
                    continue;
                }
                let uid = 1000 + index as u32;
                let mut sample = census(id, slot, at, at + 10, 10 * GIB, 40 * GIB);
                sample.account_uid = Some(uid);
                sample.basis = SHARED_MEMORY_CGROUP_BASIS.into();
                sample.cgroup = Some(test_cgroup(sample.account_uid.unwrap()));
                h.observe_census(id, uid, &sample, at + 80);
            }
        }
        let projection = h
            .projection("general", (consumed + 2) * PERIOD_MS + 80)
            .unwrap();
        assert_eq!(projection.coverage_ms, 0);
        assert_eq!(projection.standing_bytes, None);
    }

    #[test]
    fn service_cgroup_root_evidence_rejects_aliases_and_nesting() {
        let a = test_cgroup(1000);
        let mut b = test_cgroup(1002);
        assert!(a.disjoint_from(&b));
        b.inode = a.inode;
        assert!(!a.disjoint_from(&b));
        b.inode += 1;
        b.path = format!("{}/worker", a.path);
        assert!(!a.disjoint_from(&b));
        assert!(!b.disjoint_from(&a));
    }

    #[test]
    fn only_compatible_incomplete_evidence_preserves_coverage() {
        for fault in [
            "untyped",
            "total",
            "host",
            "boot",
            "incarnation",
            "uid",
            "basis",
            "future",
            "skew",
        ] {
            let mut h = history();
            for slot in 1..=3 {
                for (id, uid) in [("general", 1000), ("publisher", 1002)] {
                    let at = slot * PERIOD_MS;
                    let mut sample = census(id, slot, at, at + 10, GIB, 20 * GIB);
                    sample.basis = SHARED_MEMORY_CGROUP_BASIS.into();
                    sample.cgroup = Some(test_cgroup(sample.account_uid.unwrap()));
                    h.observe_census(id, uid, &sample, at + 20);
                }
            }
            let at = 4 * PERIOD_MS;
            let mut sample = census("general", 4, at, at + 10, GIB, 20 * GIB);
            sample.basis = SHARED_MEMORY_CGROUP_BASIS.into();
            sample.cgroup = Some(test_cgroup(sample.account_uid.unwrap()));
            h.observe_census("general", 1000, &sample, at + 20);

            let mut gap = census("publisher", 4, at, at + 10, 0, 20 * GIB);
            gap.complete = false;
            gap.basis = SHARED_MEMORY_CGROUP_BASIS.into();
            gap.cgroup = Some(test_cgroup(gap.account_uid.unwrap()));
            gap.transient = Some(SharedMemoryTransient::AttributionBudgetExceeded);
            match fault {
                "untyped" => gap.transient = None,
                "total" => gap.total_bytes += GIB,
                "host" => gap.domain.host_id_hash = "1".repeat(64),
                "boot" => gap.domain.boot_id = "new-boot".into(),
                "incarnation" => gap.domain.incarnation = "new-daemon".into(),
                "uid" => gap.account_uid = Some(1000),
                "basis" => gap.basis = "linux-private-anonymous-resident-v1".into(),
                "future" => {
                    gap.start_boot_ms += 3 * PERIOD_MS;
                    gap.end_boot_ms += 3 * PERIOD_MS;
                }
                "skew" => {
                    gap.start_boot_ms += SKEW_MS;
                    gap.end_boot_ms += SKEW_MS;
                }
                _ => unreachable!(),
            }
            h.observe_census("publisher", gap.account_uid.unwrap(), &gap, at + 20);
            let projection = h.projection("general", at + 20).unwrap();
            assert_eq!(projection.coverage_ms, 0, "{fault}");
            assert_eq!(projection.current_residual_bytes, None, "{fault}");
        }
    }

    #[test]
    fn a_replayed_gap_resets_coverage_once() {
        use cairn_common::executor_protocol::SharedMemoryCensusLog;
        let mut h = history();
        let mut logs = [SharedMemoryCensusLog::new(), SharedMemoryCensusLog::new()];
        let mut coverage = Vec::new();
        for slot in 1..=14 {
            for (log, (id, uid)) in logs
                .iter_mut()
                .zip([("general", 1000), ("publisher", 1002)])
            {
                let at = slot * PERIOD_MS;
                let mut next = census(id, slot, at, at + 10, GIB, 20 * GIB);
                if id == "general" && slot == 11 {
                    next.complete = false;
                    next.attributed_bytes = 0;
                    next.gap = Some("permission denied".into());
                }
                log.publish(next);
                // Every carrier of the member's health posts the frame again.
                for _ in 0..2 {
                    h.observe_census(id, uid, &log.latest().unwrap(), at + 20);
                }
            }
            coverage.push(h.projection("general", slot * PERIOD_MS + 20).unwrap());
        }
        assert_eq!(coverage[9].coverage_ms, 9 * PERIOD_MS);
        assert_eq!(coverage[10].coverage_ms, 0);
        assert_eq!(
            coverage[10].fallback_reason.as_deref(),
            Some("permission denied")
        );
        // Slots 12 and 13 replay the gap; it must not wipe what followed it.
        assert_eq!(coverage[13].coverage_ms, 2 * PERIOD_MS);
    }

    /// The whole delivery path, deterministically, for an hour and a quarter:
    /// each member's collector publishes on its own boot-clock slot with
    /// jittered wake-up and census time, and its carrier is the machine
    /// sampler's tokio interval under `MissedTickBehavior::Delay`, whose phase
    /// is independent of the collector's and moves whenever a tick is polled
    /// more than 5 ms late. Every frame crosses the wire as JSON, is merged as
    /// the runner merges it, and is ingested as `observe_shared_memory`
    /// ingests it, twice, as the runner's several carriers of one member's
    /// health do. The runner's clock runs at its own rate.
    mod delivery {
        use super::*;
        use cairn_common::executor_protocol::{
            ExecutorSubstrateReport, MachineSample, SharedMemoryCensusLog,
            MACHINE_SAMPLE_INTERVAL_MS,
        };

        const RUN_MS: u64 = 75 * 60 * 1_000;
        const BASE: u64 = 10 * GIB;
        const PEAK: u64 = 12 * GIB;
        const PEAK_SLOT: u64 = 40 * 60 * 1_000 / PERIOD_MS;
        /// tokio's own lateness tolerance before a missed tick is rescheduled.
        const TOKIO_LATE_MS: u64 = 5;

        struct Rng(u64);
        impl Rng {
            fn below(&mut self, n: u64) -> u64 {
                self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = self.0;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                (z ^ (z >> 31)) % n.max(1)
            }
            fn within(&mut self, (low, high): (u64, u64)) -> u64 {
                low + self.below(high - low + 1)
            }
        }

        struct Profile {
            name: &'static str,
            seed: u64,
            /// Each carrier's first tick on the host clock.
            phases: [u64; 2],
            collector_wake_ms: (u64, u64),
            census_ms: (u64, u64),
            /// Per-mille chance a tick is polled late, and by how much.
            late_per_mille: u64,
            late_ms: (u64, u64),
            runner_ppm: i64,
            /// Whether the reviewed carrier, the newest census alone at each
            /// sampler tick, breaks the hour.
            reviewed_breaks: bool,
        }

        struct Executor {
            id: &'static str,
            uid: u32,
            log: SharedMemoryCensusLog,
            next_slot: u64,
            publish: (u64, SharedMemoryObservation),
            deadline: u64,
            read_at: Option<u64>,
            forward_at: Option<u64>,
            wire: VecDeque<(u64, Vec<u8>)>,
            report: ExecutorSubstrateReport,
        }

        /// Read the published census onto the link, in order behind the
        /// frames already on it.
        fn send(e: &mut Executor, now: u64, replay: bool, rng: &mut Rng) {
            let mut shared_memory = e.log.latest();
            if !replay {
                if let Some(newest) = &mut shared_memory {
                    newest.preceding.clear();
                }
            }
            let frame = serde_json::to_vec(&MachineSample {
                shared_memory,
                ..MachineSample::default()
            })
            .unwrap();
            let after = e.wire.back().map_or(0, |(at, _)| *at);
            e.wire
                .push_back(((now + rng.within((1, 40))).max(after), frame));
        }

        fn lateness(profile: &Profile, rng: &mut Rng) -> u64 {
            if rng.below(1_000) < profile.late_per_mille {
                rng.within(profile.late_ms)
            } else {
                rng.below(TOKIO_LATE_MS)
            }
        }

        /// The host's sibling work alternates between the two accounts every
        /// ten minutes; the residual outside both is 10 GiB, once 12.
        fn host(slot: u64) -> ([u64; 2], u64) {
            let own = if (slot / 120).is_multiple_of(2) {
                [60 * GIB, GIB]
            } else {
                [2 * GIB, 40 * GIB]
            };
            let residual = if slot == PEAK_SLOT { PEAK } else { BASE };
            (own, residual + own[0] + own[1])
        }

        fn collect(
            member: usize,
            id: &str,
            slot: u64,
            profile: &Profile,
            rng: &mut Rng,
        ) -> (u64, SharedMemoryObservation) {
            let start = slot * PERIOD_MS + rng.within(profile.collector_wake_ms);
            let end = start + rng.within(profile.census_ms);
            let (own, used) = host(slot);
            (end, census(id, slot, start, end, own[member], used))
        }

        #[derive(Default, Debug)]
        struct Outcome {
            resets: Vec<(u64, u64, Option<String>)>,
            warm_at: Option<u64>,
            standing: Option<u64>,
        }

        /// `shipped` is this carrier: each census forwarded as it is
        /// published, with its replay, besides every tick. Otherwise the
        /// reviewed one: the newest census alone, at each tick.
        fn deliver(profile: &Profile, shipped: bool) -> Outcome {
            let mut rng = Rng(profile.seed);
            let mut h = history();
            let mut executors: Vec<Executor> = [("general", 1000), ("publisher", 1002)]
                .into_iter()
                .enumerate()
                .map(|(member, (id, uid))| Executor {
                    id,
                    uid,
                    log: SharedMemoryCensusLog::new(),
                    next_slot: 2,
                    publish: collect(member, id, 1, profile, &mut rng),
                    deadline: profile.phases[member],
                    read_at: None,
                    forward_at: None,
                    wire: VecDeque::new(),
                    report: ExecutorSubstrateReport::default(),
                })
                .collect();
            let runner = |host: u64| {
                (3_600_000 + host as i128 + host as i128 * profile.runner_ppm as i128 / 1_000_000)
                    as u64
            };
            let mut outcome = Outcome::default();
            let mut coverage = 0;
            // Until both collectors have published, history has nothing to lose.
            let mut joined = false;
            let mut check = |h: &mut History, host: u64, outcome: &mut Outcome| {
                let p = h.projection("general", runner(host)).unwrap();
                let reason = p.fallback_reason.clone();
                joined |= p.current_residual_bytes.is_some();
                if !joined {
                    return;
                }
                if p.coverage_ms < coverage
                    || reason.as_deref().is_some_and(|r| !r.starts_with("warming"))
                {
                    outcome.resets.push((host, coverage, reason));
                }
                coverage = p.coverage_ms;
                if p.standing_bytes.is_some() {
                    outcome.warm_at.get_or_insert(host);
                }
                outcome.standing = p.standing_bytes;
            };
            let mut tick = 1_000;
            loop {
                // The earliest pending event: 0 publish, 1 carrier tick or
                // read, 2 arrival, 3 forward.
                let mut next = (tick, usize::MAX, 0);
                for (i, e) in executors.iter().enumerate() {
                    for (at, kind) in [
                        Some((e.publish.0, 0)),
                        Some((e.read_at.unwrap_or(e.deadline), 1)),
                        e.wire.front().map(|(at, _)| (*at, 2)),
                        e.forward_at.map(|at| (at, 3)),
                    ]
                    .into_iter()
                    .flatten()
                    {
                        if at < next.0 {
                            next = (at, i, kind);
                        }
                    }
                }
                let (now, i, kind) = next;
                if now > RUN_MS {
                    return outcome;
                }
                if i == usize::MAX {
                    // The runner's own projection tick ages history.
                    h.projections(runner(now));
                    check(&mut h, now, &mut outcome);
                    tick += 1_000;
                    continue;
                }
                let e = &mut executors[i];
                match kind {
                    0 => {
                        let (_, observation) = std::mem::replace(
                            &mut e.publish,
                            collect(i, e.id, e.next_slot, profile, &mut rng),
                        );
                        e.log.publish(observation);
                        e.next_slot += 1;
                        if shipped {
                            // The sampler task forwards it once it is back
                            // at its select, under the same scheduling.
                            let free = e.read_at.unwrap_or(now).max(now);
                            e.forward_at = Some(free + lateness(profile, &mut rng));
                        }
                    }
                    3 => {
                        e.forward_at = None;
                        send(e, now, true, &mut rng);
                    }
                    1 if e.read_at.is_none() => {
                        let late = lateness(profile, &mut rng);
                        let fired = e.deadline + late;
                        e.read_at = Some(fired + rng.within((1, 30)));
                        e.deadline = if late > TOKIO_LATE_MS {
                            fired + MACHINE_SAMPLE_INTERVAL_MS
                        } else {
                            e.deadline + MACHINE_SAMPLE_INTERVAL_MS
                        };
                    }
                    1 => {
                        e.read_at = None;
                        send(e, now, shipped, &mut rng);
                    }
                    _ => {
                        let (_, frame) = e.wire.pop_front().unwrap();
                        let sample: MachineSample = serde_json::from_slice(&frame).unwrap();
                        e.report.adopt_newer_readings(&sample);
                        match e.report.host.shared_memory.clone() {
                            Some(posted) => {
                                for _ in 0..2 {
                                    h.observe_census(e.id, e.uid, &posted, runner(now));
                                }
                            }
                            None => h.invalidate_member(e.id, "no observation yet"),
                        }
                        check(&mut h, now, &mut outcome);
                    }
                }
            }
        }

        #[test]
        fn phase_drift_and_stalls_still_warm_a_continuous_hour() {
            let profiles = [
                Profile {
                    name: "steady, reading well after each publication",
                    seed: 1,
                    phases: [2_500, 3_700],
                    collector_wake_ms: (0, 20),
                    census_ms: (20, 240),
                    late_per_mille: 0,
                    late_ms: (0, 0),
                    runner_ppm: 150,
                    reviewed_breaks: false,
                },
                Profile {
                    name: "phase astride the publication",
                    seed: 2,
                    phases: [130, 200],
                    collector_wake_ms: (0, 20),
                    census_ms: (20, 240),
                    late_per_mille: 0,
                    late_ms: (0, 0),
                    runner_ppm: -150,
                    reviewed_breaks: true,
                },
                Profile {
                    name: "every tick a little late, drifting through publication",
                    seed: 3,
                    phases: [4_000, 4_500],
                    collector_wake_ms: (0, 20),
                    census_ms: (20, 240),
                    late_per_mille: 1_000,
                    late_ms: (6, 12),
                    runner_ppm: 200,
                    reviewed_breaks: true,
                },
                Profile {
                    name: "compile load: multi-second stalls and a slow collector",
                    seed: 4,
                    phases: [1_000, 3_300],
                    collector_wake_ms: (0, 300),
                    census_ms: (40, 240),
                    late_per_mille: 30,
                    late_ms: (6, 2_500),
                    runner_ppm: -200,
                    reviewed_breaks: true,
                },
            ];
            for profile in &profiles {
                let outcome = deliver(profile, true);
                assert!(
                    outcome.resets.is_empty(),
                    "{}: {} resets, first {:?}",
                    profile.name,
                    outcome.resets.len(),
                    outcome.resets.first()
                );
                let warm_at = outcome.warm_at.expect(profile.name);
                assert!(
                    warm_at <= WINDOW_MS + 4 * PERIOD_MS,
                    "{}: warmed at {warm_at}",
                    profile.name
                );
                assert_eq!(outcome.standing, Some(PEAK), "{}", profile.name);

                let reviewed = deliver(profile, false);
                assert_eq!(
                    !reviewed.resets.is_empty(),
                    profile.reviewed_breaks,
                    "{}: reviewed carrier {:?}",
                    profile.name,
                    reviewed.resets.first()
                );
            }
        }
    }
}
