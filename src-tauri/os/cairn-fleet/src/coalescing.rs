use crate::seat::{self, Seat};
use crate::{
    callback_sink::lock_through_poison,
    execution_lifetime::{CancelCause, CellAccount, ExecutedRequest, CLAIMED_ATTEMPT_POLL_MS},
    placement_state::CheckDispatchPhase,
    purpose,
    runtime::FleetRuntime,
    unix_time_ms,
};
use cairn_common::requests::fenced_command_attempt;
use cairn_common::wire_vocabulary::{CellPriority, PlatformSpec};
use std::time::Duration;
use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::sync::{oneshot, watch, Notify};

use cairn_common::executor_protocol::{
    executor_names_match, CellOutcome, CellRequest, CellUnavailableReason, CrossVerdictTarget,
    ExecutorMessage, ExecutorSelector, ExecutorSubstrateState, PlacementWorkClass,
};

use super::RequestIdentity;
use cairn_domain::CheckResultIdentity;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CoalescingKey {
    pub result: CheckResultIdentity,
    pub leader: RequestIdentity,
}

impl CoalescingKey {
    pub fn new(result: CheckResultIdentity, leader: RequestIdentity) -> Self {
        Self { result, leader }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlacementDemand {
    verdict_platforms: BTreeSet<String>,
    cross_targets: BTreeSet<CrossVerdictTarget>,
    selector: Option<ExecutorSelector>,
    pinned_executor_id: Option<String>,
    avoided_executor_ids: BTreeSet<String>,
}

impl PlacementDemand {
    pub fn of(request: &CellRequest) -> Self {
        Self {
            verdict_platforms: request
                .verdict_platforms
                .iter()
                .map(|platform| platform.to_ascii_lowercase())
                .collect(),
            cross_targets: request.cross_verdict_targets.iter().cloned().collect(),
            selector: request
                .executor
                .clone()
                .filter(|selector| !selector.is_empty()),
            pinned_executor_id: request.pinned_executor_id.clone(),
            avoided_executor_ids: request.avoided_executor_ids.iter().cloned().collect(),
        }
    }

    pub fn meets(&self, wanted: &PlacementDemand) -> bool {
        let platforms = wanted.verdict_platforms.is_empty()
            || (!self.verdict_platforms.is_empty()
                && self.verdict_platforms.iter().all(|held| {
                    wanted
                        .verdict_platforms
                        .iter()
                        .any(|wanted| PlatformSpec::of(wanted).covers(PlatformSpec::of(held)))
                }));
        let pinned = wanted.pinned_executor_id.is_none()
            || self.pinned_executor_id == wanted.pinned_executor_id;
        let avoided = wanted
            .avoided_executor_ids
            .is_subset(&self.avoided_executor_ids);
        let selector = match (&self.selector, &wanted.selector) {
            (_, None) => true,
            (None, Some(_)) => false,
            (Some(held), Some(wanted)) => selector_meets(held, wanted),
        };
        platforms
            && self.cross_targets.is_subset(&wanted.cross_targets)
            && pinned
            && avoided
            && selector
    }
}

fn selector_meets(held: &ExecutorSelector, wanted: &ExecutorSelector) -> bool {
    let name = wanted.name.as_deref().is_none_or(|wanted| {
        held.name
            .as_deref()
            .is_some_and(|held| executor_names_match(held, wanted))
    });
    let os = wanted.os.as_deref().is_none_or(|wanted| {
        held.os
            .as_deref()
            .is_some_and(|held| held.eq_ignore_ascii_case(wanted))
    });
    let arch = wanted.arch.is_none() || held.arch == wanted.arch;
    let toolchains = wanted
        .required_toolchains
        .iter()
        .all(|toolchain| held.required_toolchains.contains(toolchain));
    let sandbox =
        !wanted.requires_macos_nested_sandbox_write || held.requires_macos_nested_sandbox_write;
    let containment = wanted.containment.is_none() || held.containment == wanted.containment;
    name && os && arch && toolchains && sandbox && containment
}

#[cfg(test)]
mod tests {
    use super::*;

    fn demand(platforms: &[&str], selector: Option<ExecutorSelector>) -> PlacementDemand {
        PlacementDemand {
            verdict_platforms: platforms.iter().map(|p| p.to_string()).collect(),
            selector,
            ..PlacementDemand::default()
        }
    }

    fn os(os: &str) -> Option<ExecutorSelector> {
        Some(ExecutorSelector {
            os: Some(os.into()),
            ..ExecutorSelector::default()
        })
    }

    #[test]
    fn cross_capable_waiter_can_join_native_but_not_the_reverse() {
        let native = demand(&["linux"], None);
        let mut cross = native.clone();
        cross.cross_targets.insert(CrossVerdictTarget {
            host_os: "macos".into(),
            triple: "aarch64-unknown-linux-gnu".into(),
            sysroot_digest: "digest".into(),
        });
        assert!(native.meets(&cross));
        assert!(!cross.meets(&native));
        assert!(cross.meets(&cross));
    }

    #[test]
    fn an_architecture_demand_is_met_only_by_a_leader_confined_to_it() {
        let any = demand(&["linux"], None);
        let x86 = demand(&["linux/x86_64"], None);
        let arm = demand(&["linux/aarch64"], None);
        assert!(x86.meets(&x86) && x86.meets(&any));
        assert!(!any.meets(&x86) && !arm.meets(&x86));
        let on = |arch: Option<&str>| {
            demand(
                &[],
                Some(ExecutorSelector {
                    os: Some("linux".into()),
                    arch: arch.map(str::to_string),
                    ..ExecutorSelector::default()
                }),
            )
        };
        assert!(on(Some("x86_64")).meets(&on(None)));
        assert!(!on(None).meets(&on(Some("x86_64"))));
        assert!(!on(Some("aarch64")).meets(&on(Some("x86_64"))));
    }

    #[test]
    fn no_demand_is_met_by_any_leader() {
        let none = PlacementDemand::default();
        assert!(demand(&["linux"], os("linux")).meets(&none));
    }

    #[test]
    fn a_platform_demand_is_met_only_by_a_leader_confined_to_it() {
        let linux = demand(&["linux"], os("linux"));
        let macos = demand(&["macos"], os("macos"));
        assert!(linux.meets(&linux));
        assert!(
            !linux.meets(&macos),
            "a linux lane never answers a macos demand"
        );
        assert!(
            !PlacementDemand::default().meets(&linux),
            "a leader that may land anywhere does not answer a platform demand"
        );
        assert!(
            !demand(&["macos", "linux"], None).meets(&macos),
            "a leader trusting two platforms may land on the one macos does not count"
        );
        assert!(linux.meets(&demand(&["macos", "linux"], None)));
    }

    #[test]
    fn a_selector_demand_is_met_only_by_a_selector_at_least_as_strict() {
        let configured = Some(ExecutorSelector {
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        });
        let narrowed = Some(ExecutorSelector {
            os: Some("Linux".into()),
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        });
        assert!(demand(&[], narrowed.clone()).meets(&demand(&[], configured.clone())));
        assert!(!demand(&[], configured).meets(&demand(&[], narrowed.clone())));
        assert!(demand(&[], narrowed).meets(&demand(&[], os("linux"))));

        let named = Some(ExecutorSelector {
            name: Some("fedora".into()),
            ..ExecutorSelector::default()
        });
        assert!(demand(&[], named.clone()).meets(&demand(&[], named.clone())));
        assert!(
            !demand(&[], named).meets(&demand(&[], os("linux"))),
            "a named leader's platform is the fleet's to say, so it is not assumed"
        );
    }

    #[test]
    fn avoidance_and_pins_are_hard_clauses() {
        let avoids = PlacementDemand {
            avoided_executor_ids: BTreeSet::from(["broken".to_string()]),
            ..PlacementDemand::default()
        };
        assert!(avoids.meets(&PlacementDemand::default()));
        assert!(!PlacementDemand::default().meets(&avoids));

        let pinned = PlacementDemand {
            pinned_executor_id: Some("home".into()),
            ..PlacementDemand::default()
        };
        assert!(pinned.meets(&pinned));
        assert!(!PlacementDemand::default().meets(&pinned));
    }
}

pub struct CoalescedSubscriber<D> {
    pub check_seat: Option<seat::CheckSeat>,
    pub manual_request_id: Option<String>,
    pub waiter: oneshot::Sender<D>,
    pub priority: CellPriority,
    pub requesting_job_id: Option<String>,
    pub seat: seat::Seat,
}

impl<D> CoalescedSubscriber<D> {
    fn answers(&self, manual_request_id: &str) -> bool {
        self.manual_request_id.as_deref() == Some(manual_request_id)
    }
}

pub struct InFlightExecution<D, P> {
    pub demand: PlacementDemand,
    pub subscribers: HashMap<RequestIdentity, CoalescedSubscriber<D>>,
    pub publication: P,
    claimed: bool,
    withdrawn: bool,
    held_behind: Vec<RequestIdentity>,
    open: watch::Sender<()>,
}

pub struct InFlightRegistry<D, P> {
    pub by_key: HashMap<CoalescingKey, InFlightExecution<D, P>>,
    pub subscriber_keys: HashMap<RequestIdentity, CoalescingKey>,
    pub(crate) requested_seats: HashMap<String, RequestedSeat>,
}

pub(crate) struct RequestedSeat {
    pub(crate) seat: seat::CheckSeat,
    pub(crate) claimed_in: Option<seat::CheckSeat>,
}

impl<D, P: PublicationForRequest> InFlightRegistry<D, P> {
    pub fn admit(
        &mut self,
        result: CheckResultIdentity,
        demand: &PlacementDemand,
        leader: &RequestIdentity,
        identity: RequestIdentity,
        subscriber: CoalescedSubscriber<D>,
    ) -> (CoalescingKey, bool) {
        let answering = |(key, execution): &(&CoalescingKey, &InFlightExecution<D, P>)| {
            key.result == result && execution.demand.meets(demand)
        };
        let joinable = self
            .by_key
            .iter()
            .filter(answering)
            .filter(|(_, execution)| !execution.withdrawn)
            .min_by_key(|(key, execution)| (execution.demand != *demand, key.leader.clone()))
            .map(|(key, _)| key.clone());
        let Some(key) = joinable else {
            // WHY: A withdrawn run's processes can outlive its cancel, so its replacement waits for
            // it to settle instead of running a second copy beside it.
            let held_behind = self
                .by_key
                .iter()
                .filter(answering)
                .map(|(key, _)| key.leader.clone())
                .collect();
            let key = self.open(
                CoalescingKey::new(result, leader.clone()),
                demand.clone(),
                HashMap::from([(identity, subscriber)]),
            );
            self.by_key
                .get_mut(&key)
                .expect("the execution was just opened")
                .held_behind = held_behind;
            return (key, true);
        };
        self.by_key
            .get_mut(&key)
            .expect("a joinable execution is in the registry it was found in")
            .subscribers
            .insert(identity.clone(), subscriber);
        self.subscriber_keys.insert(identity, key.clone());
        (key, false)
    }

    pub fn leader_seat(&self, leader: &RequestIdentity) -> Option<seat::Seat> {
        let (_, execution) = self.by_key.iter().find(|(key, _)| &key.leader == leader)?;
        seat::Seat::of_all(
            execution
                .subscribers
                .values()
                .map(|subscriber| subscriber.seat),
        )
    }

    pub fn open(
        &mut self,
        key: CoalescingKey,
        demand: PlacementDemand,
        subscribers: HashMap<RequestIdentity, CoalescedSubscriber<D>>,
    ) -> CoalescingKey {
        for identity in subscribers.keys() {
            self.subscriber_keys.insert(identity.clone(), key.clone());
        }
        let publication = P::for_request(key.leader.clone());
        self.by_key.insert(
            key.clone(),
            InFlightExecution {
                demand,
                subscribers,
                publication,
                claimed: false,
                withdrawn: false,
                held_behind: Vec::new(),
                open: watch::channel(()).0,
            },
        );
        key
    }
}

pub type SubscriberDetachment<D> = (
    usize,
    Option<CoalescedSubscriber<D>>,
    Option<RequestIdentity>,
);

impl<D, P> InFlightRegistry<D, P> {
    pub(crate) fn leaders_answering(&self, manual_request_id: &str) -> Vec<RequestIdentity> {
        self.by_key
            .iter()
            .filter(|(_, execution)| {
                execution
                    .subscribers
                    .values()
                    .any(|subscriber| subscriber.answers(manual_request_id))
            })
            .map(|(key, _)| key.leader.clone())
            .collect()
    }

    pub(crate) fn note_claimed(
        &mut self,
        leader: &RequestIdentity,
        seat_of_request: impl Fn(&str) -> Option<seat::CheckSeat>,
    ) {
        for execution in self
            .by_key
            .iter_mut()
            .filter(|(key, _)| &key.leader == leader)
            .map(|(_, execution)| execution)
        {
            execution.claimed = true;
            for request in execution
                .subscribers
                .values()
                .filter_map(|subscriber| subscriber.manual_request_id.as_ref())
            {
                if let Some(requested) = self.requested_seats.get_mut(request) {
                    let seat = seat_of_request(request).unwrap_or_else(|| requested.seat.clone());
                    requested.claimed_in = Some(seat);
                }
            }
        }
    }

    pub(crate) fn note_joined(&mut self, key: &CoalescingKey, manual_request_id: &str) {
        let claimed = self
            .by_key
            .get(key)
            .is_some_and(|execution| execution.claimed);
        if let Some(requested) = self.requested_seats.get_mut(manual_request_id) {
            requested.claimed_in = claimed.then(|| requested.seat.clone());
        }
    }

    pub(crate) fn set_requested_seat(&mut self, manual_request_id: &str, seat: &seat::CheckSeat) {
        if let Some(current) = self.requested_seats.get_mut(manual_request_id) {
            current.seat = seat.clone();
        }
        for subscriber in self
            .by_key
            .values_mut()
            .flat_map(|execution| execution.subscribers.values_mut())
            .filter(|subscriber| subscriber.answers(manual_request_id))
        {
            subscriber.seat = seat.seat();
            subscriber.check_seat = Some(seat.clone());
        }
    }

    pub fn leader_of(&self, identity: &RequestIdentity) -> Option<RequestIdentity> {
        let key = self.subscriber_keys.get(identity)?;
        self.by_key.contains_key(key).then(|| key.leader.clone())
    }

    pub fn subscriber_for_request(&self, request_id: &str) -> (Option<RequestIdentity>, usize) {
        let check_subscriber = check_subscriber_id(request_id);
        let subscriber = self
            .subscriber_keys
            .keys()
            .find(|(id, _)| id == request_id || *id == check_subscriber)
            .cloned();
        let others = subscriber
            .as_ref()
            .and_then(|identity| self.subscriber_keys.get(identity))
            .and_then(|key| self.by_key.get(key))
            .map_or(0, |execution| execution.subscribers.len().saturating_sub(1));
        (subscriber, others)
    }

    pub fn subscribers_of_leader(&self, identity: &RequestIdentity) -> usize {
        self.by_key
            .iter()
            .filter(|(key, _)| &key.leader == identity)
            .map(|(_, execution)| execution.subscribers.len())
            .sum()
    }

    pub fn take(&mut self, key: &CoalescingKey) -> Option<InFlightExecution<D, P>> {
        let execution = self.by_key.remove(key)?;
        for identity in execution.subscribers.keys() {
            self.subscriber_keys.remove(identity);
        }
        Some(execution)
    }

    pub fn holds_leader(&self, leader: &RequestIdentity) -> bool {
        self.by_key.keys().any(|key| &key.leader == leader)
    }

    pub fn set_withdrawn(&mut self, leader: &RequestIdentity, withdrawn: bool) {
        for (key, execution) in &mut self.by_key {
            if &key.leader == leader {
                execution.withdrawn = withdrawn;
            }
        }
    }

    fn runs_ahead_of(
        &self,
        leader: &RequestIdentity,
    ) -> Vec<(RequestIdentity, watch::Receiver<()>)> {
        self.by_key
            .iter()
            .filter(|(key, _)| &key.leader == leader)
            .flat_map(|(_, execution)| &execution.held_behind)
            .flat_map(|ahead| {
                self.by_key
                    .iter()
                    .filter(move |(key, _)| &key.leader == ahead)
                    .map(|(key, execution)| (key.leader.clone(), execution.open.subscribe()))
            })
            .collect()
    }

    pub fn detach(
        &mut self,
        identity: &RequestIdentity,
        mark_cancelling: impl FnOnce(&RequestIdentity),
    ) -> Option<SubscriberDetachment<D>> {
        let key = self.subscriber_keys.remove(identity)?;
        let execution = self.by_key.get_mut(&key)?;
        let removed = execution.subscribers.remove(identity);
        let remaining = execution.subscribers.len();
        // WHY: Cancellation is asynchronous, so an empty execution stays registered until its
        // terminal outcome: an identical request waits for that before it runs.
        let leader = if remaining == 0
            && !self.by_key.iter().any(|(candidate, other)| {
                candidate.leader == key.leader && !other.subscribers.is_empty()
            }) {
            mark_cancelling(&key.leader);
            self.set_withdrawn(&key.leader, true);
            Some(key.leader)
        } else {
            None
        };
        Some((remaining, removed, leader))
    }
}

impl<D, P> Default for InFlightRegistry<D, P> {
    fn default() -> Self {
        Self {
            by_key: HashMap::new(),
            subscriber_keys: HashMap::new(),
            requested_seats: HashMap::new(),
        }
    }
}

pub trait PublicationForRequest {
    fn for_request(identity: RequestIdentity) -> Self;
}

#[derive(Debug)]
pub struct PublicationCoordination<G> {
    state: Arc<PublicationState>,
    consumer: Option<Arc<G>>,
    delivered_by_request: bool,
}

#[derive(Debug)]
struct PublicationState {
    id: String,
    request_identity: std::sync::OnceLock<RequestIdentity>,
    claimed: AtomicBool,
    published: AtomicBool,
    observation: std::sync::Mutex<Option<cairn_domain::RecordedCheckObservation>>,
    notify: Notify,
}

pub struct PublicationGuard<G> {
    coordination: PublicationCoordination<G>,
    published: bool,
}

pub enum PublicationRole<G> {
    Publisher(PublicationGuard<G>),
    Published(Option<cairn_domain::RecordedCheckObservation>),
}

impl<G> PublicationCoordination<G> {
    pub fn for_subscriber(&self, consumer: Option<Arc<G>>) -> Self {
        Self {
            state: self.state.clone(),
            consumer,
            delivered_by_request: false,
        }
    }

    pub fn new() -> Self {
        Self {
            state: Arc::new(PublicationState {
                id: uuid::Uuid::new_v4().to_string(),
                request_identity: std::sync::OnceLock::new(),
                claimed: AtomicBool::new(false),
                published: AtomicBool::new(false),
                observation: std::sync::Mutex::new(None),
                notify: Notify::new(),
            }),
            consumer: None,
            delivered_by_request: false,
        }
    }

    pub fn already_published(observation: cairn_domain::RecordedCheckObservation) -> Self {
        let coordination = Self::new().delivered_by_durable_request();
        *coordination.state.observation.lock().unwrap() = Some(observation);
        coordination.state.published.store(true, Ordering::Release);
        coordination
    }

    pub fn delivered_by_durable_request(mut self) -> Self {
        self.delivered_by_request = true;
        self
    }

    pub fn is_delivered_by_durable_request(&self) -> bool {
        self.delivered_by_request
    }

    pub fn with_consumer_guard(mut self, guard: Arc<G>) -> Self {
        self.consumer = Some(guard);
        self
    }

    pub fn consumer_guard(&self) -> Option<Arc<G>> {
        self.consumer.clone()
    }

    pub fn id(&self) -> &str {
        &self.state.id
    }

    pub fn for_request(identity: RequestIdentity) -> Self {
        let publication = Self::new();
        let _ = publication.state.request_identity.set(identity);
        publication
    }

    pub fn request_identity(&self) -> Option<RequestIdentity> {
        self.state.request_identity.get().cloned()
    }

    pub async fn acquire(&self) -> PublicationRole<G> {
        loop {
            if self.state.published.load(Ordering::Acquire) {
                return PublicationRole::Published(self.state.observation.lock().unwrap().clone());
            }
            if self
                .state
                .claimed
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return PublicationRole::Publisher(PublicationGuard {
                    coordination: self.clone(),
                    published: false,
                });
            }
            self.state.notify.notified().await;
        }
    }
}

impl<G> PublicationGuard<G> {
    pub fn published(mut self, observation: Option<cairn_domain::RecordedCheckObservation>) {
        *self.coordination.state.observation.lock().unwrap() = observation;
        self.coordination
            .state
            .published
            .store(true, Ordering::Release);
        self.coordination.state.notify.notify_waiters();
        self.published = true;
    }
}

impl<G> Drop for PublicationGuard<G> {
    fn drop(&mut self) {
        if !self.published {
            self.coordination
                .state
                .claimed
                .store(false, Ordering::Release);
            self.coordination.state.notify.notify_waiters();
        }
    }
}

impl<G> Clone for PublicationCoordination<G> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            consumer: self.consumer.clone(),
            delivered_by_request: self.delivered_by_request,
        }
    }
}

impl<G> Default for PublicationCoordination<G> {
    fn default() -> Self {
        Self::new()
    }
}

impl<G> PublicationForRequest for PublicationCoordination<G> {
    fn for_request(identity: RequestIdentity) -> Self {
        PublicationCoordination::for_request(identity)
    }
}

pub fn restamp_outcome(outcome: &CellOutcome, identity: &RequestIdentity) -> CellOutcome {
    match outcome {
        CellOutcome::Completed {
            exit_code,
            output,
            timed_out,
            metadata,
            mutation_delta,
            sandbox_denials,
            tracked_modifications,
            ..
        } => CellOutcome::Completed {
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
            exit_code: *exit_code,
            output: output.clone(),
            timed_out: *timed_out,
            metadata: metadata.clone(),
            mutation_delta: mutation_delta.clone(),
            sandbox_denials: sandbox_denials.clone(),
            tracked_modifications: tracked_modifications.clone(),
            node_scratch: None,
        },
        CellOutcome::FailedAfterExecution {
            diagnostic,
            started_at_unix_ms,
            ..
        } => CellOutcome::FailedAfterExecution {
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
            diagnostic: diagnostic.clone(),
            started_at_unix_ms: *started_at_unix_ms,
        },
        CellOutcome::StorageFailure {
            stage,
            kind,
            diagnostic,
            slot_retired,
            evidence,
            ..
        } => CellOutcome::StorageFailure {
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
            stage: *stage,
            kind: *kind,
            diagnostic: diagnostic.clone(),
            slot_retired: *slot_retired,
            evidence: evidence.clone(),
        },
        CellOutcome::Cancelled { .. } => CellOutcome::Cancelled {
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
        },
        CellOutcome::Unavailable { reason, diagnostic } => CellOutcome::Unavailable {
            reason: reason.clone(),
            diagnostic: diagnostic.clone(),
        },
    }
}

const CHECK_SUBSCRIBER_SUFFIX: &str = ":check";

pub fn check_subscriber(request: &CellRequest) -> RequestIdentity {
    (
        check_subscriber_id(&request.request_id),
        check_subscriber_id(&request.attempt_id),
    )
}

pub fn check_subscriber_id(id: &str) -> String {
    format!("{id}{CHECK_SUBSCRIBER_SUFFIX}")
}

pub fn check_subscriber_origin(id: &str) -> Option<&str> {
    id.strip_suffix(CHECK_SUBSCRIBER_SUFFIX)
}

pub type FleetInFlight<H> = InFlightRegistry<
    CoalescedDelivery<H>,
    PublicationCoordination<crate::check_adoptions::CheckConsumerGuard<H>>,
>;

pub struct CoalescedCellOutcome<H> {
    pub outcome: CellOutcome,
    pub publication: PublicationCoordination<crate::check_adoptions::CheckConsumerGuard<H>>,
    pub account: crate::execution_lifetime::CellAccount,
}

impl<H> Clone for CoalescedCellOutcome<H> {
    fn clone(&self) -> Self {
        Self {
            outcome: self.outcome.clone(),
            publication: self.publication.clone(),
            account: self.account.clone(),
        }
    }
}

pub type CoalescedDelivery<H> = Result<CoalescedCellOutcome<H>, CoalescedWaitError>;

#[derive(Debug, Clone, PartialEq)]
pub enum CoalescedWaitError {
    Refused(Box<CellOutcome>),
    Cancelled(CancelCause),
    Held(String),
    LeaderVanished,
    Orphaned,
}

impl CoalescedWaitError {
    pub fn refused(outcome: CellOutcome) -> Self {
        Self::Refused(Box::new(outcome))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeatSubscriber {
    request_id: String,
    attempt_id: String,
    seat: Seat,
    check_seat: Option<seat::CheckSeat>,
    manual_request_id: Option<String>,
}

impl SeatSubscriber {
    pub(crate) fn seat_of_request(&self, manual_request_id: &str) -> Option<seat::CheckSeat> {
        (self.manual_request_id.as_deref() == Some(manual_request_id))
            .then(|| self.check_seat.clone())
            .flatten()
    }
}

pub struct SeatSnapshot {
    pub seat: Seat,
    pub subscribers: Vec<SeatSubscriber>,
}

impl From<Seat> for SeatSnapshot {
    fn from(seat: Seat) -> Self {
        Self {
            seat,
            subscribers: Vec::new(),
        }
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub(crate) fn run_ahead_of(&self, leader: &RequestIdentity) -> Option<RequestIdentity> {
        self.in_flight
            .lock()
            .unwrap()
            .runs_ahead_of(leader)
            .into_iter()
            .map(|(ahead, _)| ahead)
            .min()
    }

    pub fn seat_snapshot(&self, identity: &RequestIdentity) -> SeatSnapshot {
        let registry = self.in_flight.lock().unwrap();
        let seat = registry.leader_seat(identity).unwrap_or(Seat::Ordinary);
        let mut subscribers = registry
            .by_key
            .iter()
            .find(|(key, _)| &key.leader == identity)
            .into_iter()
            .flat_map(|(_, execution)| &execution.subscribers)
            .map(|((request_id, attempt_id), subscriber)| SeatSubscriber {
                request_id: request_id.clone(),
                attempt_id: attempt_id.clone(),
                seat: subscriber.seat,
                check_seat: subscriber.check_seat.clone(),
                manual_request_id: subscriber.manual_request_id.clone(),
            })
            .collect::<Vec<_>>();
        subscribers.sort_unstable_by(|a, b| {
            (&a.request_id, &a.attempt_id).cmp(&(&b.request_id, &b.attempt_id))
        });
        SeatSnapshot { seat, subscribers }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn on_reseat_waiting_for_test(&self, arrived: std::sync::mpsc::Sender<()>) {
        *self.reseat_waiting_probe.lock().unwrap() = Some(arrived);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn on_reseat_decision_for_test(
        &self,
        arrived: std::sync::mpsc::Sender<()>,
        released: std::sync::mpsc::Receiver<()>,
    ) {
        *self.reseat_decision_probe.lock().unwrap() = Some((arrived, released));
    }

    pub fn reseat_leader(&self, leader: &RequestIdentity, room_refused: impl FnOnce(Vec<String>)) {
        let Some(entry_id) = self
            .queue
            .with_entry_by_identity(leader, |entry| entry.id.clone())
        else {
            return;
        };
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(arrived) = self.reseat_waiting_probe.lock().unwrap().take() {
            let _ = arrived.send(());
        }
        let connections = self.connections.lock();
        let mut placing = self.placing.lock().unwrap();
        if !placing.core.contains(&entry_id) {
            return;
        }
        let snapshot = self.seat_snapshot(leader);
        let seat = snapshot.seat;
        placing.seat_reads += 1;
        let read = placing.seat_reads;
        let refusals = self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
            if !self.queue.set_seat(&entry_id, snapshot, read, now) {
                return Default::default();
            }
            core.set_seat(&entry_id, seat, now, &mut admit)
        });
        if !refusals.is_empty() {
            room_refused(refusals);
        }
    }
}

#[cfg(test)]
mod registry_tests {
    use super::*;

    #[test]
    fn result_identity_preserves_project_and_check_namespaces() {
        assert_ne!(
            CheckResultIdentity::new("project-a", "check", "input"),
            CheckResultIdentity::new("project-b", "check", "input")
        );
        assert_ne!(
            CheckResultIdentity::new("project", "check-a", "input"),
            CheckResultIdentity::new("project", "check-b", "input")
        );
    }

    fn admit_request(
        registry: &mut FleetInFlight<()>,
        request: &CellRequest,
    ) -> (CoalescingKey, bool) {
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let (waiter, _) = oneshot::channel();
        registry.admit(
            CheckResultIdentity::new("project", "check", "input"),
            &PlacementDemand::of(request),
            &identity,
            identity.clone(),
            CoalescedSubscriber {
                check_seat: None,
                manual_request_id: None,
                waiter,
                priority: request.priority,
                requesting_job_id: request.requesting_job_id.clone(),
                seat: crate::seat::Seat::Ordinary,
            },
        )
    }

    fn check_request_on(id: &str, os: Option<&str>) -> CellRequest {
        let mut request = crate::testing::targeted_request("linux");
        request.executor = None;
        request.verdict_platforms.clear();
        request.request_id = id.into();
        request.attempt_id = format!("{id}-attempt");
        if let Some(os) = os {
            request.executor = Some(ExecutorSelector {
                os: Some(os.into()),
                ..ExecutorSelector::default()
            });
            request.verdict_platforms = vec![os.into()];
        }
        request
    }

    #[test]
    fn requests_demanding_different_platforms_lead_separate_executions() {
        let mut registry = FleetInFlight::<()>::default();
        let linux = check_request_on("linux", Some("linux"));
        let macos = check_request_on("macos", Some("macos"));
        let (linux_key, linux_opened) = admit_request(&mut registry, &linux);
        let (macos_key, macos_opened) = admit_request(&mut registry, &macos);

        assert!(linux_opened && macos_opened, "neither joins the other");
        assert_ne!(linux_key, macos_key);
        assert_eq!(linux_key.result, macos_key.result);
        assert_eq!(registry.by_key.len(), 2);
        for (key, request) in [(&linux_key, &linux), (&macos_key, &macos)] {
            let execution = &registry.by_key[key];
            assert_eq!(
                key.leader,
                (request.request_id.clone(), request.attempt_id.clone()),
                "each request leads the execution it waits on"
            );
            assert_eq!(execution.demand, PlacementDemand::of(request));
            assert_eq!(execution.subscribers.len(), 1);
        }

        let (joined, opened) =
            admit_request(&mut registry, &check_request_on("macos-2", Some("macos")));
        assert!(!opened);
        assert_eq!(joined, macos_key);
    }

    #[test]
    fn shared_publication_identity_tracks_the_actual_execution_not_its_content() {
        let mut registry = FleetInFlight::<()>::default();
        let linux = check_request_on("linux-leader", Some("linux"));
        let (linux_key, _) = admit_request(&mut registry, &linux);
        let linux_publication = registry.by_key[&linux_key].publication.clone();
        let (joined, opened) = admit_request(
            &mut registry,
            &check_request_on("linux-follower", Some("linux")),
        );
        assert!(!opened);
        assert_eq!(
            linux_publication.id(),
            registry.by_key[&joined].publication.id()
        );
        let (macos_key, opened) = admit_request(
            &mut registry,
            &check_request_on("macos-leader", Some("macos")),
        );
        assert!(opened);
        assert_ne!(
            linux_publication.id(),
            registry.by_key[&macos_key].publication.id()
        );
        registry.by_key.remove(&linux_key);
        let (retry_key, opened) = admit_request(&mut registry, &linux);
        assert!(opened);
        assert_ne!(
            linux_publication.id(),
            registry.by_key[&retry_key].publication.id(),
            "even an identical request retry is a new publication"
        );
    }

    #[test]
    fn requests_without_a_platform_demand_still_coalesce() {
        let mut registry = FleetInFlight::<()>::default();
        let (first_key, first_opened) =
            admit_request(&mut registry, &check_request_on("first", None));
        let (second_key, second_opened) =
            admit_request(&mut registry, &check_request_on("second", None));
        assert!(first_opened);
        assert!(!second_opened);
        assert_eq!(first_key, second_key);
        assert_eq!(registry.by_key.len(), 1);
        assert_eq!(registry.by_key[&first_key].subscribers.len(), 2);

        let mut pinned_first = FleetInFlight::<()>::default();
        let (linux_key, _) =
            admit_request(&mut pinned_first, &check_request_on("linux", Some("linux")));
        let (anywhere_key, anywhere_opened) =
            admit_request(&mut pinned_first, &check_request_on("anywhere", None));
        assert!(!anywhere_opened);
        assert_eq!(anywhere_key, linux_key);
        let (_, linux_opened) =
            admit_request(&mut registry, &check_request_on("linux", Some("linux")));
        assert!(linux_opened);
    }
}

// WHY: unboxed, because one is built per settlement and cloned per subscriber, so boxing would
// only add an allocation.
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
pub enum LeaderSettlement {
    Settled {
        outcome: CellOutcome,
        account: CellAccount,
    },
    Vanished,
}

impl From<CellOutcome> for LeaderSettlement {
    fn from(outcome: CellOutcome) -> Self {
        Self::Settled {
            outcome,
            account: CellAccount::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "outcome")]
pub enum CancelOutcome {
    Stopping,
    Released { remaining: usize },
    Unknown,
}

pub enum Detachment {
    Retired { leader: RequestIdentity },
    Released { remaining: usize },
    Unknown,
}

pub struct CoalescedLeaderCompletionGuard<H: Send + 'static> {
    pub pool: Arc<FleetRuntime<H>>,
    pub leader: RequestIdentity,
    pub work_class: PlacementWorkClass,
    pub keys: Vec<CoalescingKey>,
    pub runner_context_id: Option<String>,
    pub armed: bool,
}

impl<H: Send + 'static> CoalescedLeaderCompletionGuard<H> {
    pub fn disarm(&mut self) {
        self.armed = false;
    }
}

fn unfinished_leader_line(
    leader: &RequestIdentity,
    work_class: PlacementWorkClass,
    machine: Option<&str>,
    panicking: bool,
) -> String {
    let ending = if panicking {
        "its task panicked; the panic is logged just before this line"
    } else {
        "its task was dropped unfinished, as a runtime shutting down drops the tasks on it"
    };
    let machine = machine.map_or_else(
        || "no machine reported running it".to_string(),
        |machine| format!("last reported running on {machine}"),
    );
    format!(
        "coalesced {} leader {leader:?} ended without publishing a terminal outcome: {ending}; \
         {machine}; its subscribers are told it vanished",
        work_class.as_str()
    )
}

impl<H: Send + 'static> Drop for CoalescedLeaderCompletionGuard<H> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        lock_through_poison(&self.pool.cancelled_leaders).remove(&self.leader);
        lock_through_poison(&self.pool.coalesced_leaders).remove(&self.leader);
        lock_through_poison(&self.pool.preparing_leaders).remove(&self.leader);
        if let Some(id) = &self.runner_context_id {
            self.pool.end_runner_context(id);
        }
        let machine = self
            .pool
            .queue
            .binding_of(&self.leader)
            .and_then(|(executor_id, _)| self.pool.executor_public_name(&executor_id))
            .or_else(|| self.pool.machine_last_running(&self.leader));
        log::error!(
            "{}",
            unfinished_leader_line(
                &self.leader,
                self.work_class,
                machine.as_deref(),
                std::thread::panicking(),
            )
        );
        if lock_through_poison(&self.pool.purposes).end_unconfirmed(
            &self.leader,
            purpose::UnconfirmedReason::LeaderVanished,
            unix_time_ms(),
        ) {
            self.pool.purpose_quiesced.notify_waiters();
        }
        let settlement = if !std::thread::panicking() {
            self.pool
                .left_running_attempt(&self.leader)
                .map(|left_running| LeaderSettlement::Settled {
                    outcome: self.pool.stopped_outcome(
                        left_running.stopped_at_ms,
                        &self.leader,
                        Some(&left_running.executor_id),
                    ),
                    account: CellAccount {
                        left_running: Some(left_running),
                        ..CellAccount::default()
                    },
                })
                .unwrap_or(LeaderSettlement::Vanished)
        } else {
            LeaderSettlement::Vanished
        };
        for key in &self.keys {
            self.pool
                .complete_coalesced_for_leader(key, settlement.clone());
        }
    }
}

type FleetExecution<H> = InFlightExecution<
    CoalescedDelivery<H>,
    PublicationCoordination<crate::check_adoptions::CheckConsumerGuard<H>>,
>;

impl<H: Send + 'static> FleetRuntime<H> {
    // WHY: reached from the leader's completion guard during an unwind, so its locks recover from
    // poison rather than panicking a second time.
    pub fn complete_coalesced_for_leader(
        self: &Arc<Self>,
        key: &CoalescingKey,
        settlement: impl Into<LeaderSettlement>,
    ) -> bool {
        let settlement = settlement.into();
        let Some(execution) = self.take_coalesced(key) else {
            return false;
        };
        let drained = self.release_drained_leader(&key.leader);
        self.send_coalesced(execution, &settlement);
        if drained {
            self.leader_settled(&key.leader, &settlement);
        }
        true
    }

    fn take_coalesced(self: &Arc<Self>, key: &CoalescingKey) -> Option<FleetExecution<H>> {
        lock_through_poison(&self.in_flight).take(key)
    }

    fn send_coalesced(
        self: &Arc<Self>,
        execution: FleetExecution<H>,
        settlement: &LeaderSettlement,
    ) {
        for (identity, subscriber) in execution.subscribers {
            let delivery = match settlement {
                LeaderSettlement::Settled { outcome, account } => Ok(CoalescedCellOutcome {
                    outcome: restamp_outcome(outcome, &identity),
                    publication: execution
                        .publication
                        .for_subscriber(self.take_check_consumer_guard(&identity)),
                    account: account.clone(),
                }),
                LeaderSettlement::Vanished => {
                    drop(self.take_check_consumer_guard(&identity));
                    Err(CoalescedWaitError::LeaderVanished)
                }
            };
            let _ = subscriber.waiter.send(delivery);
        }
    }

    fn release_drained_leader(self: &Arc<Self>, leader: &RequestIdentity) -> bool {
        let leader_still_active = lock_through_poison(&self.in_flight).holds_leader(leader);
        if !leader_still_active {
            lock_through_poison(&self.coalesced_leaders).remove(leader);
        }
        !leader_still_active
    }

    fn leader_settled(self: &Arc<Self>, leader: &RequestIdentity, settlement: &LeaderSettlement) {
        if matches!(settlement, LeaderSettlement::Settled { account, .. } if account.left_running.is_none())
        {
            self.check_leader_completed(leader);
        }
    }

    pub fn detach_coalesced_subscriber(
        self: &Arc<Self>,
        identity: &RequestIdentity,
        on_behalf: Option<CancelCause>,
    ) -> Detachment {
        self.detach_coalesced_waiter(identity, on_behalf.map(CoalescedWaitError::Cancelled))
    }

    pub(crate) fn detach_coalesced_waiter(
        self: &Arc<Self>,
        identity: &RequestIdentity,
        outcome: Option<CoalescedWaitError>,
    ) -> Detachment {
        let held = matches!(&outcome, Some(CoalescedWaitError::Held(_)));
        drop(self.take_check_consumer_guard(identity));
        let (leader, (remaining, removed, leader_to_cancel)) = {
            let mut registry = self.in_flight.lock().unwrap();
            let Some(leader) = registry.leader_of(identity) else {
                return Detachment::Unknown;
            };
            let Some(detached) = registry.detach(identity, |leader| {
                if held {
                    return;
                }
                // WHY: Whoever consumes the retirement reads its cause next, so the cause is
                // recorded first.
                if let Some(CoalescedWaitError::Cancelled(cause)) = outcome.clone() {
                    self.cancel_causes
                        .lock()
                        .unwrap()
                        .record(leader.clone(), cause);
                }
                self.cancelled_leaders
                    .lock()
                    .unwrap()
                    .insert(leader.clone());
            }) else {
                return Detachment::Unknown;
            };
            (leader, detached)
        };
        if let (Some(outcome), Some(subscriber)) = (outcome, removed) {
            let _ = subscriber.waiter.send(Err(outcome));
        }
        let Some(leader) = leader_to_cancel else {
            self.reseat_leader(&leader, |machines| {
                self.note_dispatch_room_refusals(machines)
            });
            return Detachment::Released { remaining };
        };
        if held {
            return Detachment::Retired { leader };
        }
        if self.runner_stop.at().is_some() && self.adoption_owner(&leader).is_some() {
            self.cancelled_leaders.lock().unwrap().remove(&leader);
            self.cancel_causes.lock().unwrap().take(&leader);
            self.in_flight.lock().unwrap().set_withdrawn(&leader, false);
            return Detachment::Released { remaining };
        }
        self.retirements.notify_waiters();
        let owner = self
            .queue
            .claimed_binding_of(&leader)
            .map(|(executor_id, generation)| (executor_id, generation, leader.clone()));
        if let Some((executor_id, generation, (request_id, attempt_id))) = owner {
            let _ = self.send_to(
                &executor_id,
                generation,
                ExecutorMessage::Cancel {
                    request_id,
                    attempt_id,
                },
            );
        }
        Detachment::Retired { leader }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckDispatch {
    pub phase: CheckDispatchPhase,
    pub joined: Option<String>,
}

pub struct CoalescedSubscriberDropGuard<H: Send + 'static> {
    pub pool: Arc<FleetRuntime<H>>,
    pub identity: RequestIdentity,
    pub armed: bool,
}

impl<H: Send + 'static> CoalescedSubscriberDropGuard<H> {
    pub fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<H: Send + 'static> Drop for CoalescedSubscriberDropGuard<H> {
    fn drop(&mut self) {
        if self.armed {
            self.pool.detach_coalesced_subscriber(&self.identity, None);
        }
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    fn coalesced_leader(&self, identity: &RequestIdentity) -> Option<RequestIdentity> {
        self.in_flight.lock().unwrap().leader_of(identity)
    }

    pub async fn await_withdrawn_runs(&self, leader: &RequestIdentity) -> Option<ExecutedRequest> {
        let mut ahead = self.in_flight.lock().unwrap().runs_ahead_of(leader);
        if ahead.is_empty() {
            return None;
        }
        let ended = async {
            let mut told = HashMap::new();
            loop {
                ahead.retain(|(_, open)| open.has_changed().is_ok());
                for (run, _) in &ahead {
                    self.repeat_cancel_on_a_new_link(run, &mut told);
                }
                let Some((_, open)) = ahead.first_mut() else {
                    return;
                };
                let _ = tokio::time::timeout(
                    Duration::from_millis(CLAIMED_ATTEMPT_POLL_MS),
                    open.changed(),
                )
                .await;
            }
        };
        tokio::select! {
            biased;
            () = self.retired(leader) => {
                let mut executed: ExecutedRequest = CellOutcome::Cancelled {
                    request_id: leader.0.clone(),
                    attempt_id: leader.1.clone(),
                }
                .into();
                executed.account.cancel_cause = self.cancel_causes.lock().unwrap().take(leader);
                Some(executed)
            }
            stopped_at = self.runner_stop.stopped() => {
                Some(self.stopped_outcome(stopped_at, leader, None).into())
            }
            () = ended => None,
        }
    }

    // WHY: A cancel sent into a dropped link is lost, and the machine still runs the work when it
    // returns on a new generation.
    fn repeat_cancel_on_a_new_link(
        &self,
        run: &RequestIdentity,
        told: &mut HashMap<RequestIdentity, (String, u64)>,
    ) {
        let Some(binding) = self.queue.claimed_binding_of(run) else {
            return;
        };
        if told.get(run) == Some(&binding) {
            return;
        }
        let sent = self.send_to(
            &binding.0,
            binding.1,
            ExecutorMessage::Cancel {
                request_id: run.0.clone(),
                attempt_id: run.1.clone(),
            },
        );
        if sent.is_ok() {
            told.insert(run.clone(), binding);
        }
    }

    pub fn check_dispatch_phase(&self, subscriber: &RequestIdentity) -> Option<CheckDispatch> {
        let leader = self.coalesced_leader(subscriber)?;
        let own =
            check_subscriber_origin(&subscriber.0).is_some_and(|request_id| request_id == leader.0);
        let (phase, owner) = self.request_dispatch_state(&leader)?;
        Some(CheckDispatch {
            phase,
            joined: (!own).then(|| owner.unwrap_or_else(|| "another request".to_string())),
        })
    }

    pub fn request_dispatch_phase(&self, identity: &RequestIdentity) -> Option<CheckDispatchPhase> {
        self.request_dispatch_state(identity)
            .map(|(phase, _)| phase)
    }

    pub fn cancel_request(self: &Arc<Self>, request_id: &str) -> CancelOutcome {
        self.cancel_request_with_cause(request_id, CancelCause::OperatorRetracted)
    }

    pub fn cancel_request_with_cause(
        self: &Arc<Self>,
        request_id: &str,
        cause: CancelCause,
    ) -> CancelOutcome {
        let (subscriber, remaining_after) = self
            .in_flight
            .lock()
            .unwrap()
            .subscriber_for_request(request_id);
        if self.request_is_publishing(request_id) {
            return CancelOutcome::Unknown;
        }
        if let Some(identity) = subscriber {
            let joiner = self
                .purpose_joiners
                .lock()
                .unwrap()
                .iter()
                .find(|(_, (_, subscribers))| subscribers.contains(&identity))
                .map(|(item, _)| item.clone());
            if let Some(item) = joiner {
                self.retire_item(&item, cause);
                return match remaining_after {
                    0 => CancelOutcome::Stopping,
                    remaining => CancelOutcome::Released { remaining },
                };
            }
            return match self.detach_coalesced_subscriber(&identity, Some(cause.clone())) {
                Detachment::Retired { leader } => {
                    self.purposes
                        .lock()
                        .unwrap()
                        .retire(&leader, unix_time_ms());
                    CancelOutcome::Stopping
                }
                Detachment::Released { remaining } => CancelOutcome::Released { remaining },
                Detachment::Unknown => CancelOutcome::Unknown,
            };
        }
        let Some(identity) = self.queue.attempt_identity_of(request_id) else {
            return CancelOutcome::Unknown;
        };
        let others_waiting = self
            .in_flight
            .lock()
            .unwrap()
            .subscribers_of_leader(&identity);
        if others_waiting > 0 {
            return CancelOutcome::Released {
                remaining: others_waiting,
            };
        }
        self.purposes
            .lock()
            .unwrap()
            .retire(&identity, unix_time_ms());
        self.retire_item(&identity, cause);
        CancelOutcome::Stopping
    }

    // WHY: The filing job attributes fenced commands for placement, but operator requests own their lifetime.
    pub fn cancel_job_requests(self: &Arc<Self>, job_id: &str, cause: CancelCause) -> usize {
        let subscribers: Vec<_> = self
            .in_flight
            .lock()
            .unwrap()
            .by_key
            .values()
            .flat_map(|execution| execution.subscribers.iter())
            .filter(|(identity, subscriber)| {
                fenced_command_attempt(&identity.0).is_none()
                    && subscriber.requesting_job_id.as_deref() == Some(job_id)
                    && cause.ends_job_work_at(subscriber.priority)
            })
            .map(|(identity, _)| identity.clone())
            .collect();
        let subscriber_count = subscribers.len();
        for identity in subscribers {
            self.detach_coalesced_subscriber(&identity, Some(cause.clone()));
        }

        let coalesced_leaders = self.coalesced_leaders.lock().unwrap().clone();
        let pending: Vec<_> = self
            .queue
            .bindings_for_job(job_id, |priority| cause.ends_job_work_at(priority))
            .into_iter()
            .filter(|(identity, _, _)| {
                fenced_command_attempt(&identity.0).is_none()
                    && !coalesced_leaders.contains(identity)
            })
            .map(|((request_id, attempt_id), executor_id, generation)| {
                (request_id, attempt_id, executor_id, generation)
            })
            .collect();
        subscriber_count
            + pending
                .into_iter()
                .filter(|(request_id, attempt_id, executor_id, generation)| {
                    self.cancel_causes
                        .lock()
                        .unwrap()
                        .record((request_id.clone(), attempt_id.clone()), cause.clone());
                    self.send_to(
                        executor_id,
                        *generation,
                        ExecutorMessage::Cancel {
                            request_id: request_id.clone(),
                            attempt_id: attempt_id.clone(),
                        },
                    )
                    .is_ok()
                })
                .count()
    }

    pub async fn await_coalesced(
        self: &Arc<Self>,
        identity: RequestIdentity,
        wait_horizon_unix_ms: u64,
        mut rx: oneshot::Receiver<CoalescedDelivery<H>>,
    ) -> CoalescedDelivery<H> {
        let mut guard = CoalescedSubscriberDropGuard {
            pool: self.clone(),
            identity: identity.clone(),
            armed: true,
        };
        let mut execution_started = false;
        let delivery = loop {
            let now = unix_time_ms();
            if self
                .coalesced_leader(&identity)
                .and_then(|leader| self.leader_substrate_hold(&leader))
                .is_some_and(|hold| hold.state == ExecutorSubstrateState::ExecutionRunning)
            {
                execution_started = true;
            }
            let remaining = wait_horizon_unix_ms.saturating_sub(now);
            if !execution_started && remaining == 0 {
                let substrate =
                    self.leader_deadline_evidence(self.coalesced_leader(&identity).as_ref());
                let refusal = CoalescedWaitError::refused(CellOutcome::Unavailable {
                    diagnostic: format!(
                        "cell subscriber deadline elapsed with {:?}; last progress at {}",
                        substrate.state, substrate.last_progress_unix_ms
                    ),
                    reason: CellUnavailableReason::Deadline {
                        host_pressure: None,
                        substrate: Some(substrate),
                    },
                });
                self.detach_coalesced_waiter(&identity, Some(refusal));
                break rx.await;
            }
            let wait = if execution_started {
                Duration::from_millis(250)
            } else {
                Duration::from_millis(remaining.clamp(1, 250))
            };
            if let Ok(delivery) = tokio::time::timeout(wait, &mut rx).await {
                break delivery;
            }
        };
        guard.disarm();
        delivery.unwrap_or_else(|_| {
            log::error!(
                "coalesced result channel for {identity:?} closed with nothing sent; \
                 every path that removes a waiter answers it first, so this is a bug"
            );
            Err(CoalescedWaitError::Orphaned)
        })
    }
}

#[cfg(test)]
mod leader_completion_tests {
    use super::*;
    use crate::testing::result_identity;

    fn debt_key() -> crate::purpose::PurposeKey {
        crate::purpose::PurposeKey::main_cadence("project", "rust-tests", "linux")
    }

    #[test]
    fn a_vanished_leader_settles_before_a_grant_and_leaves_its_debt_after() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let guard = |leader: &RequestIdentity| CoalescedLeaderCompletionGuard {
            pool: fleet.clone(),
            leader: leader.clone(),
            work_class: PlacementWorkClass::AgentSessions,
            keys: Vec::new(),
            runner_context_id: None,
            armed: true,
        };
        let before: RequestIdentity = ("before".into(), "a".into());
        fleet
            .purposes
            .lock()
            .unwrap()
            .admit(debt_key(), before.clone(), 10);
        drop(guard(&before));
        assert!(fleet.purpose_debts().is_empty());
        assert!(!fleet
            .purposes
            .lock()
            .unwrap()
            .is_live_holder(&debt_key(), &before));

        let after: RequestIdentity = ("after".into(), "a".into());
        {
            let mut registry = fleet.purposes.lock().unwrap();
            registry.admit(debt_key(), after.clone(), 20);
            registry.dispatched(&after, "remote-x", 2, 21);
        }
        drop(guard(&after));
        let debts = fleet.purpose_debts();
        assert_eq!(debts.len(), 1);
        assert_eq!(
            debts[0].confirmation,
            purpose::Confirmation::Unconfirmed {
                since_unix_ms: debts[0].retired_at_unix_ms,
                reason: purpose::UnconfirmedReason::LeaderVanished,
            }
        );
    }

    #[tokio::test]
    async fn dropped_coalesced_leader_publishes_terminal_outcome() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let leader = ("leader".to_string(), "attempt".to_string());
        let key = CoalescingKey::new(result_identity(), leader.clone());
        let (tx, rx) = oneshot::channel();
        {
            let mut registry = pool.in_flight.lock().unwrap();
            registry.open(
                key.clone(),
                PlacementDemand::default(),
                HashMap::from([(
                    leader.clone(),
                    CoalescedSubscriber {
                        check_seat: None,
                        manual_request_id: None,
                        waiter: tx,
                        priority: CellPriority::ReviewCheck,
                        requesting_job_id: None,
                        seat: crate::seat::Seat::Ordinary,
                    },
                )]),
            );
        }
        pool.coalesced_leaders
            .lock()
            .unwrap()
            .insert(leader.clone());
        pool.cancelled_leaders
            .lock()
            .unwrap()
            .insert(leader.clone());

        drop(CoalescedLeaderCompletionGuard {
            pool: pool.clone(),
            leader: leader.clone(),
            work_class: PlacementWorkClass::ReviewChecks,
            keys: vec![key.clone()],
            runner_context_id: None,
            armed: true,
        });

        assert_eq!(
            rx.await.unwrap().err(),
            Some(CoalescedWaitError::LeaderVanished)
        );
        assert!(!pool.in_flight.lock().unwrap().by_key.contains_key(&key));
        assert!(!pool.coalesced_leaders.lock().unwrap().contains(&leader));
        assert!(!pool.cancelled_leaders.lock().unwrap().contains(&leader));
        assert!(!pool.preparing_leaders.lock().unwrap().contains_key(&leader));
    }

    #[tokio::test]
    async fn a_leader_that_panics_holding_the_registry_still_releases_its_subscribers() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let leader = ("leader".to_string(), "attempt".to_string());
        let key = CoalescingKey::new(result_identity(), leader.clone());
        let (tx, rx) = oneshot::channel();
        pool.in_flight.lock().unwrap().open(
            key.clone(),
            PlacementDemand::default(),
            HashMap::from([(
                leader.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: None,
                    seat: crate::seat::Seat::Ordinary,
                },
            )]),
        );
        let guard = CoalescedLeaderCompletionGuard {
            pool: pool.clone(),
            leader: leader.clone(),
            work_class: PlacementWorkClass::ReviewChecks,
            keys: vec![key.clone()],
            runner_context_id: None,
            armed: true,
        };
        let registry_owner = pool.clone();
        let unwound = std::thread::spawn(move || {
            let _guard = guard;
            let _held = registry_owner.in_flight.lock().unwrap();
            panic!("the leader panicked holding the registry");
        })
        .join();

        assert!(unwound.is_err(), "the leader's thread panicked");
        assert!(pool.in_flight.is_poisoned());
        assert_eq!(
            rx.await.unwrap().err(),
            Some(CoalescedWaitError::LeaderVanished)
        );
        assert!(!lock_through_poison(&pool.in_flight)
            .by_key
            .contains_key(&key));
    }

    #[tokio::test]
    async fn old_leader_completion_cannot_complete_a_recycled_result_key() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let leader_a = ("leader-a".to_string(), "attempt-a".to_string());
        let key = CoalescingKey::new(result_identity(), leader_a.clone());
        let subscriber_a = ("subscriber-a".to_string(), "attempt-a".to_string());
        let (tx_a, _rx_a) = oneshot::channel();
        {
            let mut registry = pool.in_flight.lock().unwrap();
            registry.open(
                key.clone(),
                PlacementDemand::default(),
                HashMap::from([(
                    subscriber_a.clone(),
                    CoalescedSubscriber {
                        check_seat: None,
                        manual_request_id: None,
                        waiter: tx_a,
                        priority: CellPriority::ReviewCheck,
                        requesting_job_id: None,
                        seat: crate::seat::Seat::Ordinary,
                    },
                )]),
            );
        }
        pool.coalesced_leaders
            .lock()
            .unwrap()
            .insert(leader_a.clone());
        let guard_a = CoalescedLeaderCompletionGuard {
            pool: pool.clone(),
            leader: leader_a,
            work_class: PlacementWorkClass::ReviewChecks,
            keys: vec![key.clone()],
            runner_context_id: None,
            armed: true,
        };

        pool.detach_coalesced_subscriber(&subscriber_a, None);

        let leader_b = ("leader-b".to_string(), "attempt-b".to_string());
        let subscriber_b = ("subscriber-b".to_string(), "attempt-b".to_string());
        let key_b = CoalescingKey::new(result_identity(), leader_b.clone());
        let (tx_b, mut rx_b) = oneshot::channel();
        {
            let mut registry = pool.in_flight.lock().unwrap();
            registry.open(
                key_b.clone(),
                PlacementDemand::default(),
                HashMap::from([(
                    subscriber_b.clone(),
                    CoalescedSubscriber {
                        check_seat: None,
                        manual_request_id: None,
                        waiter: tx_b,
                        priority: CellPriority::ReviewCheck,
                        requesting_job_id: None,
                        seat: crate::seat::Seat::Ordinary,
                    },
                )]),
            );
        }
        pool.coalesced_leaders
            .lock()
            .unwrap()
            .insert(leader_b.clone());

        drop(guard_a);

        {
            let registry = pool.in_flight.lock().unwrap();
            assert!(!registry.by_key.contains_key(&key));
            assert!(registry.by_key.contains_key(&key_b));
        }
        assert!(tokio::time::timeout(Duration::from_millis(10), &mut rx_b)
            .await
            .is_err());

        let completed = CellOutcome::Cancelled {
            request_id: leader_b.0.clone(),
            attempt_id: leader_b.1.clone(),
        };
        assert!(pool.complete_coalesced_for_leader(&key_b, completed.clone()));
        assert_eq!(
            rx_b.await.unwrap().unwrap().outcome,
            restamp_outcome(&completed, &subscriber_b)
        );
    }
}

#[cfg(test)]
mod subscriber_tests;

#[cfg(test)]
mod publication_guard_tests {
    use super::*;

    #[tokio::test]
    async fn dropped_publication_guard_transfers_ownership() {
        let coordination = PublicationCoordination::<()>::new();
        let PublicationRole::Publisher(first) = coordination.acquire().await else {
            panic!("first subscriber should publish");
        };
        drop(first);
        let PublicationRole::Publisher(second) = coordination.acquire().await else {
            panic!("publication ownership should transfer");
        };
        let recorded = cairn_domain::RecordedCheckObservation {
            id: "obs-published".to_string(),
            number: 1,
            ran_at: 1,
            environment_fingerprint: "env".to_string(),
            executor_id: None,
            reusable: true,
        };
        second.published(Some(recorded.clone()));
        let PublicationRole::Published(carried) = coordination.acquire().await else {
            panic!("a published verdict must be reported as published");
        };
        assert_eq!(
            carried,
            Some(recorded),
            "a coalesced sibling must learn which observation the publisher wrote"
        );
    }
}
