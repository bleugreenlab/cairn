//! Which in-flight pure-verdict execution a new request may share.
//!
//! Coalescing hands one execution's outcome to every request asking the same
//! question. Content identity ([`CheckResultIdentity`]) settles that the
//! question is the same; it says nothing about where the answer may come from.
//! A request that demands a platform or a machine counts only an answer
//! produced under that demand, so it may join an execution only when every
//! placement that execution's leader can take is one the request would itself
//! accept. Otherwise it leads its own execution beside the first, which is why
//! an execution is addressed by its leader as well as its content.

use crate::seat;
use cairn_common::wire_vocabulary::CellPriority;
use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::sync::{oneshot, Notify};

use cairn_common::executor_protocol::{
    executor_names_match, CellOutcome, CellRequest, ExecutorSelector,
};

use super::RequestIdentity;
use cairn_domain::CheckResultIdentity;

/// One in-flight execution: the content it answers and the request leading it.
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

/// The placement clauses a request was submitted with, as coalescing reads
/// them. Every clause is one placement treats as hard, so an execution placed
/// under a weaker set may land somewhere the request would have refused.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlacementDemand {
    /// Lowercased platform families whose answer counts. Empty counts any.
    verdict_platforms: BTreeSet<String>,
    selector: Option<ExecutorSelector>,
    pinned_executor_id: Option<String>,
    avoided_executor_ids: BTreeSet<String>,
    /// A merge-queue lane's cell key. A merge-queue lane keeps an execution
    /// of its own: it carries its own cell pin and admission, and no other
    /// consumer's withdrawal may take it down (tenet 1547).
    merge_queue_lane: Option<String>,
}

impl PlacementDemand {
    pub fn of_merge_queue_attempt(request: &CellRequest) -> Self {
        Self {
            merge_queue_lane: Some(request.request_id.clone()),
            ..Self::of(request)
        }
    }

    pub fn of(request: &CellRequest) -> Self {
        Self {
            verdict_platforms: request
                .verdict_platforms
                .iter()
                .map(|platform| platform.to_ascii_lowercase())
                .collect(),
            selector: request
                .executor
                .clone()
                .filter(|selector| !selector.is_empty()),
            pinned_executor_id: request.pinned_executor_id.clone(),
            avoided_executor_ids: request.avoided_executor_ids.iter().cloned().collect(),
            merge_queue_lane: (request.placement_work_class
                == cairn_common::executor_protocol::PlacementWorkClass::MergeQueue)
                .then(|| request.affinity_key.clone().unwrap_or_default()),
        }
    }

    /// Whether every placement an execution submitted under `self` may take is
    /// one `wanted` also accepts.
    ///
    /// Judged from the leader's demand, never from where it happened to land:
    /// a subscriber may join before its leader is placed, and a leader that
    /// asked for anywhere is not bound to the platform a stricter subscriber
    /// needs. So a request with no demand joins anything, `os=linux` joins a
    /// leader that also demanded linux, and `os=macos` never joins a leader
    /// that may run on linux.
    pub fn meets(&self, wanted: &PlacementDemand) -> bool {
        let platforms = wanted.verdict_platforms.is_empty()
            || (!self.verdict_platforms.is_empty()
                && self.verdict_platforms.is_subset(&wanted.verdict_platforms));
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
        let merge_queue = self.merge_queue_lane == wanted.merge_queue_lane;
        platforms && pinned && avoided && selector && merge_queue
    }
}

/// Whether a machine `held` admits is necessarily one `wanted` admits.
///
/// Conservative where the answer needs the fleet: a leader that named a machine
/// does not meet a demand stated as an `os`, even when that machine runs it.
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
    let toolchains = wanted
        .required_toolchains
        .iter()
        .all(|toolchain| held.required_toolchains.contains(toolchain));
    let sandbox =
        !wanted.requires_macos_nested_sandbox_write || held.requires_macos_nested_sandbox_write;
    let containment = wanted.containment.is_none() || held.containment == wanted.containment;
    name && os && toolchains && sandbox && containment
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
        // A configured trust set is met by a leader narrowed inside it.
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
    pub waiter: oneshot::Sender<D>,
    pub priority: CellPriority,
    pub requesting_job_id: Option<String>,
    /// This request's own seat ([`seat::CheckSeat::seat`]). The execution
    /// waits in the seat of all its subscribers together ([`seat::Seat::of_all`]).
    pub seat: seat::Seat,
}

/// One shared execution. Its leader is the request its key names.
pub struct InFlightExecution<D, P> {
    /// What the leader was submitted to satisfy, which bounds who may join.
    pub demand: PlacementDemand,
    pub subscribers: HashMap<RequestIdentity, CoalescedSubscriber<D>>,
    pub publication: P,
}

/// Every coalesced execution in flight, and which one each subscriber waits on.
///
/// Keyed by content AND leader: one content identity may have several
/// executions in flight at once when their placement demands are incompatible,
/// such as one lane demanded on linux and another on macos.
pub struct InFlightRegistry<D, P> {
    pub by_key: HashMap<CoalescingKey, InFlightExecution<D, P>>,
    pub subscriber_keys: HashMap<RequestIdentity, CoalescingKey>,
}

impl<D, P: PublicationForRequest> InFlightRegistry<D, P> {
    /// Admit `identity` as a subscriber to `result`: onto an execution whose
    /// leader's demand meets `demand`, or onto a new one `leader` leads.
    /// Returns the execution's key and whether it was opened by this call.
    ///
    /// An execution with the same demand is preferred over a merely stricter
    /// one, so that the join is deterministic when several qualify.
    pub fn admit(
        &mut self,
        result: CheckResultIdentity,
        demand: &PlacementDemand,
        leader: &RequestIdentity,
        identity: RequestIdentity,
        subscriber: CoalescedSubscriber<D>,
    ) -> (CoalescingKey, bool) {
        let joinable = self
            .by_key
            .iter()
            .filter(|(key, execution)| key.result == result && execution.demand.meets(demand))
            .min_by_key(|(key, execution)| (execution.demand != *demand, key.leader.clone()))
            .map(|(key, _)| key.clone());
        let Some(key) = joinable else {
            let key = self.open(
                CoalescingKey::new(result, leader.clone()),
                demand.clone(),
                HashMap::from([(identity, subscriber)]),
            );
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

    /// The seat of the execution `leader` leads: that of every request it
    /// answers together ([`seat::Seat::of_all`]). `None` when it leads none.
    pub fn leader_seat(&self, leader: &RequestIdentity) -> Option<seat::Seat> {
        let (_, execution) = self.by_key.iter().find(|(key, _)| &key.leader == leader)?;
        seat::Seat::of_all(
            execution
                .subscribers
                .values()
                .map(|subscriber| subscriber.seat),
        )
    }

    /// Open the execution `key` names, indexing each of `subscribers` to it.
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

    pub fn detach(
        &mut self,
        identity: &RequestIdentity,
        mark_cancelling: impl FnOnce(&RequestIdentity),
    ) -> Option<SubscriberDetachment<D>> {
        let key = self.subscriber_keys.remove(identity)?;
        let execution = self.by_key.get_mut(&key)?;
        let removed = execution.subscribers.remove(identity);
        let remaining = execution.subscribers.len();
        // WHY: Keep an empty execution coalescible until its terminal outcome, since cancellation is asynchronous.
        let leader = if remaining == 0
            && !self.by_key.iter().any(|(candidate, other)| {
                candidate.leader == key.leader && !other.subscribers.is_empty()
            }) {
            mark_cancelling(&key.leader);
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
    /// The result came back from a durable write request, whose own driver
    /// delivers that request's consumer of the lane. Whoever records it again
    /// (the write wave) is not a consumer of the lane and delivers nothing.
    delivered_by_request: bool,
}

#[derive(Debug)]
struct PublicationState {
    id: String,
    request_identity: std::sync::OnceLock<RequestIdentity>,
    claimed: AtomicBool,
    published: AtomicBool,
    /// What the publisher recorded, so every coalesced sibling can name the same
    /// observation. Written before `published` is set and read after it is
    /// observed, so the release/acquire pair also publishes this value.
    observation: std::sync::Mutex<Option<cairn_domain::RecordedCheckObservation>>,
    notify: Notify,
}

pub struct PublicationGuard<G> {
    coordination: PublicationCoordination<G>,
    published: bool,
}

pub enum PublicationRole<G> {
    Publisher(PublicationGuard<G>),
    /// A sibling already recorded this verdict, and named the observation it
    /// wrote. `None` means it recorded nothing — the write failed, and the
    /// verdict stands without a durable row behind it.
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
    /// Declare this verdict recorded, naming the observation written for it so a
    /// coalesced sibling reports the same row rather than none.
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
        CellOutcome::FailedAfterExecution { diagnostic, .. } => CellOutcome::FailedAfterExecution {
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
            diagnostic: diagnostic.clone(),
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
