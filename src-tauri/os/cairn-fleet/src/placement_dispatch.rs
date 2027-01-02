mod account;
mod assignment;
mod departure;
mod dispatch;
mod facts;
mod figure;
mod horizon;
mod join;
mod machine_events;
mod offers;
mod refigure;
mod wording;

#[cfg(test)]
mod candidate_assembly_tests;
#[cfg(test)]
#[path = "dispatcher_properties.rs"]
mod dispatcher_properties;
#[cfg(test)]
mod parked_tests;
#[cfg(test)]
mod room_short_tests;
#[cfg(test)]
mod shared_grant_tests;
#[cfg(test)]
mod tests;

pub use account::{account_rows, AccountRows, MachineRow, ParkedRequest};
pub use assignment::Placement;
pub use departure::{HomeReturn, JoinedDispatcher, PendingSharedGrant};
pub use dispatch::{abandon_shared_assignment, Admit};
pub use facts::{
    away_for_now, clears_with_time, epoch, hard_key_facts, needs_nesting, offered_repository,
    placement_facts, preferred_here, Epoch,
};
pub use figure::{FigureCandidate, FigureRequest, Figured};
pub use horizon::{entry_holds, horizon_outcome, horizon_rows};
pub use join::{PlacementJoinHost, PlacementJoinScope, NO_COLOCATED_EXECUTOR};
pub(crate) use offers::OfferTimings;
pub use offers::{
    OfferAnswer, OfferProbe, OfferProbeBlocked, PlacementIngressScope, PlacementOffer,
    PlacementOfferObserver, PlacementOfferScope, OFFER_ANSWER_TIMEOUT_MS,
};
pub use refigure::{Refigure, RefigureScope, RefigureWork};
pub(crate) use refigure::{RefigureQueue, SnapshotCallback};
pub use wording::{
    describe_room_short, drain_sentence, room_short_reason, standing_shortfall, standing_words,
};

#[cfg(test)]
use account::{kept_off, KeptOff};
#[cfg(test)]
use dispatch::release_headroom;
#[cfg(test)]
use facts::pinned_interactive_compile;
#[cfg(test)]
use figure::{figure_candidate, FiguredCandidate};
#[cfg(test)]
use horizon::horizon_outcome_with_budget;
#[cfg(test)]
use join::{JoinedPlacement, PlacementJoin};
#[cfg(test)]
use offers::OfferSend;
#[cfg(test)]
use refigure::RefigureRunner;
#[cfg(test)]
use wording::home_room_sentence;
