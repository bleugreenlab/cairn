use super::Fleet;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

pub(crate) use cairn_fleet::purpose::{is_regeneration_owner, merge_queue_lane_purpose};
pub(crate) use cairn_fleet::purpose::{
    Admission, DebtChange, PurposeDebtView, PurposeRegistry, RegenerationLease,
};
pub use cairn_fleet::purpose::{
    Confirmation, DebtPlacement, DebtRowState, ItemPhase, PurposeDebtRow, RetirementCause,
    UnconfirmedReason,
};

pub(crate) use cairn_fleet::purpose::RegenerationOwner;
pub use cairn_fleet::purpose::{default_wait_horizon_unix_ms, BlockedQuestion};
pub(super) use cairn_fleet::purpose::{PurposeAdmissionGuard, PurposeGate};

pub(super) fn record_check_interruptions<'a>(
    db: &'a LocalDb,
    claim: &'a cairn_core_base::storage::check_lane_adoptions::Claim,
    checks: &'a [String],
) -> futures_util::future::BoxFuture<'a, Result<(), String>> {
    Box::pin(crate::execution::checks_main::record_adoption_interruptions(db, claim, checks))
}

pub(crate) trait PurposeFleetInternal2 {
    fn attach_purpose_debt_journal(&self, db: Arc<LocalDb>);
}

impl PurposeFleetInternal2 for Fleet {
    fn attach_purpose_debt_journal(&self, db: Arc<LocalDb>) {
        self.start_check_adoption_journal(db, record_check_interruptions);
    }
}
