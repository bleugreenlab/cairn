use super::*;

#[doc(hidden)]
pub trait CheckAdoptionsFleetInternal {
    fn remove_machine_for_check_adoption_test(&self, executor_id: &str, evidence: &str);
}

impl CheckAdoptionsFleetInternal for Fleet {
    fn remove_machine_for_check_adoption_test(&self, executor_id: &str, evidence: &str) {
        self.settle_purpose_debts_for_lost_machine(executor_id, evidence);
    }
}
