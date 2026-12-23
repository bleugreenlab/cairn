use super::*;

pub(super) fn cadence_lane(
    purposes: &purpose::PurposeRegistry,
    identity: &RequestIdentity,
) -> Option<(String, String)> {
    purposes
        .live_key_of(identity)
        .and_then(|key| key.main_cadence_lane())
        .map(|(check, platform)| (check.to_string(), platform.to_string()))
}

#[cfg(test)]
mod input_contract_tests {
    use super::*;
    #[test]
    fn only_the_live_main_cadence_holder_supplies_restart_inputs() {
        let mut purposes = purpose::PurposeRegistry::default();
        let main = ("main".to_string(), "attempt".to_string());
        let review = ("review".to_string(), "attempt".to_string());
        assert_eq!(cadence_lane(&purposes, &review), None);
        let key = cairn_fleet::purpose::PurposeKey::main_cadence("p", "rust-tests", "linux");
        purposes.admit(key.clone(), main.clone(), 0);
        assert_eq!(
            cadence_lane(&purposes, &main),
            Some(("rust-tests".into(), "linux".into()))
        );
        assert_eq!(cadence_lane(&purposes, &review), None);
        purposes.admit(key, review.clone(), 1);
        assert_eq!(
            cadence_lane(&purposes, &main),
            None,
            "a displaced holder is not a live cadence input"
        );
    }
}
