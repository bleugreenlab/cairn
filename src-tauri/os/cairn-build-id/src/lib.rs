pub const IMPLEMENTATION_ID: &str = env!("CAIRN_CHECK_IMPLEMENTATION_ID");

pub const CHECK_SEMANTICS_ID: &str = env!("CAIRN_CHECK_SEMANTICS_ID");

pub fn install() {
    cairn_checkenv::set_implementation_identity(IMPLEMENTATION_ID);
    cairn_checkenv::set_check_semantics_identity(CHECK_SEMANTICS_ID);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn install_hands_checkenv_the_build_scripts_identities() {
        install();
        assert_eq!(cairn_checkenv::implementation_identity(), IMPLEMENTATION_ID);
        assert_eq!(
            cairn_checkenv::check_semantics_identity(),
            CHECK_SEMANTICS_ID
        );
        assert!(
            IMPLEMENTATION_ID.starts_with("source-v1:"),
            "{IMPLEMENTATION_ID}"
        );
        assert!(
            CHECK_SEMANTICS_ID.starts_with("semantics-v1:"),
            "{CHECK_SEMANTICS_ID}"
        );
        install();
    }
}
