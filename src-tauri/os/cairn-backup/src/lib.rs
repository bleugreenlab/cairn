pub mod backup;
pub mod installation_move;
pub mod teardown;

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_test_identity() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        if let Some(code) = cairn_core_base::backup::compact_helper::dispatch() {
            std::process::exit(code);
        }
    }
}
