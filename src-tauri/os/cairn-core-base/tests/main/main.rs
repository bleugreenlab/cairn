ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}

mod backup_destination;
mod keychain_items;
mod quiesce;
mod resource_support;
mod threads;
