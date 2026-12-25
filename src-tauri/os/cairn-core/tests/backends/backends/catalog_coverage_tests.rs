use cairn_models::types::catalog::{CLAUDE_FAMILY_BACKEND, PROVIDER_CATALOG};

#[test]
fn a_backend_exists_for_every_catalog_entry() {
    let default_backend = cairn_core::internal::backends::backend_for_name(None);
    for entry in PROVIDER_CATALOG {
        let backend = cairn_core::internal::backends::backend_for_name(Some(entry.key.as_ref()));
        if entry.key == CLAUDE_FAMILY_BACKEND {
            continue;
        }
        assert_ne!(
            backend.name(),
            default_backend.name(),
            "catalog entry {} has no backend of its own",
            entry.key
        );
    }
}
