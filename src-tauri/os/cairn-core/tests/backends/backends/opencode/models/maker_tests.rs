use cairn_core::internal::backends::opencode::models::{maker, MAKERS};
use cairn_models::types::identity::identity;

#[test]
fn go_makers_agree_with_the_identity_table() {
    for (prefix, expected) in MAKERS {
        let first_party: Vec<_> = identity()
            .models()
            .filter(|model| model.id.starts_with(prefix) && model.maker.is_some())
            .collect();
        assert!(!first_party.is_empty(), "{prefix}");
        for model in first_party {
            assert_eq!(model.maker.as_deref(), Some(*expected), "{}", model.id);
            assert_eq!(maker(&model.id).as_deref(), Some(*expected));
        }
    }
}
