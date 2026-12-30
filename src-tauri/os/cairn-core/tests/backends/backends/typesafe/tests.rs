use cairn_core::internal::backends::typesafe::assemble;
pub use cairn_core::internal::backends::typesafe::testing::*;
use cairn_models::types::catalog::{DiscoveredModel, Wire};
fn ids(models: &[DiscoveredModel]) -> Vec<&str> {
    models.iter().map(|model| model.id.as_str()).collect()
}
#[test]
fn the_listing_adds_an_unknown_alias_beside_the_declared_ids() {
    let (models, error) = assemble(Some(Ok(LISTING.to_string())));
    assert_eq!(error, None);
    assert_eq!(
        ids(&models),
        [
            "jev-1.14.0",
            "jev-1.13.0",
            "jev-latest",
            "jev-preview",
            "jev-next"
        ]
    );
    let next = models.last().unwrap();
    assert_eq!(next.serves.as_ref().unwrap()[0].wire, Wire::SystemOne);
    assert_eq!(next.pricing, None, "an undeclared alias claims no price");
    assert_eq!(next.description.as_deref(), Some("Next."));
}
#[test]
fn a_failed_listing_keeps_the_declared_models_and_says_why() {
    let (models, error) = assemble(Some(Err(
        cairn_models::discovery::DiscoveryFailure::settled(
            "TypeSafe rejected the API key (HTTP 401): bad key",
        ),
    )));
    assert_eq!(models.len(), 4);
    assert_eq!(
        error.as_ref().map(|error| error.message.as_str()),
        Some("TypeSafe rejected the API key (HTTP 401): bad key")
    );

    let (models, error) = assemble(Some(Ok("<html>".to_string())));
    assert_eq!(models.len(), 4);
    assert!(error
        .unwrap()
        .message
        .starts_with("unreadable TypeSafe model listing"));
}
