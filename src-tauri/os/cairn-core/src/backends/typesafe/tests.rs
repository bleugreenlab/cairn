use cairn_models::types::catalog::{DiscoveredModel, Wire};

use super::assemble;

/// TypeSafe's documented `GET /v1/models` reply, with a second alias this
/// build does not declare.
pub(crate) const LISTING: &str = r#"{"models": [
    {"description": "General-purpose system one model.", "name": "jev-latest", "release_date": "2026-09-15"},
    {"description": "Next.", "name": "jev-next", "release_date": "2026-11-01"}
]}"#;

fn ids(models: &[DiscoveredModel]) -> Vec<&str> {
    models.iter().map(|model| model.id.as_str()).collect()
}

/// The listing confirms the key and adds the alias this build does not know,
/// unpriced, beside the declared ones; a declared alias it also lists is not
/// repeated.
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

/// A rejected key or an unreadable listing keeps the declared models and
/// says why.
#[test]
fn a_failed_listing_keeps_the_declared_models_and_says_why() {
    let (models, error) = assemble(Some(Err(
        "TypeSafe rejected the API key (HTTP 401): bad key".to_string(),
    )));
    assert_eq!(models.len(), 4);
    assert_eq!(
        error.as_deref(),
        Some("TypeSafe rejected the API key (HTTP 401): bad key")
    );

    let (models, error) = assemble(Some(Ok("<html>".to_string())));
    assert_eq!(models.len(), 4);
    assert!(error
        .unwrap()
        .starts_with("unreadable TypeSafe model listing"));
}
