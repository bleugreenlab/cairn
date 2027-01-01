use cairn_fleet::models::testing::*;
use std::collections::BTreeSet;

pub(crate) async fn seed_catalog_placement(orch: &crate::orchestrator::Orchestrator, model: &str) {
    use cairn_models::types::catalog::VerbKind;
    let mut book = orch.fleet.models.book.lock().await;
    let mut deployment = acquirable("catalog-edit", model, &["catalog-box"], "catalog-box");
    deployment.verbs = BTreeSet::from([VerbKind::Complete, VerbKind::Session, VerbKind::Decide]);
    book.catalog
        .insert(deployment.deployment.clone(), deployment);
    book.pools.push(pool(&["catalog-box"]));
}
