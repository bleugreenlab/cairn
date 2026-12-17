// WHY: this copy runs the facet-boundary check under this crate's scoped test
// run, so a manifest change here re-runs it.
#[path = "../../cairn-models/tests/support/facet_graph.rs"]
mod facet_graph;

#[test]
fn the_public_models_facet_keeps_its_boundary() {
    facet_graph::assert_public_facet(env!("CARGO_MANIFEST_DIR"));
}
