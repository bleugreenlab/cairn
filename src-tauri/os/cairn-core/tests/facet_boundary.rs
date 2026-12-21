// WHY: the facet's own check runs here too so a change to this crate's manifest re-runs it.
#[path = "../../cairn-models/tests/support/facet_graph.rs"]
mod facet_graph;

#[test]
fn the_public_models_facet_keeps_its_boundary() {
    facet_graph::assert_public_facet(env!("CARGO_MANIFEST_DIR"));
}
