// WHY: cargo reruns this crate's tests when its manifest changes, so the cairn-models facet check runs here too.
#[path = "../../cairn-models/tests/support/facet_graph.rs"]
mod facet_graph;

#[test]
fn the_public_models_facet_keeps_its_boundary() {
    facet_graph::assert_public_facet(env!("CARGO_MANIFEST_DIR"));
}
