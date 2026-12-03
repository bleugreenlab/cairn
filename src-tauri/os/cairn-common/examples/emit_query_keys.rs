//! Emit the read-target split vocabulary from the live resource registry.
//! Regenerate the frontend's committed copy with `bun run gen:query-keys`.
fn main() {
    println!(
        "{}",
        serde_json::to_string_pretty(&cairn_common::query::query_keys())
            .expect("query keys always serialize")
    );
}
