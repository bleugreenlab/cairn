fn main() {
    println!(
        "{}",
        serde_json::to_string_pretty(&cairn_common::query::query_keys())
            .expect("query keys always serialize")
    );
}
