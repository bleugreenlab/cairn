pub mod benchmarks;
pub mod catalog;
pub mod decision;
pub mod drain;
pub mod embedding;
pub mod identity;
pub mod image;
pub mod pool;
pub mod provider_id;
pub mod speech;
pub mod subscription;
pub mod supply;
pub mod tokenizers;
pub mod usage;

pub use provider_id::ApiProvider;

pub fn inference_container_name(deployment: &str, rank: usize) -> String {
    let id: String = deployment
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    format!("cairn-{id}-r{rank}")
}
