mod base;
#[cfg(test)]
mod export;
mod graph;
mod history;
mod lexical;

pub use base::*;
pub use graph::*;
pub use history::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomError(pub String);

impl std::fmt::Display for BloomError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BloomError {}

fn nonnegative(v: f64) -> bool {
    v.is_finite() && v >= 0.0
}

#[cfg(test)]
mod incremental;
#[cfg(test)]
mod replay_tests;
