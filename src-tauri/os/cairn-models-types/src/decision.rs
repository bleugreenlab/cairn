//! How a decision's probabilities were measured.
//!
//! It lives in the facet's vocabulary rather than beside the answer types
//! (`cairn_domain::decision`, which re-exports it) because an offer declares
//! it: a `decide` offer states what its answers measure
//! ([`crate::catalog::Verb::Decide`]), and that is a fact of the deployment,
//! not of the wire carrying it. One wire can carry either: System One serves a
//! decision model's own probabilities and, on a server that reads a chat
//! model out over it, that model's next-token logprobs.

use std::fmt;

use serde::{Deserialize, Serialize};

/// How an answer's probabilities were measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MeasuredBy {
    /// A decision model's own probabilities over the answers. Calibrated by
    /// the provider.
    Native,
    /// A chat model's next-token log-probabilities over a closed set of answer
    /// labels, renormalized. A measurement, but not calibrated.
    Logprobs,
}

impl MeasuredBy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Logprobs => "logprobs",
        }
    }
}

impl fmt::Display for MeasuredBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
