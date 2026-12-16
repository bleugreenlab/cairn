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

/// What a `decide` offer can do: how its answers are measured, and which of
/// the inputs only some System One servers take it accepts. Each flag is a
/// fact of the deployment's server, not of the model or the wire: a vision
/// model behind a decide route that takes no `images` does not accept them.
/// The flags default to false and are left out when false, so an offer that
/// declares none reads exactly as one from before they existed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecideCapabilities {
    pub measured_by: MeasuredBy,
    /// It builds and caches state segments (`POST /v1/segments`) and takes a
    /// state that names them.
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_segments: bool,
    /// It takes a top-level `images` list that every question sees.
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_images: bool,
    /// It answers under a named post-context adapter, per call or per
    /// question.
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_post_context_adapters: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl DecideCapabilities {
    /// An offer measured as `measured_by` that takes none of the optional
    /// inputs.
    pub fn measured(measured_by: MeasuredBy) -> Self {
        Self {
            measured_by,
            supports_segments: false,
            supports_images: false,
            supports_post_context_adapters: false,
        }
    }

    /// The catalog flag of each input `needs` asks for that this offer does
    /// not declare, in a fixed order. Empty means it can take the call.
    pub fn needs_unmet(&self, needs: &DecideNeeds) -> Vec<&'static str> {
        [
            (needs.segments, self.supports_segments, "supportsSegments"),
            (needs.images, self.supports_images, "supportsImages"),
            (
                needs.adapters,
                self.supports_post_context_adapters,
                "supportsPostContextAdapters",
            ),
        ]
        .into_iter()
        .filter(|(needed, supported, _)| *needed && !supported)
        .map(|(_, _, flag)| flag)
        .collect()
    }

    /// The optional inputs it takes, as short words (`segments, images,
    /// adapters`); empty when none.
    pub fn supported_inputs(&self) -> Vec<&'static str> {
        [
            (self.supports_segments, "segments"),
            (self.supports_images, "images"),
            (self.supports_post_context_adapters, "adapters"),
        ]
        .into_iter()
        .filter(|(supported, _)| *supported)
        .map(|(_, word)| word)
        .collect()
    }
}

/// Which optional inputs one decision call carries, so an offer that cannot
/// take one of them is passed over before anything is sent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DecideNeeds {
    pub segments: bool,
    pub images: bool,
    pub adapters: bool,
}

impl DecideNeeds {
    pub fn any(&self) -> bool {
        self.segments || self.images || self.adapters
    }
}
