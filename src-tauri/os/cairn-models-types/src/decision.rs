use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MeasuredBy {
    Native,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecideCapabilities {
    pub measured_by: MeasuredBy,
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_segments: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_images: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_post_context_adapters: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl DecideCapabilities {
    pub fn measured(measured_by: MeasuredBy) -> Self {
        Self {
            measured_by,
            supports_segments: false,
            supports_images: false,
            supports_post_context_adapters: false,
        }
    }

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
