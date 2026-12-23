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

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecideCapabilities {
    pub measured_by: MeasuredBy,
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_segments: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_images: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub supports_post_context_adapters: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_codecs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_frames: Vec<String>,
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
            segment_codecs: Vec::new(),
            segment_frames: Vec::new(),
        }
    }

    pub fn needs_unmet(&self, needs: &DecideNeeds<'_>) -> Vec<String> {
        let mut unmet: Vec<String> = [
            (
                needs.segments || needs.segment_codec.is_some() || needs.segment_frame.is_some(),
                self.supports_segments,
                "supportsSegments",
            ),
            (needs.images, self.supports_images, "supportsImages"),
            (
                needs.adapters,
                self.supports_post_context_adapters,
                "supportsPostContextAdapters",
            ),
        ]
        .into_iter()
        .filter(|(needed, supported, _)| *needed && !supported)
        .map(|(_, _, flag)| flag.to_string())
        .collect();
        if self.supports_segments {
            for (asked, listed, field) in [
                (needs.segment_codec, &self.segment_codecs, "segmentCodecs"),
                (needs.segment_frame, &self.segment_frames, "segmentFrames"),
            ] {
                let Some(asked) = asked else { continue };
                if !listed.iter().any(|value| value == asked) {
                    let lists = if listed.is_empty() {
                        "none".to_string()
                    } else {
                        listed.join(", ")
                    };
                    unmet.push(format!("'{asked}' in {field} (it lists {lists})"));
                }
            }
        }
        unmet
    }

    pub fn supported_inputs(&self) -> Vec<String> {
        let formats: Vec<String> = [
            ("codecs", &self.segment_codecs),
            ("frames", &self.segment_frames),
        ]
        .into_iter()
        .filter(|(_, listed)| !listed.is_empty())
        .map(|(word, listed)| format!("{word} {}", listed.join(", ")))
        .collect();
        let segments = if formats.is_empty() {
            "segments".to_string()
        } else {
            format!("segments [{}]", formats.join("; "))
        };
        [
            (self.supports_segments, segments),
            (self.supports_images, "images".to_string()),
            (self.supports_post_context_adapters, "adapters".to_string()),
        ]
        .into_iter()
        .filter(|(supported, _)| *supported)
        .map(|(_, word)| word)
        .collect()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DecideNeeds<'a> {
    pub segments: bool,
    pub images: bool,
    pub adapters: bool,
    pub segment_codec: Option<&'a str>,
    pub segment_frame: Option<&'a str>,
}

impl DecideNeeds<'_> {
    pub fn any(&self) -> bool {
        self.segments
            || self.images
            || self.adapters
            || self.segment_codec.is_some()
            || self.segment_frame.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_segment_codec_or_frame_must_be_one_the_offer_lists() {
        let silent = DecideCapabilities {
            supports_segments: true,
            ..DecideCapabilities::measured(MeasuredBy::Logprobs)
        };
        let listing = DecideCapabilities {
            segment_codecs: vec!["codec-a".into(), "codec-b".into()],
            segment_frames: vec!["frame/1".into()],
            ..silent.clone()
        };
        let asking = |codec, frame| DecideNeeds {
            segments: true,
            segment_codec: codec,
            segment_frame: frame,
            ..DecideNeeds::default()
        };
        assert!(listing
            .needs_unmet(&asking(Some("codec-b"), Some("frame/1")))
            .is_empty());
        assert!(silent.needs_unmet(&asking(None, None)).is_empty());
        assert_eq!(
            listing.needs_unmet(&asking(Some("codec-c"), Some("frame/2"))),
            [
                "'codec-c' in segmentCodecs (it lists codec-a, codec-b)",
                "'frame/2' in segmentFrames (it lists frame/1)"
            ]
        );
        assert_eq!(
            silent.needs_unmet(&asking(Some("codec-a"), None)),
            ["'codec-a' in segmentCodecs (it lists none)"]
        );

        let frame_alone = DecideNeeds {
            segment_frame: Some("frame/1"),
            ..DecideNeeds::default()
        };
        assert!(frame_alone.any());
        assert_eq!(
            DecideCapabilities::measured(MeasuredBy::Native).needs_unmet(&frame_alone),
            ["supportsSegments"]
        );
        assert_eq!(
            listing.supported_inputs(),
            ["segments [codecs codec-a, codec-b; frames frame/1]"]
        );
        assert_eq!(silent.supported_inputs(), ["segments"]);
    }
}
