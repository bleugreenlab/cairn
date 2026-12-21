use serde::{Deserialize, Serialize};

use crate::wire_vocabulary::PrepareStep;

// WHY: start scripts and executors of other builds parse this exact marker, so changing an event's
// shape needs a new version.
pub const START_EVENT_MARKER: &str = "cairn-inference-event/1 ";

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum FetchFailure {
    Transfer,
    Checksum,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum FallbackReason {
    Unreachable,
    Transfer,
    Busy,
    Checksum,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "event",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum StartEvent {
    FetchPlan {
        rank: u32,
        files: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bytes: Option<u64>,
    },
    FetchBegin {
        rank: u32,
        file: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    FetchFallback {
        rank: u32,
        file: String,
        from: String,
        reason: FallbackReason,
    },
    FetchProgress {
        rank: u32,
        file: String,
        bytes: u64,
    },
    FetchEnd {
        rank: u32,
        file: String,
        bytes: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    FetchFailed {
        rank: u32,
        file: String,
        reason: FetchFailure,
    },
    Cached {
        rank: u32,
        file: String,
        bytes: u64,
    },
    LocalBegin {
        rank: u32,
        file: String,
    },
    Found {
        rank: u32,
        file: String,
        bytes: u64,
        from: String,
    },
    PrepareBegin {
        rank: u32,
        step: PrepareStep,
    },
    PrepareEnd {
        rank: u32,
        step: PrepareStep,
        cached: bool,
    },
    EngineStart {
        rank: u32,
    },
}

impl StartEvent {
    pub fn from_line(line: &str) -> Option<Self> {
        let json = line
            .trim_end_matches(['\r', '\n'])
            .strip_prefix(START_EVENT_MARKER)?;
        serde_json::from_str(json).ok()
    }

    pub fn to_line(&self) -> String {
        format!(
            "{START_EVENT_MARKER}{}",
            serde_json::to_string(self).expect("start events serialize")
        )
    }

    pub fn rank(&self) -> u32 {
        match self {
            Self::FetchPlan { rank, .. }
            | Self::FetchBegin { rank, .. }
            | Self::FetchProgress { rank, .. }
            | Self::FetchFallback { rank, .. }
            | Self::FetchEnd { rank, .. }
            | Self::FetchFailed { rank, .. }
            | Self::Cached { rank, .. }
            | Self::LocalBegin { rank, .. }
            | Self::Found { rank, .. }
            | Self::PrepareBegin { rank, .. }
            | Self::PrepareEnd { rank, .. }
            | Self::EngineStart { rank } => *rank,
        }
    }
}

pub fn fixtures() -> Vec<(&'static str, Option<StartEvent>)> {
    let file = || "Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf".to_string();
    vec![
        (
            r#"cairn-inference-event/1 {"event":"fetchPlan","rank":1,"files":3,"bytes":1085165618}"#,
            Some(StartEvent::FetchPlan {
                rank: 1,
                files: 3,
                bytes: Some(1_085_165_618),
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchPlan","rank":0,"files":1}"#,
            Some(StartEvent::FetchPlan {
                rank: 0,
                files: 1,
                bytes: None,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchBegin","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","expected":4280000000}"#,
            Some(StartEvent::FetchBegin {
                rank: 0,
                file: file(),
                expected: Some(4_280_000_000),
                source: None,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchBegin","rank":1,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf"}"#,
            Some(StartEvent::FetchBegin {
                rank: 1,
                file: file(),
                expected: None,
                source: None,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchBegin","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","expected":4280000000,"source":"peer:local"}"#,
            Some(StartEvent::FetchBegin {
                rank: 0,
                file: file(),
                expected: Some(4_280_000_000),
                source: Some("peer:local".into()),
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchFallback","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","from":"peer:local","reason":"busy"}"#,
            Some(StartEvent::FetchFallback {
                rank: 0,
                file: file(),
                from: "peer:local".into(),
                reason: FallbackReason::Busy,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchProgress","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","bytes":1048576}"#,
            Some(StartEvent::FetchProgress {
                rank: 0,
                file: file(),
                bytes: 1_048_576,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchEnd","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","bytes":4280000000}"#,
            Some(StartEvent::FetchEnd {
                rank: 0,
                file: file(),
                bytes: 4_280_000_000,
                source: None,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchEnd","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","bytes":4280000000,"source":"hf"}"#,
            Some(StartEvent::FetchEnd {
                rank: 0,
                file: file(),
                bytes: 4_280_000_000,
                source: Some("hf".into()),
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"fetchFailed","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","reason":"checksum"}"#,
            Some(StartEvent::FetchFailed {
                rank: 0,
                file: file(),
                reason: FetchFailure::Checksum,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"cached","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","bytes":4280000000}"#,
            Some(StartEvent::Cached {
                rank: 0,
                file: file(),
                bytes: 4_280_000_000,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"localBegin","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf"}"#,
            Some(StartEvent::LocalBegin {
                rank: 0,
                file: file(),
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"found","rank":0,"file":"Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad/Qwen3-Embedding-4B-Q8_0.gguf","bytes":4280000000,"from":"/Users/dev/models/Qwen3-Embedding-4B-GGUF/Qwen3-Embedding-4B-Q8_0.gguf"}"#,
            Some(StartEvent::Found {
                rank: 0,
                file: file(),
                bytes: 4_280_000_000,
                from: "/Users/dev/models/Qwen3-Embedding-4B-GGUF/Qwen3-Embedding-4B-Q8_0.gguf"
                    .into(),
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"prepareBegin","rank":0,"step":"image"}"#,
            Some(StartEvent::PrepareBegin {
                rank: 0,
                step: PrepareStep::Image,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"prepareEnd","rank":0,"step":"source","cached":true}"#,
            Some(StartEvent::PrepareEnd {
                rank: 0,
                step: PrepareStep::Source,
                cached: true,
            }),
        ),
        (
            r#"cairn-inference-event/1 {"event":"engineStart","rank":1}"#,
            Some(StartEvent::EngineStart { rank: 1 }),
        ),
        (
            r#"cairn-inference-event/2 {"event":"engineStart","rank":0}"#,
            None,
        ),
        (
            r#"cairn-inference-event/1 {"event":"warmUp","rank":0}"#,
            None,
        ),
        (
            r#"cairn-inference-event/1 {"event":"prepareBegin","rank":0,"step":"weights"}"#,
            None,
        ),
        (
            r#"cairn-inference-event/1 {"event":"engineStart","rank":0,"extra":1}"#,
            None,
        ),
        (
            r#"echo cairn-inference-event/1 {"event":"engineStart","rank":0}"#,
            None,
        ),
        ("0d1ec488286a: Pull complete", None),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_fixture_line_parses_to_its_event_and_events_print_back_to_their_line() {
        for (line, expected) in fixtures() {
            assert_eq!(StartEvent::from_line(line), expected, "{line}");
            if let Some(event) = expected {
                assert_eq!(event.to_line(), line);
                assert_eq!(StartEvent::from_line(&format!("{line}\r\n")), Some(event));
            }
        }
    }
}
