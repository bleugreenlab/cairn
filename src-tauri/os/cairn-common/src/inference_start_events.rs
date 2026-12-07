//! The events a Cairn-rendered inference start prints about itself.
//!
//! A rendered start script (cairn-inference's renderer) fetches pinned files,
//! checks out source, pulls an image or installs a runtime, and launches the
//! engine, on every rank's machine. Its helper says when each of those begins
//! and ends on stderr, one line per event: [`START_EVENT_MARKER`] followed by
//! a one-line JSON [`StartEvent`]. Peer ranks run over ssh from the head's
//! script, so their stderr reaches the head's start log like rank 0's, and the
//! head's executor learns everything from that one log without reaching any
//! peer's filesystem.
//!
//! The producer is Cairn's own helper, never third-party output: the executor
//! reads only lines that begin with the exact marker, and a line naming
//! another version, or an event this vocabulary does not hold, is not an
//! event. Changing an event's shape means a new marker version.

use serde::{Deserialize, Serialize};

use crate::wire_vocabulary::PrepareStep;

/// What every event line begins with, the version included.
pub const START_EVENT_MARKER: &str = "cairn-inference-event/1 ";

/// Why a fetch failed.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum FetchFailure {
    /// The transfer itself failed after curl's retries.
    Transfer,
    /// The bytes arrived but do not match the pinned hash.
    Checksum,
}

/// Why a fetch gave up on one of its sources and tried the next.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum FallbackReason {
    /// No connection was made.
    Unreachable,
    /// The transfer failed or stalled.
    Transfer,
    /// The source was serving as many transfers as it allows.
    Busy,
    /// The bytes it served did not match the pin.
    Checksum,
}

/// One event of a rendered start. Every event names the rank that printed it;
/// `file` is `repo@revision/path`.
///
/// `source` names where a fetch's bytes come from, `peer:<holder>` or `hf`,
/// which the executor reads into its start's per-source totals. The helper prints
/// it only when its executor gave it peer sources, so a start rendered for an
/// executor that predates them prints the events that executor reads.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "event",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum StartEvent {
    /// What the rank will fetch: how many pinned files, and their bytes when
    /// every one pins a size. The head prints every rank's before any rank
    /// starts, so a start's total is known from its first line.
    FetchPlan {
        rank: u32,
        files: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bytes: Option<u64>,
    },
    /// A file is not on the machine and its transfer begins. `expected` is the
    /// size the profile pins, when it pins one.
    FetchBegin {
        rank: u32,
        file: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    /// A source of a file was given up on and the next is tried, Hugging Face
    /// last. `from` is the source given up on.
    FetchFallback {
        rank: u32,
        file: String,
        from: String,
        reason: FallbackReason,
    },
    /// The partial file's size now. A sample smaller than the last one means
    /// the transfer restarted.
    FetchProgress {
        rank: u32,
        file: String,
        bytes: u64,
    },
    /// The file was verified against its pin and moved into place. `source`
    /// is the one whose transfer completed it.
    FetchEnd {
        rank: u32,
        file: String,
        bytes: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    /// The fetch failed and the start exits.
    FetchFailed {
        rank: u32,
        file: String,
        reason: FetchFailure,
    },
    /// The file was already on the machine.
    Cached {
        rank: u32,
        file: String,
        bytes: u64,
    },
    /// The file is not where the start needs it, but files of its size lie
    /// elsewhere on the machine and are being checked against its pin.
    LocalBegin {
        rank: u32,
        file: String,
    },
    /// A file elsewhere on the machine, at `from`, matched the pin and was
    /// placed where the start needs it without a transfer. The helper prints
    /// both local events only when its executor gave it local sources.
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
    /// `cached` when the step found its result already there.
    PrepareEnd {
        rank: u32,
        step: PrepareStep,
        cached: bool,
    },
    /// The rank's engine is launched next.
    EngineStart {
        rank: u32,
    },
}

impl StartEvent {
    /// The event `line` carries, if it is one: the exact marker and an event
    /// of this vocabulary. Anything else, another version included, is `None`.
    pub fn from_line(line: &str) -> Option<Self> {
        let json = line
            .trim_end_matches(['\r', '\n'])
            .strip_prefix(START_EVENT_MARKER)?;
        serde_json::from_str(json).ok()
    }

    /// The line the helper prints for this event.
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

/// Lines as the rendered helper prints them, and what each parses to: the
/// table the renderer's and the executor's tests share.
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
        // Another version, an unknown event, an unknown step, an unknown
        // field, a marker not at the line's start, and plain output.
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
