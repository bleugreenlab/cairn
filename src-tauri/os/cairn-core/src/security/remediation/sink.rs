use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordClass {
    Source,
    Derived,
    Ephemeral,
}

impl RecordClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Derived => "derived",
            Self::Ephemeral => "ephemeral",
        }
    }

    pub fn disposition(self) -> Disposition {
        match self {
            Self::Source => Disposition::Quarantined,
            Self::Derived => Disposition::Rebuilt,
            Self::Ephemeral => Disposition::Purged,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Quarantined,
    Reported,
    Rebuilt,
    Purged,
    Repaired,
}

impl Disposition {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Quarantined => "quarantined",
            Self::Reported => "reported",
            Self::Rebuilt => "rebuilt",
            Self::Purged => "purged",
            Self::Repaired => "repaired",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    Automatic,
    Manual(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    Withholds,
    Reports(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SinkKind {
    TranscriptEvent,
    Artifact,
    Message,
    IssueBody,
    ReplExchange,
    TerminalTail,
    ProcessLog,
    TerminalLog,
    StreamChunk,
    ArchivalBlob,
    HistoryPack,
    SearchIndex,
    Embedding,
    CheckResultCache,
    RunBatchPayload,
    ToolCallPayload,
    TeamReplica,
    ExternalCopy,
}

pub const ALL_SINKS: &[SinkKind] = &[
    SinkKind::TranscriptEvent,
    SinkKind::Artifact,
    SinkKind::Message,
    SinkKind::IssueBody,
    SinkKind::ReplExchange,
    SinkKind::TerminalTail,
    SinkKind::ProcessLog,
    SinkKind::TerminalLog,
    SinkKind::StreamChunk,
    SinkKind::ArchivalBlob,
    SinkKind::HistoryPack,
    SinkKind::SearchIndex,
    SinkKind::Embedding,
    SinkKind::CheckResultCache,
    SinkKind::RunBatchPayload,
    SinkKind::ToolCallPayload,
    SinkKind::TeamReplica,
    SinkKind::ExternalCopy,
];

impl SinkKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TranscriptEvent => cairn_db::storage::quarantine::TRANSCRIPT_EVENT_SINK,
            Self::Artifact => "artifact",
            Self::Message => "message",
            Self::IssueBody => "issue_body",
            Self::ReplExchange => "repl_exchange",
            Self::TerminalTail => "terminal_tail",
            Self::ProcessLog => "process_log",
            Self::TerminalLog => "terminal_log",
            Self::StreamChunk => "stream_chunk",
            Self::ArchivalBlob => cairn_db::storage::quarantine::ARCHIVAL_BLOB_SINK,
            Self::HistoryPack => cairn_db::storage::quarantine::HISTORY_PACK_SINK,
            Self::SearchIndex => "search_index",
            Self::Embedding => "embedding",
            Self::CheckResultCache => "check_result_cache",
            Self::RunBatchPayload => cairn_db::storage::quarantine::RUN_BATCH_PAYLOAD_SINK,
            Self::ToolCallPayload => cairn_db::storage::quarantine::TOOL_CALL_PAYLOAD_SINK,
            Self::TeamReplica => "team_replica",
            Self::ExternalCopy => "external_copy",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::TranscriptEvent => "transcript events",
            Self::Artifact => "node artifacts",
            Self::Message => "messages",
            Self::IssueBody => "issue titles and descriptions",
            Self::ReplExchange => "REPL exchanges",
            Self::TerminalTail => "terminal tails",
            Self::ProcessLog => "process logs",
            Self::TerminalLog => "terminal scrollback files",
            Self::StreamChunk => "streamed message chunks",
            Self::ArchivalBlob => "archival blobs",
            Self::HistoryPack => "history packs",
            Self::SearchIndex => "full-text search index",
            Self::Embedding => "embeddings",
            Self::CheckResultCache => "check result cache",
            Self::RunBatchPayload => "stored run batch payloads",
            Self::ToolCallPayload => "recorded tool calls",
            Self::TeamReplica => "team replica rows",
            Self::ExternalCopy => "copies off this machine",
        }
    }

    pub fn record_class(self) -> RecordClass {
        match self {
            Self::TranscriptEvent
            | Self::HistoryPack
            | Self::Artifact
            | Self::Message
            | Self::IssueBody
            | Self::ReplExchange
            | Self::TerminalTail
            | Self::ProcessLog
            | Self::TerminalLog
            | Self::ArchivalBlob
            | Self::TeamReplica
            | Self::ExternalCopy
            | Self::RunBatchPayload
            | Self::ToolCallPayload => RecordClass::Source,

            Self::SearchIndex | Self::Embedding => RecordClass::Derived,

            Self::CheckResultCache | Self::StreamChunk => RecordClass::Ephemeral,
        }
    }

    pub fn reach(self) -> Reach {
        match self {
            Self::TranscriptEvent
            | Self::Artifact
            | Self::Message
            | Self::IssueBody
            | Self::ReplExchange
            | Self::TerminalTail
            | Self::ProcessLog
            | Self::TerminalLog
            | Self::StreamChunk
            | Self::ArchivalBlob
            | Self::HistoryPack
            | Self::SearchIndex
            | Self::Embedding
            | Self::CheckResultCache
            | Self::RunBatchPayload
            | Self::ToolCallPayload => Reach::Automatic,

            Self::TeamReplica => Reach::Manual(
                "A team replica is another machine's database. The quarantine table is \
                 private by design \u{2014} shipping a map of which records carry a credential \
                 would send the disclosure further than it already went \u{2014} so each \
                 replica's host must run its own response.",
            ),
            Self::ExternalCopy => Reach::Manual(
                "A pushed commit, a PR body, an uploaded artifact, or a backup has left \
                 this machine. Nothing here can reach it; rotating the credential is the \
                 only containment that applies.",
            ),
        }
    }

    pub fn is_scanned(self) -> bool {
        self.record_class() != RecordClass::Derived && matches!(self.reach(), Reach::Automatic)
    }

    pub fn gate(self) -> Gate {
        match self {
            Self::TranscriptEvent
            | Self::ArchivalBlob
            | Self::HistoryPack
            | Self::RunBatchPayload
            | Self::ToolCallPayload => Gate::Withholds,

            Self::Artifact | Self::Message | Self::IssueBody | Self::ReplExchange => Gate::Reports(
                "This store is read from many call sites rather than one funnel, so there \
                 is no single seam a gate could sit on. The affected records are listed \
                 above; edit or delete them, and rotate the credential.",
            ),
            Self::TerminalTail => Gate::Reports(
                "A terminal's stored tail is served straight from its row. Clear the \
                 terminal or delete the row, and rotate the credential.",
            ),
            Self::ProcessLog | Self::TerminalLog => Gate::Reports(
                "A file on disk is read by log tooling and by people, outside any Cairn \
                 read path, so nothing here can stand between it and a reader. Delete or \
                 truncate the named files, and rotate the credential.",
            ),

            Self::SearchIndex | Self::Embedding => {
                Gate::Reports("Rebuilt from quarantined sources rather than withheld.")
            }
            Self::StreamChunk | Self::CheckResultCache => {
                Gate::Reports("Purged outright rather than withheld.")
            }

            Self::TeamReplica | Self::ExternalCopy => {
                Gate::Reports("Out of this machine's reach entirely; see the reach note.")
            }
        }
    }
}

impl fmt::Display for SinkKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn all_sinks_lists_every_variant_exactly_once() {
        let names: HashSet<&str> = ALL_SINKS.iter().map(|sink| sink.as_str()).collect();
        assert_eq!(
            names.len(),
            ALL_SINKS.len(),
            "two sinks share a name, so their quarantine keys would collide"
        );
    }

    #[test]
    fn only_a_sink_with_a_real_read_gate_claims_to_withhold() {
        let gated: Vec<&str> = ALL_SINKS
            .iter()
            .filter(|sink| sink.gate() == Gate::Withholds)
            .map(|sink| sink.as_str())
            .collect();
        assert_eq!(
            gated,
            vec![
                cairn_db::storage::quarantine::TRANSCRIPT_EVENT_SINK,
                cairn_db::storage::quarantine::ARCHIVAL_BLOB_SINK,
                cairn_db::storage::quarantine::HISTORY_PACK_SINK,
                cairn_db::storage::quarantine::RUN_BATCH_PAYLOAD_SINK,
                cairn_db::storage::quarantine::TOOL_CALL_PAYLOAD_SINK,
            ],
            "a sink claims to withhold records without a read gate that honours it"
        );
    }
}
