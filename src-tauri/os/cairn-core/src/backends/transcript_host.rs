use crate::orchestrator::Orchestrator;
use crate::transcripts::stream_store::{finalize_stream_emit, process_post_commit_outbox};
use cairn_core_base::storage::LocalDb;
use cairn_session::{
    agent_process::stream::{TokenCounts, TranscriptEvent},
    transcripts::{stream_store::EventInsert, TranscriptHost},
};
use std::sync::Arc;
#[doc(hidden)]
pub struct SessionTranscriptHost {
    #[doc(hidden)]
    pub orch: Orchestrator,
    #[doc(hidden)]
    pub emitter: Arc<dyn cairn_core_base::services::EventEmitter>,
    #[doc(hidden)]
    pub run_id: String,
    #[doc(hidden)]
    pub session_id: Option<String>,
    #[doc(hidden)]
    pub run_db: Arc<LocalDb>,
}
// WHY: The provider echoes normalized result text, not Cairn's read envelope.
// Attach metadata out of band without replacing the replayed result.
pub(super) fn attach_read_sections(orch: &Orchestrator, event: &mut EventInsert) {
    if event.event_type != "tool_result" {
        return;
    }
    let Ok(serde_json::Value::Object(mut data)) = serde_json::from_str(&event.data) else {
        return;
    };
    let Some(call_id) = data.get("toolUseId").and_then(serde_json::Value::as_str) else {
        return;
    };
    if let Some(sections) = orch
        .process_state
        .take_read_sections(&event.run_id, call_id)
    {
        data.insert("readSections".to_owned(), serde_json::json!(sections));
        event.data = serde_json::Value::Object(data).to_string();
    }
}

impl TranscriptHost for SessionTranscriptHost {
    fn insert_event(&self, mut event: EventInsert) -> Result<bool, String> {
        #[cfg(any(test, feature = "test-utils"))]
        crate::orchestrator::lifecycle::test_hooks::reach(
            &self.orch.db.local,
            crate::orchestrator::lifecycle::test_hooks::Seam::BeforeReaderStoresRow,
        );
        attach_read_sections(&self.orch, &mut event);
        let reports_init = event.event_type == "system:init"
            && event.parent_tool_use_id.is_none()
            && cairn_db::storage::events::columns::reported_model(&event.data).is_some();
        let inserted = crate::transcripts::stream_store::insert_event_emit(
            self.run_db.clone(),
            &self.emitter,
            event,
        )?;
        if inserted && reports_init {
            self.orch.claude_alias_report_committed();
        }
        Ok(inserted)
    }
    fn finalize_stream(
        &self,
        stream_id: &str,
        version: i32,
        event: Option<TranscriptEvent>,
        counts: TokenCounts,
    ) -> Result<cairn_session::transcripts::stream_store::FinalizedStream, String> {
        let finalized = finalize_stream_emit(
            self.run_db.clone(),
            self.orch.db.local.clone(),
            &self.emitter,
            stream_id,
            version,
            event,
            counts,
        )?;
        process_post_commit_outbox(&self.orch, &finalized.outbox_entries);
        Ok(finalized)
    }
    fn streams_changed(&self, action: &str) {
        let _ = self.emitter.emit(
            "db-change",
            crate::notify::event_db_change_for_run(
                self.orch.db.local.clone(),
                &self.run_id,
                self.session_id.as_deref(),
                action,
            ),
        );
    }
    fn event_committed(
        &self,
        event_id: &str,
        event_type: &str,
        data: &str,
        event_counts: TokenCounts,
    ) {
        let orch = &self.orch;
        {
            if let Some(session) = self.session_id.as_deref() {
                match event_type {
                    "assistant" => {
                        if let Some(text) = cairn_embeddings::extract_embeddable_text(data) {
                            orch.enqueue_position_embed(
                                session,
                                event_id,
                                cairn_embeddings::PositionKind::Agent,
                                text,
                                event_counts.output,
                            );
                        }
                        if let Some(signal) = cairn_embeddings::extract_change_signal_text(data) {
                            orch.enqueue_position_embed(
                                session,
                                event_id,
                                cairn_embeddings::PositionKind::Change,
                                signal,
                                event_counts.output,
                            );
                        }
                    }
                    "user" => {
                        if let Some(text) = cairn_embeddings::extract_embeddable_text(data) {
                            orch.enqueue_position_embed(
                                session,
                                event_id,
                                cairn_embeddings::PositionKind::User,
                                text,
                                event_counts.input,
                            );
                        }
                    }
                    _ => {}
                }
            } else if event_type == "assistant" {
                if let Some(text) = cairn_embeddings::extract_embeddable_text(data) {
                    orch.enqueue_event_embed(&self.run_id, event_id, text);
                }
            }
        }
    }
}
