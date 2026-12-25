use crate::agent_process::stdin::MessageContent;
use crate::agent_process::stream::TranscriptEvent;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::events::history::{EventFilter, HistoryReader};
use cairn_core_base::storage::run_db_blocking;
use cairn_models::interface::session::InputAuthor;

#[doc(hidden)]
pub enum ReplayRow {
    User(MessageContent),
    Event {
        event_type: String,
        event: Box<cairn_models::wire::ReplayEvent>,
    },
}

#[doc(hidden)]
pub fn load_prior_rows(
    orch: &Orchestrator,
    session_id: &str,
    current_run_id: &str,
    project_id: &str,
    project_key: &str,
) -> Result<Vec<ReplayRow>, String> {
    let session_id = session_id.to_string();
    let current_run_id = current_run_id.to_string();
    let project_id = project_id.to_string();
    let project_key = project_key.to_string();
    run_db_blocking(|| async move {
        let session_db = cairn_core_base::projects::crud::owning_db(&orch.db, &project_id).await?;
        let rows = HistoryReader::new(&session_db)
            .session_events(
                &session_id,
                Some(&current_run_id),
                EventFilter::types(&[
                    "user",
                    "assistant",
                    "tool_result",
                    crate::transcripts::LAUNCH_EVENT_TYPE,
                    crate::transcripts::RELAYED_EVENT_TYPE,
                ]),
            )
            .await
            .map_err(|error| error.to_string())?
            .rows;

        let mut out = Vec::new();
        for row in rows {
            let stored = row.event;
            let event_type = stored.event_type;
            let Ok(event) = serde_json::from_str::<TranscriptEvent>(&stored.data) else {
                continue;
            };
            let relayed = crate::transcripts::is_relayed_input(event.raw.as_ref());
            if event_type == crate::transcripts::RELAYED_EVENT_TYPE && !relayed {
                continue;
            }
            if relayed
                || event_type == "user"
                || event_type == crate::transcripts::LAUNCH_EVENT_TYPE
            {
                let Some(text) = event.content.filter(|text| !text.trim().is_empty()) else {
                    continue;
                };
                let author = if relayed {
                    InputAuthor::Cairn
                } else {
                    InputAuthor::Operator
                };
                let resolved = crate::agent_process::stdin::resolve_stable_images(
                    &orch.db,
                    &project_id,
                    &project_key,
                    text,
                )
                .await?;
                out.push(ReplayRow::User(
                    author.labelled(&resolved.content).into_owned(),
                ));
            } else {
                out.push(ReplayRow::Event {
                    event_type,
                    event: Box::new(event.into()),
                });
            }
        }
        Ok::<_, String>(out)
    })
}
