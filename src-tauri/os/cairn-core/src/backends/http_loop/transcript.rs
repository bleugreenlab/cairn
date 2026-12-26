use crate::agent_process::stdin::MessageContent;
use crate::agent_process::stream::TranscriptEvent;
use crate::orchestrator::Orchestrator;
use crate::transcripts::{CONTINUATION_EVENT_TYPE, LAUNCH_EVENT_TYPE, RELAYED_EVENT_TYPE};
use cairn_core_base::storage::events::history::{EventFilter, HistoryReader};
use cairn_core_base::storage::run_db_blocking;
use cairn_models::interface::session::{InputAuthor, OperatorQuote};

const SEED_EVENT_TYPE: &str = "user:seed";

struct SeededOpening {
    run_id: String,
    turn_id: Option<String>,
    quote: OperatorQuote,
    has_operator: bool,
    text: String,
}

impl SeededOpening {
    fn append(&mut self, author: InputAuthor, text: &str) {
        let text = OperatorQuote::guard(text);
        self.text.push_str("\n\n");
        if author == InputAuthor::Operator {
            self.has_operator = true;
            self.text.push_str(&self.quote.quote(&text));
        } else {
            self.text.push_str(&text);
        }
    }

    fn render(self) -> String {
        if self.has_operator {
            format!("{}\n\n{}", self.quote.declaration(), self.text)
        } else {
            InputAuthor::Cairn.label_text(self.text)
        }
    }
}

fn input_author(event_type: &str, event: &TranscriptEvent) -> Option<InputAuthor> {
    if crate::transcripts::is_relayed_input(event.raw.as_ref()) {
        return Some(InputAuthor::Cairn);
    }
    match event_type {
        CONTINUATION_EVENT_TYPE => Some(InputAuthor::Cairn),
        LAUNCH_EVENT_TYPE => Some(
            if event
                .raw
                .as_ref()
                .and_then(|raw| raw.get(crate::transcripts::RELAYED_INPUT_KEY))
                .and_then(serde_json::Value::as_bool)
                == Some(false)
            {
                InputAuthor::Operator
            } else {
                InputAuthor::Cairn
            },
        ),
        "user" => Some(InputAuthor::Operator),
        _ => None,
    }
}

async fn resolve_user(
    orch: &Orchestrator,
    project_id: &str,
    project_key: &str,
    text: String,
) -> Result<ReplayRow, String> {
    let resolved =
        crate::agent_process::stdin::resolve_stable_images(&orch.db, project_id, project_key, text)
            .await?;
    Ok(ReplayRow::User(resolved.content))
}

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
                    LAUNCH_EVENT_TYPE,
                    RELAYED_EVENT_TYPE,
                    SEED_EVENT_TYPE,
                    CONTINUATION_EVENT_TYPE,
                ]),
            )
            .await
            .map_err(|error| error.to_string())?
            .rows;

        // WHY: A reseeded New request does not send earlier attempts on the same session.
        let start = rows
            .iter()
            .rposition(|row| row.event.event_type == SEED_EVENT_TYPE)
            .unwrap_or(0);
        let mut out = Vec::new();
        let mut opening = None::<SeededOpening>;
        for row in rows.into_iter().skip(start) {
            let stored = row.event;
            let event_type = stored.event_type;
            let Ok(event) = serde_json::from_str::<TranscriptEvent>(&stored.data) else {
                continue;
            };
            if event_type == SEED_EVENT_TYPE {
                opening = Some(SeededOpening {
                    run_id: stored.run_id,
                    turn_id: stored.turn_id,
                    quote: OperatorQuote::for_stored_event(&stored.id),
                    has_operator: false,
                    text: OperatorQuote::guard(event.content.as_deref().unwrap_or_default()),
                });
                continue;
            }
            let author = input_author(&event_type, &event);
            if event_type == RELAYED_EVENT_TYPE && author.is_none() {
                continue;
            }
            let same_opening = opening
                .as_mut()
                .filter(|seed| seed.run_id == stored.run_id && seed.turn_id == stored.turn_id);
            if let (Some(seed), Some(author)) = (same_opening, author) {
                if let Some(text) = event.content.filter(|text| !text.trim().is_empty()) {
                    let author = if event_type == LAUNCH_EVENT_TYPE {
                        InputAuthor::Cairn
                    } else {
                        author
                    };
                    seed.append(author, &text);
                }
                continue;
            }
            if let Some(seed) = opening.take() {
                out.push(resolve_user(orch, &project_id, &project_key, seed.render()).await?);
            }
            if let Some(author) = author {
                if let Some(text) = event.content.filter(|text| !text.trim().is_empty()) {
                    let text = match author {
                        InputAuthor::Operator => text,
                        InputAuthor::Cairn => OperatorQuote::guard(&text),
                    };
                    out.push(
                        resolve_user(orch, &project_id, &project_key, author.label_text(text))
                            .await?,
                    );
                }
            } else {
                out.push(ReplayRow::Event {
                    event_type,
                    event: Box::new(event.into()),
                });
            }
        }
        if let Some(seed) = opening {
            out.push(resolve_user(orch, &project_id, &project_key, seed.render()).await?);
        }
        Ok::<_, String>(out)
    })
}
