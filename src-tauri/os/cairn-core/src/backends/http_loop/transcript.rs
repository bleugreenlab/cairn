use crate::agent_process::stdin::MessageContent;
use crate::agent_process::stream::TranscriptEvent;
use crate::orchestrator::Orchestrator;
use crate::transcripts::{CONTINUATION_EVENT_TYPE, LAUNCH_EVENT_TYPE, RELAYED_EVENT_TYPE};
use cairn_core_base::storage::events::history::{EventFilter, HistoryReader, HistoryRow};
use cairn_core_base::storage::run_db_blocking;
use cairn_models::interface::session::{InputAuthor, OperatorQuote};

use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;

const ATTENTION_TYPES: [&str; 2] = ["attention:briefing", "attention:delivery"];
const SUCCESS: &str = "result:success";

#[derive(Deserialize)]
struct DeliveryItem {
    content: String,
    event_type: Option<String>,
    operator_message_id: Option<String>,
    operator_content_range: Option<Range<usize>>,
}

impl DeliveryItem {
    fn relayed(content: String) -> Self {
        Self {
            content,
            event_type: None,
            operator_message_id: None,
            operator_content_range: None,
        }
    }

    fn operator_range(&self) -> Option<Range<usize>> {
        let range = self.operator_content_range.clone()?;
        (self.event_type.as_deref() == Some("user")
            && self
                .operator_message_id
                .as_ref()
                .is_some_and(|id| !id.is_empty())
            && self
                .content
                .get(range.clone())
                .is_some_and(|words| !words.trim().is_empty()))
        .then_some(range)
    }
}

type TurnKey = (String, String);

#[derive(Default)]
struct Delivery {
    event_id: String,
    items: Vec<DeliveryItem>,
}

impl Delivery {
    fn speak(self) -> Option<String> {
        let mut spoken = SeededOpening {
            run_id: String::new(),
            turn_id: None,
            quote: OperatorQuote::for_stored_event(&self.event_id),
            has_operator: false,
            text: String::new(),
        };
        spoken.append_deliveries(self);
        (!spoken.text.is_empty()).then(|| spoken.render())
    }
}

struct OpeningDeliveries {
    answered: HashMap<TurnKey, Delivery>,
    unanswered: BTreeMap<usize, (TurnKey, Delivery)>,
}

impl OpeningDeliveries {
    fn end_turns_before(
        &mut self,
        index: usize,
        opening: &mut Option<SeededOpening>,
    ) -> Vec<String> {
        let later = self.unanswered.split_off(&index);
        let ended = std::mem::replace(&mut self.unanswered, later);
        let mut texts = Vec::new();
        for ((run_id, turn_id), delivery) in ended.into_values() {
            match opening.take() {
                Some(mut seed)
                    if seed.run_id == run_id && seed.turn_id.as_ref() == Some(&turn_id) =>
                {
                    seed.append_deliveries(delivery);
                    texts.push(seed.render());
                }
                earlier => {
                    texts.extend(earlier.map(SeededOpening::render));
                    texts.extend(delivery.speak());
                }
            }
        }
        texts
    }
}

// WHY: Returning a push or notice to its queue deletes the row that carried it, so a
// stored receipt is owed to replay however its turn ended.
fn opening_deliveries(rows: &[HistoryRow], start: usize) -> OpeningDeliveries {
    let mut replied = HashSet::new();
    let mut ends = HashMap::<TurnKey, usize>::new();
    let mut deliveries = HashMap::<TurnKey, Delivery>::new();
    for (index, row) in rows.iter().enumerate().rev() {
        let event = &row.event;
        if index < start {
            let seed = &rows[start].event;
            if event.run_id != seed.run_id {
                break;
            }
            if event.turn_id != seed.turn_id || event.event_type != RELAYED_EVENT_TYPE {
                continue;
            }
        }
        let Some(turn) = &event.turn_id else { continue };
        let key = (event.run_id.clone(), turn.clone());
        ends.entry(key.clone()).or_insert(index);
        let kind = event.event_type.as_str();
        if matches!(kind, "assistant" | SUCCESS) {
            replied.insert(key.clone());
            // WHY: Legacy tool-boundary receipts follow the persisted assistant call.
            deliveries.remove(&key);
            continue;
        }
        if !(ATTENTION_TYPES.contains(&kind) || kind == RELAYED_EVENT_TYPE) {
            continue;
        }
        let Ok(decoded) = serde_json::from_str::<TranscriptEvent>(&event.data) else {
            continue;
        };
        let raw = decoded.raw.unwrap_or_default();
        let items = if kind == RELAYED_EVENT_TYPE {
            if !is_opening_notice(&raw) {
                continue;
            }
            decoded
                .content
                .into_iter()
                .map(DeliveryItem::relayed)
                .collect()
        } else {
            if !matches!(
                raw.get("attention_delivery_origin"),
                None | Some(Value::String(_))
            ) || raw
                .get("attention_delivery_origin")
                .is_some_and(|origin| origin != "opening")
                || raw["delivered_by_reference"]
                    .as_array()
                    .is_some_and(|ids| !ids.is_empty())
            {
                continue;
            }
            if let Some(items) = raw["delivery_items"].as_array() {
                items
                    .iter()
                    .rev()
                    .filter_map(|item| serde_json::from_value(item.clone()).ok())
                    .collect()
            } else {
                decoded
                    .content
                    .and_then(|summary| serde_json::from_str::<Value>(&summary).ok())
                    .and_then(|summary| summary["resolved"].as_str().map(str::to_owned))
                    .into_iter()
                    .map(DeliveryItem::relayed)
                    .collect::<Vec<_>>()
            }
        };
        if !items.is_empty() {
            let delivery = deliveries.entry(key).or_default();
            delivery.event_id.clone_from(&event.id);
            delivery.items.extend(items);
        }
    }
    let mut opening = OpeningDeliveries {
        answered: HashMap::new(),
        unanswered: BTreeMap::new(),
    };
    for (key, mut delivery) in deliveries {
        delivery.items.reverse();
        if replied.contains(&key) {
            opening.answered.insert(key, delivery);
        } else {
            opening.unanswered.insert(ends[&key], (key, delivery));
        }
    }
    opening
}

fn is_opening_notice(raw: &Value) -> bool {
    raw["continuation_queue_claim"].as_bool() == Some(true)
        && raw["side_channel_notice_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
}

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

    fn append_deliveries(&mut self, delivery: Delivery) {
        for item in delivery.items {
            self.append_delivery(item);
        }
    }

    fn append_delivery(&mut self, item: DeliveryItem) {
        if item.content.trim().is_empty() {
            return;
        }
        if !self.text.is_empty() {
            self.text.push_str("\n\n");
        }
        if let Some(range) = item.operator_range() {
            self.has_operator = true;
            self.text
                .push_str(&OperatorQuote::guard(&item.content[..range.start]));
            self.text.push_str(
                &self
                    .quote
                    .quote(&OperatorQuote::guard(&item.content[range.clone()])),
            );
            self.text
                .push_str(&OperatorQuote::guard(&item.content[range.end..]));
        } else {
            self.text.push_str(&OperatorQuote::guard(&item.content));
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

struct ReplayImages<'a> {
    orch: &'a Orchestrator,
    project_id: &'a str,
    project_key: &'a str,
    refused: bool,
}

async fn resolve_user(images: &ReplayImages<'_>, text: String) -> Result<ReplayRow, String> {
    use crate::agent_process::stdin::{resolve_stable_images, withheld_from_text_model};
    let resolved =
        resolve_stable_images(&images.orch.db, images.project_id, images.project_key, text).await?;
    Ok(ReplayRow::User(if images.refused {
        withheld_from_text_model(resolved.content).content
    } else {
        resolved.content
    }))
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
        let images = ReplayImages {
            orch,
            project_id: &project_id,
            project_key: &project_key,
            refused: crate::backends::run_refuses_images(orch, &current_run_id),
        };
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
                    ATTENTION_TYPES[0],
                    ATTENTION_TYPES[1],
                    SUCCESS,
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
        let mut deliveries = opening_deliveries(&rows, start);
        let mut out = Vec::new();
        let mut opening = None::<SeededOpening>;
        for (index, row) in rows.into_iter().enumerate().skip(start) {
            for text in deliveries.end_turns_before(index, &mut opening) {
                out.push(resolve_user(&images, text).await?);
            }
            let stored = row.event;
            let event_type = stored.event_type;
            if ATTENTION_TYPES.contains(&event_type.as_str()) {
                continue;
            }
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
            if event.raw.as_ref().is_some_and(is_opening_notice) && event_type == RELAYED_EVENT_TYPE
            {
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
            if let Some(mut seed) = opening.take() {
                if let Some(turn_id) = &seed.turn_id {
                    if let Some(delivery) = deliveries
                        .answered
                        .remove(&(seed.run_id.clone(), turn_id.clone()))
                    {
                        seed.append_deliveries(delivery);
                    }
                }
                out.push(resolve_user(&images, seed.render()).await?);
            }
            if matches!(event_type.as_str(), "assistant" | SUCCESS) {
                if let Some(turn_id) = stored.turn_id {
                    let spoken = deliveries
                        .answered
                        .remove(&(stored.run_id, turn_id))
                        .and_then(Delivery::speak);
                    if let Some(text) = spoken {
                        out.push(resolve_user(&images, text).await?);
                    }
                }
                if event_type == SUCCESS {
                    continue;
                }
            }
            if let Some(author) = author {
                if let Some(text) = event.content.filter(|text| !text.trim().is_empty()) {
                    let text = match author {
                        InputAuthor::Operator => text,
                        InputAuthor::Cairn => OperatorQuote::guard(&text),
                    };
                    out.push(resolve_user(&images, author.label_text(text)).await?);
                }
            } else {
                out.push(ReplayRow::Event {
                    event_type,
                    event: Box::new(event.into()),
                });
            }
        }
        for text in deliveries.end_turns_before(usize::MAX, &mut opening) {
            out.push(resolve_user(&images, text).await?);
        }
        if let Some(seed) = opening {
            out.push(resolve_user(&images, seed.render()).await?);
        }
        Ok::<_, String>(out)
    })
}
