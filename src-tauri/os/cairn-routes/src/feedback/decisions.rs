use cairn_core_base::storage::RouteFiringRecord;
use cairn_uri::parse_uri;
use serde_json::Value;

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ThreadDecision {
    pub route_id: String,
    pub decision_node: String,
    pub question: String,
    pub question_text: Option<String>,
    pub outcome: String,
    pub pick: Option<String>,
    pub picks: Vec<String>,
    pub probability: Option<f64>,
    pub measured_by: Option<String>,
    pub revision: Option<String>,
    pub addresses: Vec<String>,
    pub citations: Vec<String>,
    pub pick_addresses: Vec<Option<String>>,
}

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

#[doc(hidden)]
pub fn citation_revision(citation: &str) -> Option<String> {
    let start = citation.rfind("rev ")? + 4;
    let rest = &citation[start..];
    let end = rest.find(')').unwrap_or(rest.len());
    Some(rest[..end].trim().to_string()).filter(|revision| !revision.is_empty())
}

fn pick_addresses(
    entry: &Value,
    question: &str,
    picks: &[String],
    addresses: &[String],
) -> Vec<Option<String>> {
    if addresses.len() == picks.len() {
        return addresses.iter().cloned().map(Some).collect();
    }
    let options = entry
        .get("asked")
        .and_then(|asked| asked.get("questions"))
        .and_then(Value::as_array)
        .and_then(|questions| {
            questions
                .iter()
                .find(|q| q.get("name").and_then(Value::as_str) == Some(question))
        })
        .and_then(|q| q.get("options"))
        .and_then(Value::as_array);
    picks
        .iter()
        .map(|pick| {
            options?
                .iter()
                .find(|option| option.get("value").and_then(Value::as_str) == Some(pick.as_str()))?
                .get("address")?
                .as_str()
                .map(str::to_owned)
        })
        .collect()
}

fn decision_from_entry(entry: &Value, route: &str, question: &str) -> Option<ThreadDecision> {
    let answer = entry.get("answers")?.get(question)?;
    let outcome = answer.get("outcome")?.as_str()?.to_string();
    let pick = answer
        .get("pick")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let probability = pick
        .as_deref()
        .and_then(|pick| {
            answer
                .get("probabilities")?
                .as_array()?
                .iter()
                .find(|pair| pair.get(0).and_then(Value::as_str) == Some(pick))?
                .get(1)?
                .as_f64()
        })
        .or_else(|| answer.get("confidence").and_then(Value::as_f64));
    let citations = strings(answer.get("citations").unwrap_or(&Value::Null));
    let asked_revision = pick.as_deref().and_then(|pick| {
        entry
            .get("asked")?
            .get("questions")?
            .as_array()?
            .iter()
            .find(|candidate| candidate.get("name").and_then(Value::as_str) == Some(question))?
            .get("options")?
            .as_array()?
            .iter()
            .find(|option| option.get("value").and_then(Value::as_str) == Some(pick))?
            .get("revision")?
            .as_str()
            .map(str::to_owned)
    });
    let revision = asked_revision.or_else(|| {
        answer
            .get("citation")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| citations.first().cloned())
            .and_then(|citation| citation_revision(&citation))
    });
    let picks = strings(answer.get("picks").unwrap_or(&Value::Null));
    let addresses = strings(answer.get("addresses").unwrap_or(&Value::Null));
    let pick_addresses = pick_addresses(entry, question, &picks, &addresses);
    Some(ThreadDecision {
        route_id: route.to_string(),
        decision_node: entry.get("decision")?.as_str()?.to_string(),
        question: question.to_string(),
        question_text: entry
            .get("asked")
            .and_then(|a| a.get("questions"))
            .and_then(Value::as_array)
            .and_then(|questions| {
                questions
                    .iter()
                    .find(|q| q.get("name").and_then(Value::as_str) == Some(question))
            })
            .and_then(|q| q.get("instructions"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        outcome,
        pick,
        picks,
        probability,
        measured_by: answer
            .get("measuredBy")
            .and_then(Value::as_str)
            .map(str::to_owned),
        revision,
        addresses,
        citations,
        pick_addresses,
    })
}

#[doc(hidden)]
pub fn names_thread(uri: &str) -> bool {
    parse_uri(uri)
        .as_ref()
        .and_then(cairn_uri::thread_root)
        .is_some()
}

#[doc(hidden)]
pub fn routing_question(question: &Value) -> bool {
    if question.get("source").and_then(Value::as_str) == Some("chartered_threads") {
        return true;
    }
    question
        .get("options")
        .and_then(Value::as_array)
        .is_some_and(|options| {
            options.iter().any(|option| {
                option
                    .get("address")
                    .and_then(Value::as_str)
                    .is_some_and(names_thread)
            })
        })
}

pub(super) fn decisions(firings: &[RouteFiringRecord]) -> Vec<ThreadDecision> {
    let mut found = Vec::new();
    for firing in firings {
        let history: Vec<Value> =
            serde_json::from_str(firing.transforms_json.as_deref().unwrap_or("[]"))
                .unwrap_or_default();
        for entry in history {
            let Some(answers) = entry.get("answers").and_then(Value::as_object) else {
                continue;
            };
            let questions = entry
                .get("asked")
                .and_then(|a| a.get("questions"))
                .and_then(Value::as_array);
            for question in answers.keys().filter(|name| {
                questions.is_some_and(|questions| {
                    questions.iter().any(|question| {
                        question.get("name").and_then(Value::as_str) == Some(name.as_str())
                            && routing_question(question)
                    })
                })
            }) {
                let Some(decision) = decision_from_entry(&entry, &firing.route_id, question) else {
                    continue;
                };
                if !found.iter().any(|d: &ThreadDecision| {
                    d.route_id == decision.route_id
                        && d.decision_node == decision.decision_node
                        && d.question == decision.question
                }) {
                    found.push(decision);
                }
            }
        }
    }
    found
}

#[doc(hidden)]
pub fn delivered_threads(firings: &[RouteFiringRecord]) -> Vec<String> {
    message_threads(firings, |firing| firing.status == "fired")
}

pub(super) fn reached_thread(firing: &RouteFiringRecord) -> bool {
    firing.sink_kind == "message"
        && matches!(
            firing.status.as_str(),
            "fired" | "delivering" | "interrupted"
        )
}

pub(super) fn addressed_threads(firings: &[RouteFiringRecord]) -> Vec<String> {
    message_threads(firings, reached_thread)
}

fn message_threads(
    firings: &[RouteFiringRecord],
    counts: impl Fn(&RouteFiringRecord) -> bool,
) -> Vec<String> {
    let mut threads: Vec<String> = Vec::new();
    for firing in firings {
        if firing.sink_kind != "message" || !counts(firing) {
            continue;
        }
        if let Some(sink) = firing.sink_ref.as_deref() {
            if !names_thread(sink) {
                continue;
            }
            let thread = cairn_uri::canonicalize_uri_identity(sink);
            if !threads.contains(&thread) {
                threads.push(thread);
            }
        }
    }
    threads
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub struct DeliveredDecision {
    pub route_id: String,
    pub citations: Vec<String>,
}

#[doc(hidden)]
pub fn delivered_decisions(firings: &[RouteFiringRecord]) -> Vec<DeliveredDecision> {
    let mut delivered: Vec<DeliveredDecision> = Vec::new();
    for decision in decisions(firings) {
        if decision.outcome != "admitted" {
            continue;
        }
        let own: Vec<RouteFiringRecord> = firings
            .iter()
            .filter(|firing| firing.route_id == decision.route_id)
            .cloned()
            .collect();
        let threads = delivered_threads(&own);
        let citations: Vec<String> = decision
            .pick_addresses
            .iter()
            .zip(&decision.citations)
            .filter(|(address, _)| {
                address.as_deref().is_some_and(|address| {
                    threads.contains(&cairn_uri::canonicalize_uri_identity(address))
                })
            })
            .map(|(_, citation)| citation.clone())
            .collect();
        if citations.is_empty() {
            continue;
        }
        match delivered
            .iter_mut()
            .find(|existing| existing.route_id == decision.route_id)
        {
            Some(existing) => {
                for citation in citations {
                    if !existing.citations.contains(&citation) {
                        existing.citations.push(citation);
                    }
                }
            }
            None => delivered.push(DeliveredDecision {
                route_id: decision.route_id.clone(),
                citations,
            }),
        }
    }
    delivered
}
