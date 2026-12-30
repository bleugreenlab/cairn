use cairn_uri::{parse_uri, CairnResource};
use uuid::Uuid;

use super::{ledger, ConversationAddress};
use cairn_core_base::storage::{FactRow, LocalDb, RowExt};

pub fn sent_to_originating_conversation<'a>(
    local: &'a LocalDb,
    fact: &'a FactRow,
    thread_uri: &'a str,
    from: i64,
    to: i64,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, String>> + Send + 'a>> {
    Box::pin(async move {
        let fields: serde_json::Value =
            serde_json::from_str(&fact.fields_json).map_err(|error| error.to_string())?;
        let Some(conversation) = fields
            .get("conversation")
            .and_then(serde_json::Value::as_str)
        else {
            return Ok(false);
        };
        let refs = local
            .query_all(
                "SELECT binding_ref FROM channel_outbound WHERE conversation = ?1 AND kind = ?2 AND created_at BETWEEN ?3 AND ?4",
                (conversation.to_string(), KIND.to_string(), from * 1000, to * 1000),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        let thread_uri = cairn_uri::canonicalize_uri_identity(thread_uri);
        Ok(refs.iter().any(|binding_ref| {
            sender_home(binding_ref)
                .is_some_and(|home| cairn_uri::canonicalize_uri_identity(home) == thread_uri)
        }))
    })
}

pub const KIND: &str = "message";
pub(super) const HISTORICAL_KIND: &str = "operator";

pub struct Sender {
    pub home: String,
    pub job_id: Option<String>,
}

pub async fn outbound_sender(
    db: &LocalDb,
    record: &ledger::OutboundRecord,
) -> Result<Option<Sender>, String> {
    match record.kind.as_str() {
        KIND => Ok(sender_home(&record.binding_ref).map(|home| Sender {
            home: home.to_owned(),
            job_id: record.job_id.clone(),
        })),
        HISTORICAL_KIND => {
            let Some(id) = record
                .binding_ref
                .strip_prefix("operator:")
                .filter(|id| !id.is_empty())
            else {
                return Ok(None);
            };
            db.query_opt(
                "SELECT sender_home, sender_job_id FROM operator_messages WHERE id = ?1",
                (id.to_owned(),),
                |row| {
                    Ok(Sender {
                        home: row.text(0)?,
                        job_id: Some(row.text(1)?),
                    })
                },
            )
            .await
            .map_err(|error| error.to_string())
        }
        _ => Ok(None),
    }
}

const BINDING_PREFIX: &str = "message:";

// WHY: The intent ID keeps independent sends from colliding under the outbound uniqueness constraint.
pub fn binding_ref(intent_id: &str, sender_home: &str) -> String {
    format!("{BINDING_PREFIX}{intent_id}:{sender_home}")
}

pub fn sender_home(binding_ref: &str) -> Option<&str> {
    let rest = binding_ref.strip_prefix(BINDING_PREFIX)?;
    let start = rest.find("cairn://")?;
    Some(&rest[start..])
}

pub fn context_header(sender_home: &str) -> String {
    let parsed = parse_uri(sender_home);
    let speaker = match parsed.as_ref().and_then(cairn_uri::thread_home_path) {
        Some((project, home, path)) => {
            let name = home.path();
            match path.as_slice() {
                [task, task_name] if task == "task" => format!("{project}/{name}/{task_name}"),
                _ => format!("{project}/{name}"),
            }
        }
        None => match parsed {
            Some(CairnResource::Node {
                project,
                number,
                node_id,
                ..
            }) => format!("{project}/{number} {node_id}"),
            Some(CairnResource::Task {
                project,
                number,
                node_id,
                task_name,
                ..
            }) => format!("{project}/{number} {node_id}/{task_name}"),
            _ => return "[Cairn]".to_string(),
        },
    };
    format!("[{speaker}]")
}

pub async fn enqueue(
    ledger: &LocalDb,
    address: &ConversationAddress,
    sender_home: &str,
    job_id: Option<&str>,
    content: &str,
    reply: Option<ledger::OutboundReply<'_>>,
) -> Result<String, String> {
    let id = Uuid::new_v4().to_string();
    let binding_ref = binding_ref(&id, sender_home);
    let conversation = address.to_string();
    let provider = address.provider().id();
    let intent = ledger::NewOutbound {
        id: &id,
        channel: provider,
        kind: KIND,
        binding_ref: &binding_ref,
        conversation: &conversation,
        job_id,
        rendered_text: content,
        rendering: "text",
        created_at: chrono::Utc::now().timestamp_millis(),
    };
    let inserted = match reply {
        Some(reply) => ledger::insert_reply_intent(ledger, &intent, reply).await?,
        None => ledger::insert_intent(ledger, &intent).await?,
    };
    if !inserted {
        return Err(format!(
            "agent message {id} collided with an existing channel_outbound intent"
        ));
    }
    super::submission::wake(provider);
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_ref_round_trips_the_sender_home() {
        for home in [
            "cairn://p/cairn/t/general",
            "cairn://p/cairn/4881/1/planner",
            "cairn://p/cairn/4881/1/builder/task/review",
        ] {
            let binding = binding_ref("intent-1", home);
            assert_eq!(sender_home(&binding), Some(home));
        }
        assert_eq!(sender_home("route:x:cairn://p/cairn/t/general"), None);
    }

    #[test]
    fn context_header_names_the_speaker() {
        assert_eq!(
            context_header("cairn://p/cairn/t/general"),
            "[cairn/general]"
        );
        assert_eq!(
            context_header("cairn://p/cairn/4881/1/planner"),
            "[cairn/4881 planner]"
        );
        assert_eq!(
            context_header("cairn://p/cairn/4881/1/builder/task/review"),
            "[cairn/4881 builder/review]"
        );
        assert_eq!(context_header("not a sender URI"), "[Cairn]");
    }
}
