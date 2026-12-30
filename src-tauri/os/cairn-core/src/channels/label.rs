use cairn_uri::encode_path_segment;

use super::{ledger, ConversationAddress, ConversationProvider};
use cairn_core_base::storage::LocalDb;

pub const CHANNELS_URI: &str = "cairn://channels";

pub fn provider_uri(provider: ConversationProvider) -> String {
    format!("{CHANNELS_URI}/{}", provider.id())
}

pub fn conversation_label(
    provider: ConversationProvider,
    conversation: &str,
    title: Option<&str>,
) -> String {
    let display = provider.display_name();
    match provider {
        ConversationProvider::Telegram => match title {
            Some(title) => format!("{title} · {display}"),
            None => format!("operator chat · {display}"),
        },
        ConversationProvider::IMessage => {
            let handle = conversation
                .strip_prefix("imessage:")
                .unwrap_or(conversation);
            format!("{handle} · {display}")
        }
    }
}

pub fn conversation_uri(provider: ConversationProvider, conversation: &str) -> Option<String> {
    let base = provider_uri(provider);
    let destination = conversation.split_once(':')?.1;
    Some(format!("{base}/{}", encode_path_segment(destination)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sender<'a> {
    Operator,
    Agent(&'a str),
    Route(&'a str),
    Cairn,
    Stranger(&'a str),
}

pub fn sender_label(sender: Sender<'_>) -> String {
    match sender {
        Sender::Operator => "operator".into(),
        Sender::Agent(home) => cairn_uri::canonicalize_uri_identity(home),
        Sender::Route(id) => format!("route {id}"),
        Sender::Cairn => "Cairn".into(),
        Sender::Stranger(id) => format!("unknown sender {id}"),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedConversation {
    pub provider: ConversationProvider,
    pub conversation: String,
    pub bindings: Vec<ledger::ActiveBinding>,
}

impl ResolvedConversation {
    pub fn primary(&self) -> Option<&ledger::ActiveBinding> {
        self.bindings.first()
    }

    pub fn label(&self, title: Option<&str>) -> String {
        conversation_label(self.provider, &self.conversation, title)
    }
}

pub async fn resolve_conversation_uri(
    db: &LocalDb,
    provider: ConversationProvider,
    segments: &[String],
) -> Result<ResolvedConversation, String> {
    let base = provider_uri(provider);
    let [destination] = segments else {
        return Err(format!(
            "A {} conversation is {base}/{}; read {base} for the conversations you can reach",
            provider.display_name(),
            if provider == ConversationProvider::Telegram {
                "CHAT_ID"
            } else {
                "HANDLE"
            }
        ));
    };
    let address = format!("{}:{destination}", provider.id())
        .parse::<ConversationAddress>()
        .map_err(|error| format!("{base}/{destination} names no conversation: {error}"))?;
    let conversation = address.to_string();
    let bindings = ledger::bindings_for_conversation(db, provider.id(), &conversation).await?;
    Ok(ResolvedConversation {
        provider,
        conversation,
        bindings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversations_use_their_titles_or_handles_and_encode_destinations() {
        assert_eq!(
            conversation_label(ConversationProvider::Telegram, "telegram:42", Some("Ops")),
            "Ops · Telegram"
        );
        assert_eq!(
            conversation_label(
                ConversationProvider::IMessage,
                "imessage:+15551234567",
                None
            ),
            "+15551234567 · iMessage"
        );
        assert_eq!(
            conversation_uri(ConversationProvider::Telegram, "telegram:-100123"),
            Some("cairn://channels/telegram/-100123".into())
        );
        assert_eq!(
            conversation_uri(ConversationProvider::IMessage, "imessage:+15551234567"),
            Some("cairn://channels/imessage/%2B15551234567".into())
        );
    }

    #[tokio::test]
    async fn a_conversation_uri_resolves_its_canonical_address_and_bindings() {
        let db = cairn_core_base::storage::migrated_test_db("channels-label-resolve.db").await;
        let target = "cairn://p/cairn/t/general";
        assert!(ledger::bind_target(
            &db,
            "telegram",
            "telegram:42",
            target,
            super::super::bindings::BindingKind::Structural,
            7,
            1,
        )
        .await
        .unwrap());
        let resolved =
            resolve_conversation_uri(&db, ConversationProvider::Telegram, &["42".into()])
                .await
                .unwrap();
        assert_eq!(resolved.conversation, "telegram:42");
        assert_eq!(resolved.primary().unwrap().target_uri, target);
        assert!(resolve_conversation_uri(
            &db,
            ConversationProvider::Telegram,
            &["a".into(), "b".into()]
        )
        .await
        .is_err());
    }
}
