use cairn_uri::{encode_path_segment, parse_uri, CairnResource};

use super::{bindings::BindingKind, ledger, ConversationAddress, ConversationProvider};
use cairn_core_base::storage::LocalDb;

pub const CHANNELS_URI: &str = "cairn://channels";

pub fn provider_uri(provider: ConversationProvider) -> String {
    format!("{CHANNELS_URI}/{}", provider.id())
}

pub fn discord_channel_name(target_uri: Option<&str>, project_key: &str, ambient: bool) -> String {
    if ambient {
        return "ambient".into();
    }
    let source = target_uri
        .and_then(|uri| uri.rsplit('/').next())
        .unwrap_or(project_key);
    let mut name = source
        .to_ascii_lowercase()
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' {
                character
            } else {
                '-'
            }
        })
        .collect::<String>();
    name.truncate(80);
    if name.is_empty() {
        "cairn".into()
    } else {
        name
    }
}

fn target_parts(target: &str) -> Option<(String, Option<String>)> {
    let parsed = parse_uri(target)?;
    if let Some((project, home)) = cairn_uri::thread_root(&parsed) {
        return Some((project, Some(home.path())));
    }
    match parsed {
        CairnResource::Project { project } => Some((project, None)),
        CairnResource::Issue { project, number } => Some((project, Some(number.to_string()))),
        _ => None,
    }
}

pub fn conversation_label(
    provider: ConversationProvider,
    conversation: &str,
    binding_kind: Option<&str>,
    target: Option<&str>,
    title: Option<&str>,
) -> String {
    let display = provider.display_name();
    match provider {
        ConversationProvider::Discord => {
            let ambient = binding_kind == Some(BindingKind::Ambient.as_str());
            match target.and_then(target_parts) {
                Some((project, segment)) => {
                    let name = discord_channel_name(target, &project, ambient || segment.is_none());
                    format!("#{name} · {project} · {display}")
                }
                None => format!("unbound channel · {display}"),
            }
        }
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

pub fn conversation_uri(
    provider: ConversationProvider,
    conversation: &str,
    binding_kind: Option<&str>,
    target: Option<&str>,
) -> Option<String> {
    let base = provider_uri(provider);
    match provider {
        ConversationProvider::Discord => {
            let kind = binding_kind?;
            if kind != BindingKind::Ambient.as_str() && kind != BindingKind::Structural.as_str() {
                return None;
            }
            match target_parts(target?)? {
                (project, None) => Some(format!("{base}/{}", encode_path_segment(&project))),
                (project, Some(segment)) => Some(format!(
                    "{base}/{}/{}",
                    encode_path_segment(&project),
                    encode_path_segment(&segment)
                )),
            }
        }
        ConversationProvider::Telegram | ConversationProvider::IMessage => {
            let destination = conversation.split_once(':')?.1;
            Some(format!("{base}/{}", encode_path_segment(destination)))
        }
    }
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
        let binding = self.primary();
        conversation_label(
            self.provider,
            &self.conversation,
            binding.map(|binding| binding.binding_kind.as_str()),
            binding.map(|binding| binding.target_uri.as_str()),
            title,
        )
    }
}

pub async fn resolve_conversation_uri(
    db: &LocalDb,
    provider: ConversationProvider,
    segments: &[String],
) -> Result<ResolvedConversation, String> {
    let base = provider_uri(provider);
    match provider {
        ConversationProvider::Discord => {
            let (target, kind) = match segments {
                [project] => (
                    cairn_uri::build_project_uri(&cairn_uri::canonical_project(project)),
                    BindingKind::Ambient,
                ),
                [project, segment] => {
                    let project = cairn_uri::canonical_project(project);
                    let target = match segment.parse::<i32>() {
                        Ok(number) => format!("{}/{number}", cairn_uri::build_project_uri(&project)),
                        Err(_) => cairn_uri::build_thread_uri(&project, &cairn_uri::ThreadHome::top(segment)),
                    };
                    (target, BindingKind::Structural)
                }
                _ => {
                    return Err(format!(
                        "A Discord conversation is {base}/PROJECT (the project's #ambient) or {base}/PROJECT/THREAD_OR_ISSUE; read {base} for the conversations you can reach"
                    ))
                }
            };
            let target = cairn_uri::canonicalize_uri_identity(&target);
            let binding = ledger::binding_for_target(db, provider.id(), &target, kind)
                .await?
                .ok_or_else(|| {
                    format!(
                        "No Discord channel is bound to {target}; read {base} for the conversations you can reach"
                    )
                })?;
            Ok(ResolvedConversation {
                provider,
                conversation: binding.conversation.clone(),
                bindings: vec![binding],
            })
        }
        ConversationProvider::Telegram | ConversationProvider::IMessage => {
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
            let bindings =
                ledger::bindings_for_conversation(db, provider.id(), &conversation).await?;
            Ok(ResolvedConversation {
                provider,
                conversation,
                bindings,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_name_a_conversation_without_its_provider_address() {
        let discord = ConversationProvider::Discord;
        assert_eq!(
            conversation_label(
                discord,
                "discord:1/9",
                Some("ambient"),
                Some("cairn://p/cairn"),
                None
            ),
            "#ambient · cairn · Discord"
        );
        assert_eq!(
            conversation_label(
                discord,
                "discord:1/2",
                Some("structural"),
                Some("cairn://p/cairn/channels"),
                None
            ),
            "#channels · cairn · Discord"
        );
        assert_eq!(
            conversation_label(
                discord,
                "discord:1/3",
                Some("structural"),
                Some("cairn://p/cairn/6772"),
                None
            ),
            "#6772 · cairn · Discord"
        );
        assert_eq!(
            conversation_label(
                ConversationProvider::Telegram,
                "telegram:42",
                None,
                None,
                Some("Ops")
            ),
            "Ops · Telegram"
        );
        assert_eq!(
            conversation_label(
                ConversationProvider::IMessage,
                "imessage:+15551234567",
                None,
                None,
                None
            ),
            "+15551234567 · iMessage"
        );
    }

    #[test]
    fn uris_use_cairn_names_where_a_name_exists() {
        let discord = ConversationProvider::Discord;
        assert_eq!(
            conversation_uri(
                discord,
                "discord:1/9",
                Some("ambient"),
                Some("cairn://p/cairn")
            ),
            Some("cairn://channels/discord/cairn".into())
        );
        assert_eq!(
            conversation_uri(
                discord,
                "discord:1/2",
                Some("structural"),
                Some("cairn://p/cairn/channels")
            ),
            Some("cairn://channels/discord/cairn/channels".into())
        );
        assert_eq!(
            conversation_uri(
                discord,
                "discord:1/3",
                Some("structural"),
                Some("cairn://p/cairn/6772")
            ),
            Some("cairn://channels/discord/cairn/6772".into())
        );
        assert_eq!(conversation_uri(discord, "discord:1/4", None, None), None);
        assert_eq!(
            conversation_uri(
                ConversationProvider::Telegram,
                "telegram:-100123",
                None,
                None
            ),
            Some("cairn://channels/telegram/-100123".into())
        );
        assert_eq!(
            conversation_uri(
                ConversationProvider::IMessage,
                "imessage:+15551234567",
                None,
                None
            ),
            Some("cairn://channels/imessage/%2B15551234567".into())
        );
    }

    #[tokio::test]
    async fn a_conversation_uri_resolves_through_its_binding() {
        let db = cairn_core_base::storage::migrated_test_db("channels-label-resolve.db").await;
        for (conversation, target, kind, classes) in [
            ("discord:1/9", "cairn://p/cairn", BindingKind::Ambient, 8),
            (
                "discord:1/2",
                "cairn://p/cairn/channels",
                BindingKind::Structural,
                15,
            ),
            (
                "discord:1/3",
                "cairn://p/cairn/6772",
                BindingKind::Structural,
                15,
            ),
        ] {
            assert!(
                ledger::bind_target(&db, "discord", conversation, target, kind, classes, 1)
                    .await
                    .unwrap()
            );
        }
        let resolve = |segments: &[&str]| {
            let db = &db;
            let segments = segments.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            async move { resolve_conversation_uri(db, ConversationProvider::Discord, &segments).await }
        };
        let ambient = resolve(&["cairn"]).await.unwrap();
        assert_eq!(ambient.conversation, "discord:1/9");
        assert_eq!(
            resolve(&["cairn", "channels"]).await.unwrap().conversation,
            "discord:1/2"
        );
        assert_eq!(
            resolve(&["cairn", "6772"]).await.unwrap().conversation,
            "discord:1/3"
        );
        let missing = resolve(&["cairn", "nope"]).await.unwrap_err();
        assert!(
            missing.contains("No Discord channel is bound to cairn://p/cairn/nope"),
            "{missing}"
        );
        assert!(resolve(&["a", "b", "c"]).await.is_err());

        let telegram =
            resolve_conversation_uri(&db, ConversationProvider::Telegram, &["42".to_string()])
                .await
                .unwrap();
        assert_eq!(telegram.conversation, "telegram:42");
        assert!(telegram.bindings.is_empty());
    }
}
