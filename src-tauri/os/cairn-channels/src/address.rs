use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use std::{error::Error, fmt, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConversationProvider {
    IMessage,
    Telegram,
}

impl ConversationProvider {
    pub const ALL: [Self; 2] = [Self::IMessage, Self::Telegram];

    pub const fn id(self) -> &'static str {
        match self {
            Self::IMessage => "imessage",
            Self::Telegram => "telegram",
        }
    }

    pub const fn display_name(self) -> &'static str {
        match self {
            Self::IMessage => "iMessage",
            Self::Telegram => "Telegram",
        }
    }
}

impl fmt::Display for ConversationProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.id())
    }
}

impl FromStr for ConversationProvider {
    type Err = ConversationAddressError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "imessage" => Ok(Self::IMessage),
            "telegram" => Ok(Self::Telegram),
            provider => Err(ConversationAddressError::UnknownProvider(
                provider.to_string(),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConversationDestination {
    IMessage { handle: String },
    Telegram { chat_id: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationAddress {
    destination: ConversationDestination,
}

impl ConversationAddress {
    pub fn imessage(handle: &str) -> Result<Self, ConversationAddressError> {
        let handle = normalize_imessage_handle(handle);
        if handle.is_empty() {
            return Err(ConversationAddressError::Malformed {
                provider: ConversationProvider::IMessage,
                message: "iMessage handle must not be empty".into(),
            });
        }
        Ok(Self {
            destination: ConversationDestination::IMessage { handle },
        })
    }

    pub fn telegram(chat_id: &str) -> Result<Self, ConversationAddressError> {
        let chat_id =
            chat_id
                .trim()
                .parse::<i64>()
                .map_err(|_| ConversationAddressError::Malformed {
                    provider: ConversationProvider::Telegram,
                    message: "Telegram chat ID must be a signed integer".into(),
                })?;
        Ok(Self {
            destination: ConversationDestination::Telegram { chat_id },
        })
    }

    pub const fn provider(&self) -> ConversationProvider {
        match self.destination {
            ConversationDestination::IMessage { .. } => ConversationProvider::IMessage,
            ConversationDestination::Telegram { .. } => ConversationProvider::Telegram,
        }
    }

    pub const fn destination(&self) -> &ConversationDestination {
        &self.destination
    }
}

impl FromStr for ConversationAddress {
    type Err = ConversationAddressError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (provider, destination) = value.split_once(':').ok_or_else(|| {
            ConversationAddressError::MissingProviderSeparator(value.trim().to_string())
        })?;
        match ConversationProvider::from_str(provider)? {
            ConversationProvider::IMessage => Self::imessage(destination),
            ConversationProvider::Telegram => Self::telegram(destination),
        }
    }
}

impl fmt::Display for ConversationAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.destination {
            ConversationDestination::IMessage { handle } => {
                write!(formatter, "imessage:{handle}")
            }
            ConversationDestination::Telegram { chat_id } => {
                write!(formatter, "telegram:{chat_id}")
            }
        }
    }
}

impl Serialize for ConversationAddress {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for ConversationAddress {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConversationAddressError {
    MissingProviderSeparator(String),
    UnknownProvider(String),
    Malformed {
        provider: ConversationProvider,
        message: String,
    },
}

impl fmt::Display for ConversationAddressError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingProviderSeparator(address) => write!(
                formatter,
                "conversation address `{address}` must begin with a provider followed by ':'"
            ),
            Self::UnknownProvider(provider) => write!(
                formatter,
                "unknown conversation provider `{provider}`; expected imessage or telegram"
            ),
            Self::Malformed { message, .. } => formatter.write_str(message),
        }
    }
}

impl Error for ConversationAddressError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ConversationCapabilities {
    pub append_to_conversation: bool,
    pub create_into_container: bool,
}

pub const fn conversation_capabilities(
    _provider: ConversationProvider,
) -> ConversationCapabilities {
    ConversationCapabilities {
        append_to_conversation: true,
        create_into_container: false,
    }
}

pub fn normalize_imessage_handle(handle: &str) -> String {
    let trimmed = handle.trim();
    if trimmed.contains('@') {
        return trimmed.to_lowercase();
    }
    let has_plus = trimmed.starts_with('+');
    let digits: String = trimmed.chars().filter(char::is_ascii_digit).collect();
    if digits.is_empty() {
        trimmed.to_lowercase()
    } else if digits.len() == 11 && digits.starts_with('1') {
        digits[1..].to_string()
    } else if has_plus {
        format!("+{digits}")
    } else {
        digits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_normalize_and_round_trip() {
        let cases = [
            (" IMessage: USER@Example.COM ", "imessage:user@example.com"),
            ("TELEGRAM: -00123 ", "telegram:-123"),
        ];
        for (input, canonical) in cases {
            let parsed: ConversationAddress = input.parse().unwrap();
            assert_eq!(parsed.to_string(), canonical);
            assert_eq!(canonical.parse::<ConversationAddress>().unwrap(), parsed);
            assert_eq!(
                serde_json::to_string(&parsed).unwrap(),
                format!("\"{canonical}\"")
            );
            assert_eq!(
                serde_json::from_str::<ConversationAddress>(&format!("\"{canonical}\"")).unwrap(),
                parsed
            );
        }
    }

    #[test]
    fn malformed_addresses_have_human_messages() {
        assert_eq!(
            "linear:cairn-1"
                .parse::<ConversationAddress>()
                .unwrap_err()
                .to_string(),
            "unknown conversation provider `linear`; expected imessage or telegram"
        );
        assert_eq!(
            "telegram:operator"
                .parse::<ConversationAddress>()
                .unwrap_err()
                .to_string(),
            "Telegram chat ID must be a signed integer"
        );
        assert_eq!(
            "discord:1/2"
                .parse::<ConversationAddress>()
                .unwrap_err()
                .to_string(),
            "unknown conversation provider `discord`; expected imessage or telegram"
        );
    }

    #[test]
    fn transports_append_to_conversations_but_do_not_create_containers() {
        for provider in ConversationProvider::ALL {
            assert_eq!(
                conversation_capabilities(provider),
                ConversationCapabilities {
                    append_to_conversation: true,
                    create_into_container: false,
                }
            );
        }
    }
}
