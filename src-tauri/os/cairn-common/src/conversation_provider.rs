use serde::{Deserialize, Serialize};
use std::{error::Error, fmt, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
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
    type Err = UnknownConversationProvider;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.trim().to_ascii_lowercase();
        Self::ALL
            .into_iter()
            .find(|provider| provider.id() == value)
            .ok_or(UnknownConversationProvider(value))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownConversationProvider(pub String);

impl fmt::Display for UnknownConversationProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "unknown conversation provider `{}`; expected imessage or telegram",
            self.0
        )
    }
}

impl Error for UnknownConversationProvider {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_stored_word_is_the_provider_id() {
        for provider in ConversationProvider::ALL {
            let word = serde_json::to_value(provider).unwrap();
            assert_eq!(word, provider.id());
            assert_eq!(
                serde_json::from_value::<ConversationProvider>(word).unwrap(),
                provider
            );
            assert_eq!(provider.id().parse(), Ok(provider));
        }
        assert!(serde_json::from_str::<ConversationProvider>("\"sms\"").is_err());
    }
}
