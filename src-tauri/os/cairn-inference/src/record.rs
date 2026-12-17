use serde::{Deserialize, Serialize};

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum RecordSource {
    Bginf,
    #[default]
    Cairn,
}

impl RecordSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bginf => "bginf",
            Self::Cairn => "cairn",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "bginf" => Some(Self::Bginf),
            "cairn" => Some(Self::Cairn),
            _ => None,
        }
    }
}
