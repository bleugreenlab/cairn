use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DeliveryUrgency {
    Passive,
    Queue,
    Steer,
    Interrupt,
}

impl DeliveryUrgency {
    pub fn as_str(self) -> &'static str {
        match self {
            DeliveryUrgency::Passive => "passive",
            DeliveryUrgency::Queue => "queue",
            DeliveryUrgency::Steer => "steer",
            DeliveryUrgency::Interrupt => "interrupt",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "passive" => Ok(DeliveryUrgency::Passive),
            "queue" => Ok(DeliveryUrgency::Queue),
            "steer" => Ok(DeliveryUrgency::Steer),
            "interrupt" => Ok(DeliveryUrgency::Interrupt),
            other => Err(format!("invalid delivery urgency: {other}")),
        }
    }

    pub fn wakes_idle(self) -> bool {
        self >= DeliveryUrgency::Queue
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ChannelType {
    Project,
    Issue,
    Thread,
    Direct,
}

impl std::fmt::Display for ChannelType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ChannelType::Project => write!(f, "project"),
            ChannelType::Issue => write!(f, "issue"),
            ChannelType::Thread => write!(f, "thread"),
            ChannelType::Direct => write!(f, "direct"),
        }
    }
}

impl std::str::FromStr for ChannelType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "project" => Ok(ChannelType::Project),
            "issue" => Ok(ChannelType::Issue),
            "thread" => Ok(ChannelType::Thread),
            "direct" => Ok(ChannelType::Direct),
            _ => Err(format!("Unknown channel type: {}", s)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Wake {
    Passive,
    Wake,
    Interrupt,
}

impl Wake {
    pub fn as_str(self) -> &'static str {
        match self {
            Wake::Passive => "passive",
            Wake::Wake => "wake",
            Wake::Interrupt => "interrupt",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "passive" => Some(Wake::Passive),
            "wake" => Some(Wake::Wake),
            "interrupt" => Some(Wake::Interrupt),
            _ => None,
        }
    }

    pub fn wakes_idle(self) -> bool {
        matches!(self, Wake::Wake | Wake::Interrupt)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageRecipient {
    // WHY: rows written before recipients moved off messages, or before wake was
    // recorded, may lack a run row or a wake, so job_id and wake read as None.
    pub job_id: Option<String>,
    pub address: Option<String>,
    pub run_id_at_send: Option<String>,
    pub wake: Option<Wake>,
}

impl MessageRecipient {
    pub fn label(&self) -> String {
        match (&self.address, &self.run_id_at_send) {
            (Some(address), _) => address.clone(),
            (None, Some(run)) => format!("run {run} (no longer resolvable)"),
            (None, None) => "an unknown recipient".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub channel_type: ChannelType,
    pub channel_id: Option<String>,
    pub sender_run_id: Option<String>,
    pub sender_name: String,
    #[serde(default)]
    pub recipients: Vec<MessageRecipient>,
    pub content: String,
    pub created_at: i64,
    pub urgency: Option<DeliveryUrgency>,
    #[serde(default)]
    pub number: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_client: Option<ClientSender>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientSender {
    pub id: String,
    pub uri: String,
    pub label: String,
}
