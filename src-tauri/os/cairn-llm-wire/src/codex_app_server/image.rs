use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const IMAGE_GENERATION_ITEM: &str = "imageGeneration";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageGenerationItem {
    pub id: String,
    pub status: String,
    #[serde(default)]
    pub revised_prompt: Option<String>,
    #[serde(default)]
    pub result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saved_path: Option<String>,
    #[serde(default)]
    pub failure: Option<ImageGenerationFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ImageGenerationFailure {
    #[serde(rename_all = "camelCase")]
    UsageLimitExceeded {
        limit_id: String,
        #[serde(default)]
        resets_at: Option<i64>,
    },
    #[serde(other)]
    Other,
}

impl ImageGenerationItem {
    pub fn parse(item: &Value) -> Option<Self> {
        if item.get("type").and_then(Value::as_str) != Some(IMAGE_GENERATION_ITEM) {
            return None;
        }
        serde_json::from_value(item.clone()).ok()
    }

    pub fn is_completed(&self) -> bool {
        self.status == "completed"
    }
}
