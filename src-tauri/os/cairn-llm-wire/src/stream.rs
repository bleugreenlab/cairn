use crate::TurnUsage;
use serde_json::Value;

#[derive(Debug)]
pub struct StreamSummary {
    pub text: String,
    pub thinking: String,
    pub reasoning_details: Vec<Value>,
    pub usage: Option<TurnUsage>,
    pub generation_id: Option<String>,
    pub model: Option<String>,
}

pub trait StreamSink {
    fn append(&mut self, text: &str) -> Result<(), String>;
    fn append_thinking(&mut self, text: &str) -> Result<(), String>;
    fn finalize(&mut self, summary: StreamSummary) -> Result<(), String>;
}
