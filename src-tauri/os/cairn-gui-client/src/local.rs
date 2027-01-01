use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::broadcast;

use crate::InvokeResponse;

// WHY: these commands are answered on this machine and never dialed; the runner goes on refusing
// them from a remote window.
#[async_trait]
pub trait LocalCommands: Send + Sync {
    fn commands(&self) -> &[&'static str];
    async fn invoke(&self, command: &str, args: Value) -> InvokeResponse;
    fn events(&self) -> broadcast::Receiver<String>;
}
