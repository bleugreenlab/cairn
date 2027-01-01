pub use cairn_sandbox::*;

pub fn sandbox_applies(fence: cairn_db::models::Fence) -> bool {
    cairn_db::models::AgentReach::from(fence).is_sandboxed()
}
