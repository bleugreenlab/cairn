pub use cairn_sandbox::*;

pub fn sandbox_applies(fence: cairn_db::models::Fence) -> bool {
    matches!(
        fence,
        cairn_db::models::Fence::Ask | cairn_db::models::Fence::Deny
    )
}
