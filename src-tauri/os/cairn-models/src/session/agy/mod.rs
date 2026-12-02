//! Antigravity's CLI (`agy`) as an agent session: the operator's installed,
//! unmodified binary in headless stream-json mode, signed in by the operator
//! in their own interactive `agy` session. Cairn supplies the instructions,
//! the messages, and its MCP server; agy runs its own agent loop and makes its
//! own model calls. Cairn never reads, copies, or refreshes agy's credentials
//! and never calls Google's endpoints.
//!
//! [`launch`] is what one process is started with. The wire it speaks is
//! `cairn-llm-wire`'s `agy_stream`. Not yet a [`crate::interface::session::SessionProvider`]:
//! the provider, its runtime, and its catalog entry build on these pieces
//! (cairn/7967).
pub mod launch;
