//! How a launched stdio MCP server tells the process that launched it that
//! its tools are listed, without a round trip through the daemon.
//!
//! An agent CLI that spawns its MCP servers lazily (Antigravity's `agy acp`)
//! needs to know when Cairn's server has answered `tools/list` before it sends
//! the first real prompt. The launcher names a fresh file per server and per
//! launch in that server's environment; the server writes it each time it
//! answers `tools/list`; the launcher watches for it. Nothing in the path
//! depends on the daemon being responsive, so a just-booted, busy daemon
//! cannot delay or drop the signal.
//!
//! The file grants nothing. A forged one could only make the launcher start
//! its first turn before the tools are loaded, which is a correctness failure
//! rather than a privilege one, and writing it needs write access to the
//! session's private residence.

/// The variable naming the file a stdio MCP server writes after answering
/// `tools/list`. Unset, the server writes nothing.
pub const TOOLS_LISTED_FILE_ENV: &str = "CAIRN_TOOLS_LISTED_FILE";
