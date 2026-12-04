//! Thread lifetime on a shared app-server: `thread/unsubscribe`,
//! `thread/loaded/list`, and the turns `thread/read` records.
//!
//! Unsubscribing ends one client's subscription; it does not stop a running
//! turn, and Codex unloads the thread only once it has had no subscriber and
//! no activity for its unload delay (30 minutes upstream).

use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum ThreadUnsubscribeStatus {
    /// The thread was not loaded on this server at all.
    NotLoaded,
    /// Loaded, but this client held no subscription to it.
    NotSubscribed,
    Unsubscribed,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct ThreadUnsubscribeResponse {
    pub status: ThreadUnsubscribeStatus,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ThreadLoadedListResponse {
    /// Thread ids currently loaded in the server's memory.
    pub data: Vec<String>,
    /// Present while more pages remain.
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// `thread/read` with `includeTurns`, as far as a caller asks it which turns
/// are running: the server's own record, which a client that never saw a
/// turn start (an unsubscribed one, or one whose goal started it) can read.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct ThreadReadResponse {
    pub thread: ThreadRead,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct ThreadRead {
    /// Empty unless the read asked for `includeTurns`.
    #[serde(default)]
    pub turns: Vec<ThreadTurn>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct ThreadTurn {
    pub id: String,
    pub status: ThreadTurnStatus,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum ThreadTurnStatus {
    Completed,
    Interrupted,
    Failed,
    InProgress,
    /// A status this build does not know; never taken for running.
    #[serde(other)]
    Other,
}
