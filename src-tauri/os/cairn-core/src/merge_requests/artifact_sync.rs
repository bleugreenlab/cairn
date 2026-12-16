//! Values that carry create-pr artifact updates across the store-lock boundary.

/// What a gated caller was about to do, which its refusal says did not happen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatedAct {
    /// Store a new version of the create-pr artifact.
    NewVersion,
    /// Push the pull request's branch.
    Publish,
    /// Edit the pull request's title and body from a version already stored.
    ProseSync,
}

impl GatedAct {
    pub fn consequence(self) -> &'static str {
        match self {
            Self::NewVersion => "Nothing was written.",
            Self::Publish => "The branch was not published.",
            Self::ProseSync => "The pull request was not edited.",
        }
    }
}

/// Appended to a create-pr artifact write's summary when its pull-request
/// sync waits for the write to release its store lock. It stays in the report
/// recorded at the seal, so an interrupted write is replayed as pending, never
/// as synced; completion replaces it with what actually happened.
pub const DEFERRED_PR_SYNC_PENDING: &str =
    "pull request sync pending until this write releases its store lock (if this write is \
     interrupted, patch the artifact with action:\"publish\" or save it again to sync)";

/// A create-pr artifact version stored by a write that held its project's
/// store lock. Publishing the branch and editing the pull request are network
/// I/O that must not run under that lock, so the write runs this after it
/// releases the lock and its branch reservation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredPrSync {
    pub job_id: String,
    pub output_name: String,
    pub artifact_id: String,
    pub version: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferredPrSyncOutcome {
    /// This version's prose reached the pull request, and `submission` is what
    /// its publication submitted. `unfollowed` says why a newer version written
    /// during the sync is not on the pull request; it never changes this
    /// version's outcome.
    Synced {
        submission: Option<super::submission::SubmitOutcome>,
        unfollowed: Option<String>,
    },
    /// The job has no pull request yet; there is nothing to sync.
    NoPullRequest,
    /// A newer version replaced this one before its sync ran; that version's
    /// own write syncs it, and this older one must not overwrite it.
    Superseded { by_version: i32 },
    /// GitHub could not be reached, so the version's publication is held
    /// until it answers. `reply` says so.
    Held { reply: String },
}
