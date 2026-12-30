#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatedAct {
    NewVersion,
    Publish,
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

pub const DEFERRED_PR_SYNC_PENDING: &str =
    "pull request sync pending until this write releases its store lock; Cairn can resume sync from the saved artifact version";

// WHY: Run deferred sync after releasing both the store lock and branch reservation; its network
// I/O may not run under the lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredPrSync {
    pub job_id: String,
    pub output_name: String,
    pub artifact_id: String,
    pub version: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferredPrSyncOutcome {
    Synced {
        submission: Option<super::submission::SubmitOutcome>,
    },
    Held {
        reply: String,
    },
    Moot {
        reply: String,
    },
}
