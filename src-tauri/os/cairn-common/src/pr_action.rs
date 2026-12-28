#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrAction {
    MergeWhenReady,
    CancelMerge,
    Merge,
    Close,
    Refresh,
    Publish,
}

impl PrAction {
    pub const ALL: [Self; 6] = [
        Self::MergeWhenReady,
        Self::CancelMerge,
        Self::Merge,
        Self::Close,
        Self::Refresh,
        Self::Publish,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MergeWhenReady => "merge_when_ready",
            Self::CancelMerge => "cancel_merge",
            Self::Merge => "merge",
            Self::Close => "close",
            Self::Refresh => "refresh",
            Self::Publish => "publish",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|action| action.as_str() == name)
    }

    pub fn accepted_beside(others: &[&str]) -> String {
        others
            .iter()
            .copied()
            .chain(Self::ALL.map(Self::as_str))
            .collect::<Vec<_>>()
            .join("|")
    }
}
