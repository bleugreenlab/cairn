#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffClosed {
    BatchCancelled,
    ExecutorLinkDropped,
    BatchSettled,
    ContextDropped,
    ExecutorDidNotReannounce,
}

impl HandoffClosed {
    pub fn sentence(self) -> &'static str {
        WithdrawalCause::from(self).sentence()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WithdrawalCause {
    BatchCancelled,
    ExecutorLinkDropped,
    BatchSettled,
    ContextDropped,
    ExecutorDidNotReannounce,
    OperatorCompact,
    OperatorStop,
    ProviderChange,
    IssueMerged,
    IssueClosed,
    IssueDone,
    Superseded,
    Retracted,
    InlineDeadline,
}

impl From<HandoffClosed> for WithdrawalCause {
    fn from(cause: HandoffClosed) -> Self {
        match cause {
            HandoffClosed::BatchCancelled => Self::BatchCancelled,
            HandoffClosed::ExecutorLinkDropped => Self::ExecutorLinkDropped,
            HandoffClosed::BatchSettled => Self::BatchSettled,
            HandoffClosed::ContextDropped => Self::ContextDropped,
            HandoffClosed::ExecutorDidNotReannounce => Self::ExecutorDidNotReannounce,
        }
    }
}

impl WithdrawalCause {
    pub fn sentence(self) -> &'static str {
        match self {
            Self::BatchCancelled => "the batch that raised it was cancelled",
            Self::ExecutorLinkDropped => "the executor link dropped",
            Self::BatchSettled => {
                "the batch finished while this was still waiting, which means the executor \
                 stopped waiting before the inline budget"
            }
            Self::ContextDropped => "its batch context was dropped (cause not recorded)",
            Self::ExecutorDidNotReannounce => {
                "the executor reconnected without naming the batch that raised it"
            }
            Self::OperatorCompact => {
                "the operator compacted the session that raised it, which stopped that session"
            }
            Self::OperatorStop => "the operator stopped the work that raised it",
            Self::ProviderChange => {
                "the operator moved its session to another provider, which stopped that session"
            }
            Self::IssueMerged => "its issue was merged",
            Self::IssueClosed => "its issue was closed",
            Self::IssueDone => "its issue was resolved done",
            Self::Superseded => {
                "what it asked about changed before it was answered, and a newer question replaced it"
            }
            Self::Retracted => "its asker withdrew it",
            Self::InlineDeadline => {
                "the JavaScript cell stopped waiting; the requested action did not run"
            }
        }
    }
}
