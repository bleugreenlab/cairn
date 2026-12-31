use super::snapshot::IntegrationClaim;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceDomain {
    SourceHistory,
    SquashReceipts,
    RewriteReceipts,
    AcceptedClaims,
    ReceiptScanCommits,
    ReceiptScanEdges,
}

impl std::fmt::Display for EvidenceDomain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::SourceHistory => "source history",
            Self::SquashReceipts => "squash receipts",
            Self::RewriteReceipts => "rewrite structural/unknown receipts",
            Self::AcceptedClaims => "accepted source claims",
            Self::ReceiptScanCommits => "receipt scan predecessor-bearing commits",
            Self::ReceiptScanEdges => "receipt scan edges",
        })
    }
}

#[derive(Debug, Clone)]
pub enum AdvanceComputeError {
    Conflict(Box<crate::jj::ConflictDiagnostic>),
    BaseConflicted {
        base: String,
    },
    TimedOut,
    CoordinatesChanged,
    AmbiguousOwnership {
        commit: String,
    },
    UnknownEvidence {
        commit: String,
    },
    UnaccountedRemoteCommits {
        commits: Vec<String>,
    },
    EvidenceLimit {
        domain: EvidenceDomain,
        limit: usize,
    },
    HealRefused(Box<crate::jj::ConflictDiagnostic>),
    UnverifiedIntegration(Box<UnverifiedIntegration>),
    Repository(String),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UnverifiedIntegration {
    pub claims: Vec<IntegrationClaim>,
    pub paths: Vec<String>,
    pub reasons: Vec<String>,
}

impl std::fmt::Display for UnverifiedIntegration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let claims = self
            .claims
            .iter()
            .map(|pair| format!("{} claims Integrates: {}", pair.claim, pair.base))
            .collect::<Vec<_>>();
        write!(f, "Unverified integration: {}", claims.join("; "))?;
        if !self.paths.is_empty() {
            write!(
                f,
                ". Cannot account for the base changes on: {}",
                self.paths.join(", ")
            )?;
        }
        if !self.reasons.is_empty() {
            write!(f, ". {}", self.reasons.join("; "))?;
        }
        Ok(())
    }
}

impl std::fmt::Display for AdvanceComputeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict(diagnostic) => write!(
                f,
                "advance conflicts with base: {}",
                diagnostic.conflicting_paths().join(", ")
            ),
            Self::BaseConflicted { base } => {
                write!(f, "advance base `{base}` carries recorded conflicts")
            }
            Self::TimedOut => {
                f.write_str("detached branch advance timed out: operation budget exhausted")
            }
            Self::CoordinatesChanged => f.write_str("detached replay inputs changed"),
            Self::AmbiguousOwnership { commit } => write!(
                f,
                "merge `{commit}` requires complete declared-dependent ownership context"
            ),
            Self::EvidenceLimit { domain, limit } => write!(
                f,
                "{domain} exceeds the {limit}-entry bound; create a new branch from the current base while preserving its own changes"
            ),
            Self::UnaccountedRemoteCommits { commits } => {
                write!(f, "origin has unaccounted commits: {}", commits.join(", "))
            }
            Self::UnknownEvidence { commit } => write!(
                f,
                "advance evidence `{commit}` is not a full indexed commit"
            ),
            Self::HealRefused(diagnostic) => match &diagnostic.heal_refusal {
                Some(refusal) => refusal.fmt(f),
                None => write!(f, "{} refused", crate::jj::ANCESTRY_HEAL_GUARD),
            },
            Self::UnverifiedIntegration(refusal) => refusal.fmt(f),
            Self::Repository(error) => f.write_str(error),
        }
    }
}

impl std::error::Error for AdvanceComputeError {}

pub(super) fn compute_error(error: impl std::fmt::Display) -> AdvanceComputeError {
    let error = error.to_string();
    if crate::jj::is_jj_timeout_error(&error) {
        AdvanceComputeError::TimedOut
    } else {
        AdvanceComputeError::Repository(error)
    }
}
