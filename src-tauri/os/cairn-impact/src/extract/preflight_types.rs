use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SourceLocation {
    pub file: String,
    pub line: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PreflightFinding {
    pub check_id: String,
    pub file: String,
    pub line: u64,
    pub symbol: String,
    pub declaration: SourceLocation,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct CoverageReason {
    pub file: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StaticPreflightResult {
    fired: bool,
    findings: Vec<PreflightFinding>,
    coverage: Vec<CoverageReason>,
}

impl StaticPreflightResult {
    pub fn new(mut findings: Vec<PreflightFinding>, mut coverage: Vec<CoverageReason>) -> Self {
        findings.sort();
        findings.dedup();
        coverage.sort();
        coverage.dedup();
        Self {
            fired: !findings.is_empty(),
            findings,
            coverage,
        }
    }

    #[cfg(test)]
    pub fn fired(&self) -> bool {
        self.fired
    }
    #[cfg(test)]
    pub fn findings(&self) -> &[PreflightFinding] {
        &self.findings
    }
    pub fn into_findings(self) -> Vec<PreflightFinding> {
        self.findings
    }
    pub fn coverage(&self) -> &[CoverageReason] {
        &self.coverage
    }
}
