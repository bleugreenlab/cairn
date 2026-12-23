mod facts;
mod graph;
mod history;
mod manifests;
mod preflight;
mod query;

pub use graph::ImpactGraph;
pub use preflight::{preflight, Declaration, Finding, Preflight};
pub use query::{BranchChange, Impact, ImpactRequest, ImpactedFile, Reason, ReasonKind};

pub const HISTORY_DAYS: u32 = 365;

#[cfg(test)]
mod tests;
