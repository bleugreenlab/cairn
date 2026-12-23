mod facts;
mod graph;
mod history;
mod manifests;
mod preflight;
mod query;
mod shadow;

pub use shadow::{shadow_context, shadow_unit, ShadowContext, ShadowSegment};

pub use graph::ImpactGraph;
pub use preflight::{preflight, Declaration, Finding, Preflight};
pub use query::{BranchChange, Impact, ImpactRequest, ImpactedFile, Reason, ReasonKind};

pub const HISTORY_DAYS: u32 = 365;

#[cfg(test)]
mod tests;
