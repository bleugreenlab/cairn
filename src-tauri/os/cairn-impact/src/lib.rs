mod bloom;
mod calibration;
mod extract;
mod facts;
mod graph;
mod history;
mod identifiers;
mod manifests;
mod preflight;
mod query;
mod shadow;

pub use shadow::{shadow_context, shadow_unit, ShadowContext, ShadowSegment};

pub use calibration::{Calibration, Decision, Instinct1Calibrator, ModelScores};
pub use extract::{canonical_segments, declarations, Declaration as SourceDeclaration, Segment};
pub use graph::ImpactGraph;
pub use identifiers::{changed_symbols, ChangedSymbol, MAX_SEED_SYMBOLS};

pub const BRIDGE_TOKEN_IDS: [u32; 4] = [200053, 200054, 200055, 200056];
pub use preflight::{preflight, Declaration, Finding, Preflight};
pub use query::{BranchChange, Impact, ImpactRequest, ImpactedFile, Reason, ReasonKind};

pub const HISTORY_DAYS: u32 = 365;

#[cfg(test)]
mod tests;
