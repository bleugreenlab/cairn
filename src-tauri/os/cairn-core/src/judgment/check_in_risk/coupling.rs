//! Structural coupling helper ($\gamma_{ij}$ prior for Phase 2 Stage 3 FACF).
//!
//! Pure sync core (`compute_structural_coupling`) + store wrapper
//! (`compute_structural_coupling_for_records`). Never called for merge-queue
//! routing in Phase 1; provides a deterministic `[0.0, 1.0]` prior with explicit
//! base-commit validity (`ExactBase` vs `CrossBaseApproximation`).

use std::collections::BTreeSet;

use cairn_db::storage::check_in_risk as db_store;
use cairn_db::storage::check_in_risk::RiskRecordId;
use cairn_db::storage::LocalDb;
use cairn_symbols::symbols::rust_arm0::{CheckInSymbolDelta, ModifiedApiSymbol};
use serde::{Deserialize, Serialize};

use super::CheckInRiskError;

/// Whether the two PR symbol deltas were computed against the exact same base commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CouplingValidity {
    ExactBase,
    CrossBaseApproximation,
}

/// One directional API-to-importer structural coupling edge between two PRs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiCouplingHit {
    pub symbol_name: String,
    pub symbol_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub source_crate: String,
    pub source_path: String,
    pub importer_crates: Vec<String>,
    pub importer_files: Vec<String>,
}

/// Pairwise structural coupling between two Check-In PRs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StructuralCoupling {
    pub validity: CouplingValidity,
    /// Strictly bounded in `[0.0, 1.0]` (`0.0` when completely disjoint).
    pub score: f64,
    pub shared_edited_files: Vec<String>,
    pub shared_edited_crates: Vec<String>,
    pub a_api_to_b_importers: Vec<ApiCouplingHit>,
    pub b_api_to_a_importers: Vec<ApiCouplingHit>,
    pub mutual_reverse_importer_overlap: Vec<String>,
}

/// Compute pairwise structural coupling purely from two [`CheckInSymbolDelta`] snapshots.
pub fn compute_structural_coupling(
    a: &CheckInSymbolDelta,
    b: &CheckInSymbolDelta,
) -> StructuralCoupling {
    let validity = if !a.base_commit_sha.is_empty() && a.base_commit_sha == b.base_commit_sha {
        CouplingValidity::ExactBase
    } else {
        CouplingValidity::CrossBaseApproximation
    };

    let a_files: BTreeSet<&str> = a.edited_files.iter().map(String::as_str).collect();
    let b_files: BTreeSet<&str> = b.edited_files.iter().map(String::as_str).collect();
    let shared_edited_files: Vec<String> = a_files
        .intersection(&b_files)
        .map(|s| (*s).to_string())
        .collect();

    let a_crates: BTreeSet<&str> = a.edited_crates.iter().map(String::as_str).collect();
    let b_crates: BTreeSet<&str> = b.edited_crates.iter().map(String::as_str).collect();
    let shared_edited_crates: Vec<String> = a_crates
        .intersection(&b_crates)
        .map(|s| (*s).to_string())
        .collect();

    let a_rev_crates: BTreeSet<&str> = a
        .reverse_importer_crates
        .iter()
        .map(String::as_str)
        .collect();
    let b_rev_crates: BTreeSet<&str> = b
        .reverse_importer_crates
        .iter()
        .map(String::as_str)
        .collect();
    let mutual_reverse_importer_overlap: Vec<String> = a_rev_crates
        .intersection(&b_rev_crates)
        .map(|s| (*s).to_string())
        .collect();

    let a_api_to_b_importers = directional_api_hits(a, b);
    let b_api_to_a_importers = directional_api_hits(b, a);

    // Deterministic monotonic saturation 1 - exp(-w) in [0.0, 1.0].
    // Completely disjoint PRs have w = 0.0 -> score = 0.0.
    let api_hits = (a_api_to_b_importers.len() + b_api_to_a_importers.len()) as f64;
    let shared_files = shared_edited_files.len() as f64;
    let shared_crates = shared_edited_crates.len() as f64;
    let mutual_rev = mutual_reverse_importer_overlap.len() as f64;

    let weight = 0.85 * api_hits + 0.70 * shared_files + 0.30 * shared_crates + 0.15 * mutual_rev;
    let score = if weight <= 0.0 {
        0.0
    } else {
        (1.0 - (-weight).exp()).clamp(0.0, 1.0)
    };

    StructuralCoupling {
        validity,
        score,
        shared_edited_files,
        shared_edited_crates,
        a_api_to_b_importers,
        b_api_to_a_importers,
        mutual_reverse_importer_overlap,
    }
}

fn directional_api_hits(
    modifier: &CheckInSymbolDelta,
    consumer: &CheckInSymbolDelta,
) -> Vec<ApiCouplingHit> {
    if modifier.modified_api_symbols.is_empty() || consumer.edited_files.is_empty() {
        return Vec::new();
    }
    let consumer_crates: BTreeSet<&str> =
        consumer.edited_crates.iter().map(String::as_str).collect();

    let mut hits: Vec<ApiCouplingHit> = Vec::new();
    for sym in &modifier.modified_api_symbols {
        let hit = match_symbol_to_consumer(sym, modifier, consumer, &consumer_crates);
        if let Some(h) = hit {
            hits.push(h);
        }
    }
    hits.sort();
    hits.dedup();
    hits
}

fn match_symbol_to_consumer(
    sym: &ModifiedApiSymbol,
    modifier: &CheckInSymbolDelta,
    consumer: &CheckInSymbolDelta,
    consumer_crates: &BTreeSet<&str>,
) -> Option<ApiCouplingHit> {
    let mut matched_files: BTreeSet<String> = BTreeSet::new();
    let mut matched_crates: BTreeSet<String> = BTreeSet::new();

    // 1. Source-qualified verified reverse-importer files targeting this symbol's
    //    exact source file or defining crate (never falling back to unverified flat lists).
    let mut qualified_importers: BTreeSet<&str> = BTreeSet::new();
    if let Some(files) = modifier
        .reverse_importers_by_source_file
        .get(&sym.source_path)
    {
        qualified_importers.extend(files.iter().map(String::as_str));
    }
    if let Some(files) = modifier.reverse_importers_by_crate.get(&sym.crate_name) {
        qualified_importers.extend(files.iter().map(String::as_str));
    }

    for cf in &consumer.edited_files {
        if qualified_importers.contains(cf.as_str()) {
            matched_files.insert(cf.clone());
            if let Some(cc) = consumer.file_crate_map.get(cf) {
                matched_crates.insert(cc.clone());
            }
        }
    }

    // 2. Direct same-crate edit: consumer edited files in the symbol's own defining crate.
    //    Transitive Cargo reverse-dependency crates WITHOUT verified import edges stay in
    //    `mutual_reverse_importer_overlap` and never manufacture per-symbol API hits.
    if consumer_crates.contains(sym.crate_name.as_str()) {
        matched_crates.insert(sym.crate_name.clone());
        for cf in &consumer.edited_files {
            if consumer.file_crate_map.get(cf).map(String::as_str) == Some(sym.crate_name.as_str())
            {
                matched_files.insert(cf.clone());
            }
        }
    }

    if matched_files.is_empty() && matched_crates.is_empty() {
        return None;
    }

    Some(ApiCouplingHit {
        symbol_name: sym.name.clone(),
        symbol_kind: sym.kind.clone(),
        owner: sym.owner.clone(),
        source_crate: sym.crate_name.clone(),
        source_path: sym.source_path.clone(),
        importer_crates: matched_crates.into_iter().collect(),
        importer_files: matched_files.into_iter().collect(),
    })
}

/// Load persisted `CheckInSymbolDelta`s for two evaluation records from `LocalDb`
/// and compute their [`StructuralCoupling`].
pub async fn compute_structural_coupling_for_records(
    db: &LocalDb,
    a: &RiskRecordId,
    b: &RiskRecordId,
) -> Result<StructuralCoupling, CheckInRiskError> {
    let row_a = db_store::get_evaluation(db, a)
        .await?
        .ok_or_else(|| CheckInRiskError::RecordNotFound(a.clone()))?;
    let row_b = db_store::get_evaluation(db, b)
        .await?
        .ok_or_else(|| CheckInRiskError::RecordNotFound(b.clone()))?;

    let delta_a_json = row_a
        .symbol_delta_json
        .as_deref()
        .ok_or_else(|| CheckInRiskError::MissingSymbolDelta(a.clone()))?;
    let delta_b_json = row_b
        .symbol_delta_json
        .as_deref()
        .ok_or_else(|| CheckInRiskError::MissingSymbolDelta(b.clone()))?;

    let delta_a: CheckInSymbolDelta = serde_json::from_str(delta_a_json)
        .map_err(|e| CheckInRiskError::InvalidSymbolDelta(format!("{}: {e}", a.0)))?;
    let delta_b: CheckInSymbolDelta = serde_json::from_str(delta_b_json)
        .map_err(|e| CheckInRiskError::InvalidSymbolDelta(format!("{}: {e}", b.0)))?;

    Ok(compute_structural_coupling(&delta_a, &delta_b))
}
