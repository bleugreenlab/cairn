mod arrivals;
mod attribution;
mod capture;
mod machines;
mod output;
#[cfg(test)]
mod profile_tests;
mod profiles;
#[cfg(test)]
mod region_tests;
mod regions;
mod rows;
mod split;
#[cfg(test)]
mod tests;

use super::corpus::*;
use super::sanitize::Provenance;
use arrivals::join_arrivals;
use attribution::{CommandCache, ObservationIndex};
use cairn_db::turso::Builder;
use capture::{read_capture, Capture};
use machines::{covered_runner_rows, fleet_timeline, retained_spans};
use output::{output_path, write_extracted};
use profiles::{index_profile_sources, profile_sources};
use regions::split_regions;
use rows::{query, Res, PROFILE};
use serde::{Deserialize, Serialize};
use split::SplitBuilder;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct ExtractOptions {
    pub clone: PathBuf,
    pub capacity_snapshot: CaptureSnapshot,
    pub capacity_snapshot_sha256: String,
    pub base_commit: String,
    pub suite_commands: BTreeMap<(String, String, String), String>,
    pub salt: [u8; 32],
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionSummary {
    pub corpus_id: String,
    pub tuning_sha256: String,
    pub heldout_sha256: String,
    pub tuning_coverage: Coverage,
    pub heldout_coverage: Coverage,
    pub schema_version: String,
    pub schema_ledger_sha256: String,
    pub capacity_source: String,
    pub capacity_snapshot_sha256: String,
    pub excluded_bursts: usize,
    pub tuning_exclusions: Exclusions,
    pub heldout_exclusions: Exclusions,
    pub outside_retained_spans: RunnerEventCoverage,
}
pub struct ExtractedCorpus {
    pub tuning: Corpus,
    pub heldout: Corpus,
    pub provenance: Provenance,
    pub summary: ExtractionSummary,
}
pub async fn extract_with_options(o: &ExtractOptions) -> Res<ExtractedCorpus> {
    cairn_db::storage::census::refuse_live_directory(&o.clone)?;
    if !o.clone.is_file() {
        return Err("clone does not exist".into());
    }
    // WHY: the engine must know the database is read-only, not only its file handles, because its
    // recovery and checkpoint paths consult this flag.
    let db = Builder::new_local(o.clone.to_str().ok_or("non-UTF8 path")?)
        .read_only(true)
        .build()
        .await
        .map_err(|e| e.to_string())?;
    let conn = db.connect().map_err(|e| e.to_string())?;
    let Capture {
        facts,
        grouped,
        runner_source,
        sanitizer: mut s,
    } = read_capture(&conn, o).await?;
    let observations = ObservationIndex::new(&facts.observations);
    let mut cache = CommandCache::default();
    let arrivals = join_arrivals(o, &facts, grouped, &observations, &mut cache, &mut s)?;
    let fleet = fleet_timeline(o, runner_source, &arrivals.history, &mut s)?;
    let regions = split_regions(&arrivals.history)?;
    let window_start = facts
        .first_v3_journal_at_ms
        .unwrap_or(arrivals.history.first().ok_or("no arrivals")?.queued);
    if let Some(cutoff) = facts.first_v3_journal_at_ms {
        s.provenance
            .time_origins
            .insert("first_v3_journal_at_ms".into(), cutoff);
    }
    s.provenance
        .time_origins
        .insert("extraction_start_unix_ms".into(), window_start);
    let profiles = query(&conn, PROFILE, &[0, 1, 2]).await?;
    let corpus_id = s.token(&format!("{}:{}", facts.schema_sha, facts.window_end));
    let profile_sources = profile_sources(o, &facts, &arrivals.history, &mut cache);
    let profile_index = index_profile_sources(&profile_sources);
    let builder = SplitBuilder {
        facts: &facts,
        observations: &observations,
        arrivals: &arrivals,
        fleet: &fleet,
        profiles: &profiles,
        profile_index: &profile_index,
        corpus_id: &corpus_id,
        boundary: regions.boundary,
        window_start,
    };
    let tuning = builder.build(Split::Tuning, &regions.tuning, &mut s)?;
    let heldout = builder.build(Split::Heldout, &regions.heldout, &mut s)?;
    split_separation(&tuning, &heldout)?;
    if facts.first_v3_journal_at_ms.is_some() {
        tuning.header.exclusions.require_freeze_coverage()?;
        heldout.header.exclusions.require_freeze_coverage()?;
    }
    let retained = retained_spans(tuning.traces.iter().chain(&heldout.traces), window_start)?;
    let inside: BTreeSet<usize> = covered_runner_rows(&fleet.runner_rows, &retained)
        .into_iter()
        .collect();
    let outside_retained_spans = RunnerEventCoverage::outside_retained_spans(
        fleet
            .runner_rows
            .iter()
            .enumerate()
            .filter(|(index, _)| !inside.contains(index))
            .map(|(_, row)| row.kind),
    )?;
    tuning.validate()?;
    heldout.validate()?;
    let summary = ExtractionSummary {
        corpus_id,
        tuning_sha256: sha256(&tuning.to_jsonl()?),
        heldout_sha256: sha256(&heldout.to_jsonl()?),
        tuning_coverage: tuning.header.command_class_coverage.clone(),
        heldout_coverage: heldout.header.command_class_coverage.clone(),
        schema_version: facts.version,
        schema_ledger_sha256: facts.schema_sha,
        capacity_source: "snapshot_at_extraction".into(),
        capacity_snapshot_sha256: o.capacity_snapshot_sha256.clone(),
        excluded_bursts: regions.excluded_bursts,
        tuning_exclusions: tuning.header.exclusions.clone(),
        heldout_exclusions: heldout.header.exclusions.clone(),
        outside_retained_spans,
    };
    Ok(ExtractedCorpus {
        tuning,
        heldout,
        provenance: s.provenance,
        summary,
    })
}
pub async fn extract(clone: &Path, out: &Path) -> Res<ExtractionSummary> {
    let clone = if clone.is_dir() {
        clone.join("cairn.db")
    } else {
        clone.to_path_buf()
    };
    let clone = clone.as_path();
    cairn_db::storage::census::refuse_live_directory(clone)?;
    let out = output_path(out)?;
    let snapshot = PathBuf::from(
        std::env::var_os("CAIRN_PLACEMENT_CAPACITY_SNAPSHOT")
            .ok_or("CAIRN_PLACEMENT_CAPACITY_SNAPSHOT required")?,
    );
    if !snapshot.is_absolute() {
        return Err("snapshot path must be absolute".into());
    }
    let bytes = std::fs::read(snapshot).map_err(|e| e.to_string())?;
    let capacity_snapshot = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    let mut salt = [0; 32];
    use rand::RngCore;
    rand::rngs::OsRng.fill_bytes(&mut salt);
    let options = ExtractOptions {
        clone: clone.into(),
        capacity_snapshot,
        capacity_snapshot_sha256: sha256(&bytes),
        base_commit: std::env::var("CAIRN_PLACEMENT_BASE_COMMIT")
            .map_err(|_| "CAIRN_PLACEMENT_BASE_COMMIT required")?,
        suite_commands: BTreeMap::new(),
        salt,
    };
    let data = extract_with_options(&options).await?;
    write_extracted(&out, &data)?;
    Ok(data.summary)
}
