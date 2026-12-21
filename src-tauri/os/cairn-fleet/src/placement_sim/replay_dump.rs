use super::corpus::{Corpus, Split, Trace};
use super::engine::TraceRun;
use super::service::ServiceModel;
use std::path::Path;

pub(super) type TraceRunner =
    fn(&Corpus, &Trace, &ServiceModel, u64, f64) -> Result<TraceRun, String>;

const MULTIPLIERS: [(&str, f64); 3] = [("x1.25", 1.25), ("x1.0", 1.0), ("x2.0", 2.0)];

pub(super) fn dump(
    fixtures: &Path,
    out: &Path,
    runner: TraceRunner,
    runner_kind: &str,
) -> Result<(), String> {
    if let Ok(mut existing) = std::fs::read_dir(out) {
        if existing.next().is_some() {
            return Err(format!("{} must be absent or empty", out.display()));
        }
    }
    let mut fixture_sha256 = serde_json::Map::new();
    let mut seeds = serde_json::Map::new();
    for (name, split) in [("tuning", Split::Tuning), ("heldout", Split::Heldout)] {
        let path = fixtures.join(format!("{name}.frozen.jsonl"));
        let bytes = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let super::FrozenSplit { corpus, baseline } = super::open_frozen(&bytes, split)?;
        fixture_sha256.insert(name.into(), super::corpus::sha256(&bytes).into());
        seeds.insert(name.into(), serde_json::json!(baseline.policy.seeds));
        let model = ServiceModel::build(&corpus);
        let mut by_entry = serde_json::Map::new();
        let arrivals = corpus.traces.iter().flat_map(|t| {
            t.arrivals
                .iter()
                .chain(t.initial_running.iter().map(|r| &r.arrival))
        });
        for arrival in arrivals {
            let class = serde_json::to_value(arrival.command_class).map_err(|e| e.to_string())?;
            by_entry.insert(arrival.id.clone(), class);
        }
        let classes = serde_json::json!({
            "other": cairn_common::executor_protocol::CellCommandClass::Other,
            "by_entry": by_entry,
        });
        write(
            &out.join(format!("{name}.classes.json")),
            &to_vec(&classes)?,
        )?;
        for &seed in &baseline.policy.seeds {
            for (label, multiplier) in MULTIPLIERS {
                let dir = out.join(format!("{name}-{seed}-{label}"));
                let runs = corpus
                    .traces
                    .iter()
                    .map(|trace| runner(&corpus, trace, &model, seed, multiplier))
                    .collect::<Result<Vec<_>, _>>()?;
                for (index, run) in runs.iter().enumerate() {
                    let table = to_vec(&run.reservation_table)?;
                    if super::corpus::sha256(&table) != run.reservation_digest {
                        return Err(format!(
                            "{name} seed {seed} {label} trace {}: the table does not hash to its digest",
                            run.trace_id
                        ));
                    }
                    write(&dir.join("tables").join(format!("{index}.json")), &table)?;
                }
                write(&dir.join("runs.json"), &to_vec(&runs)?)?;
                let metrics = super::metrics::flat(&super::metrics::measure(&runs))?;
                write(&dir.join("metrics.json"), &to_vec(&metrics)?)?;
            }
        }
    }
    let marker = serde_json::json!({
        "runner": runner_kind,
        "fixtures_sha256": fixture_sha256,
        "seeds": seeds,
        "multipliers": MULTIPLIERS.map(|(label, _)| label),
    });
    write(&out.join("dump.json"), &to_vec(&marker)?)
}

fn to_vec(value: &impl serde::Serialize) -> Result<Vec<u8>, String> {
    serde_json::to_vec(value).map_err(|e| e.to_string())
}

fn write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("{}: {e}", parent.display()))?;
    }
    std::fs::write(path, bytes).map_err(|e| format!("{}: {e}", path.display()))
}

pub(super) fn requested() -> Option<(std::path::PathBuf, std::path::PathBuf)> {
    let fixtures = std::env::var_os("CAIRN_PLACEMENT_REPLAY_FIXTURES")?;
    let out = std::env::var_os("CAIRN_PLACEMENT_REPLAY_DUMP")?;
    Some((fixtures.into(), out.into()))
}

#[test]
fn dump_production_replay() {
    let Some((fixtures, out)) = requested() else {
        return;
    };
    dump(
        &fixtures,
        &out.join("replayed"),
        super::engine::run_trace,
        "production",
    )
    .unwrap();
}
