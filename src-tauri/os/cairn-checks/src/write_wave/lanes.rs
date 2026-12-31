use super::*;

pub const DEFAULT_WRITE_CHECK_TIMEOUT_MS: u32 = 600_000;

#[doc(hidden)]
pub struct LaneAt<'a> {
    pub commit: &'a str,
    pub tree_hash: &'a str,
    pub keyed: &'a [(CheckPlan, String)],
    pub transport: &'a ContentTransport,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub struct WriteWaveSplit {
    pub fixers: Vec<usize>,
    pub verifiers: Vec<usize>,
    pub refused: Vec<(usize, String)>,
}

#[doc(hidden)]
pub fn split_write_wave(
    keyed: &[(CheckPlan, String)],
    checks: &HashMap<String, CheckCommand>,
    misses: &[usize],
    write_cell_platform: &str,
    write_cell_machine: &str,
) -> WriteWaveSplit {
    let mut split = WriteWaveSplit::default();
    for &index in misses {
        let name = &keyed[index].0.name;
        let Some(check) = checks.get(name).filter(|check| check.fixes) else {
            split.verifiers.push(index);
            continue;
        };
        let platforms = crate::check_identity::verdict_platforms(check);
        let cell = cairn_common::wire_vocabulary::PlatformSpec::of(write_cell_platform);
        if platforms.is_empty()
            || cairn_common::wire_vocabulary::platforms_admit(&platforms, cell.os, cell.arch)
        {
            split.fixers.push(index);
        } else {
            split.refused.push((
                index,
                format!(
                    "check `{name}` fixes files but its verdictPlatforms [{}] exclude the write cell on {write_cell_machine} ({write_cell_platform}); a fix folds only from the write cell. Widen verdictPlatforms or drop `fixes` in .cairn/config.yaml",
                    platforms.join(", ")
                ),
            ));
        }
    }
    split
}

pub struct FixerOutcome {
    pub result: Result<CheckExecResult, CheckExecutionFailure>,
    pub delta: Option<cairn_common::executor_protocol::MutationDelta>,
    pub cell: Option<(CellRequest, PathBuf)>,
}

pub fn fixer_outcome(
    index: usize,
    submitted: Result<PlannedCheckBatchOutcome, String>,
) -> FixerOutcome {
    match submitted {
        Ok(mut outcome) => FixerOutcome {
            result: outcome.results.remove(&index).unwrap_or_else(|| {
                Err(CheckExecutionFailure::substrate(
                    SubstrateFailureShape::Result,
                    format!("missing fixer outcome for plan index {index}"),
                ))
            }),
            delta: outcome.delta,
            cell: outcome.request.zip(outcome.store_dir),
        },
        Err(error) => FixerOutcome {
            result: Err(CheckExecutionFailure::substrate(
                SubstrateFailureShape::Dispatch,
                error,
            )),
            delta: None,
            cell: None,
        },
    }
}

pub const FOLD_HANDOFF_WAIT: std::time::Duration =
    std::time::Duration::from_millis(2 * DEFAULT_WRITE_CHECK_TIMEOUT_MS as u64);

#[doc(hidden)]
pub fn lane_key(project_id: &str, (plan, input_hash): &(CheckPlan, String)) -> LaneKey {
    LaneKey {
        project_id: project_id.to_string(),
        check_name: plan.name.clone(),
        input_hash: input_hash.clone(),
    }
}

#[doc(hidden)]
pub async fn lanes_left_to_run(
    db: Arc<LocalDb>,
    claims: &mut WaveClaims,
    scope: CheckReuseScope<'_>,
    keyed: &[(CheckPlan, String)],
    candidates: &[usize],
    effective_env: &[(String, String)],
    bound: std::time::Duration,
) -> (Vec<usize>, Vec<ClaimedElsewhere>) {
    let CheckReuseScope {
        project_id,
        governing_revision,
    } = scope;
    if candidates.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let keys: Vec<LaneKey> = candidates
        .iter()
        .map(|index| lane_key(project_id, &keyed[*index]))
        .collect();
    let elsewhere = claims.await_other_waves(&keys, bound).await;
    let left: Vec<usize> = candidates
        .iter()
        .copied()
        .filter(|index| {
            needs_execution(
                db.clone(),
                project_id,
                governing_revision,
                &keyed[*index].0,
                &keyed[*index].1,
                effective_env,
            )
        })
        .collect();
    let answered: Vec<ClaimedElsewhere> = elsewhere
        .into_iter()
        .filter(|lane| {
            !left
                .iter()
                .any(|index| keyed[*index].0.name == lane.check_name)
        })
        .collect();
    if !answered.is_empty() {
        log::info!(
            "when:write checks: fold reuses {} lane(s) another wave verified at the same key: {:?}",
            answered.len(),
            answered
                .iter()
                .map(|lane| format!("{} @ {}", lane.check_name, lane.commit))
                .collect::<Vec<_>>()
        );
    }
    (left, answered)
}

pub fn format_answered_elsewhere(answered: &[ClaimedElsewhere]) -> Option<String> {
    if answered.is_empty() {
        return None;
    }
    let mut by_commit: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for lane in answered {
        by_commit
            .entry(lane.commit.as_str())
            .or_default()
            .push(lane.check_name.as_str());
    }
    let named = by_commit
        .iter()
        .map(|(commit, names)| {
            format!(
                "{} from the wave at {}",
                names.join(", "),
                commit.get(..12).unwrap_or(commit)
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    Some(format!(
        "Reused, not run twice: {named}, which was already verifying the same inputs."
    ))
}
