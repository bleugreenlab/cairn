use super::rows::{Historical, Observation};
use super::ExtractOptions;
use std::collections::BTreeMap;

pub(super) type ExecutorKey<'a> = (&'a str, u64);
const JOIN_TOLERANCE_MS: u64 = 2000;

pub(super) fn time_range<T>(
    values: &[T],
    at: impl Fn(&T) -> u64,
    start: u64,
    end: u64,
) -> std::ops::Range<usize> {
    values.partition_point(|v| at(v) < start)..values.partition_point(|v| at(v) <= end)
}

pub(super) fn claim_range<T>(
    values: &[T],
    at: impl Fn(&T) -> u64,
    center: u64,
) -> std::ops::Range<usize> {
    time_range(
        values,
        at,
        center.saturating_sub(JOIN_TOLERANCE_MS),
        center.saturating_add(JOIN_TOLERANCE_MS),
    )
}

pub(super) struct ClaimSeries {
    times: Vec<u64>,
    min_indices: Vec<usize>,
}

impl ClaimSeries {
    fn new(mut claims: Vec<(u64, usize)>) -> Self {
        claims.sort_unstable();
        claims.dedup();
        let (times, indices): (Vec<_>, Vec<_>) = claims.into_iter().unzip();
        let n = times.len();
        let mut min_indices = vec![usize::MAX; n];
        min_indices.extend(indices);
        for i in (1..n).rev() {
            min_indices[i] = min_indices[2 * i].min(min_indices[2 * i + 1]);
        }
        Self { times, min_indices }
    }

    pub(super) fn first(&self, at: u64) -> Option<usize> {
        let range = claim_range(&self.times, |t| *t, at);
        let n = self.times.len();
        let (mut lo, mut hi) = (range.start + n, range.end + n);
        let mut first = usize::MAX;
        while lo < hi {
            if lo % 2 == 1 {
                first = first.min(self.min_indices[lo]);
                lo += 1;
            }
            if hi % 2 == 1 {
                hi -= 1;
                first = first.min(self.min_indices[hi]);
            }
            lo /= 2;
            hi /= 2;
        }
        (first != usize::MAX).then_some(first)
    }
}

pub(super) fn index_claims<'a>(
    history: impl IntoIterator<Item = &'a Historical>,
) -> BTreeMap<ExecutorKey<'a>, ClaimSeries> {
    let mut indexed = BTreeMap::<_, Vec<_>>::new();
    for (i, h) in history.into_iter().enumerate() {
        let Some(at) = h.claim else { continue };
        // WHY: attribution uses any journal event's executor, at the entry's final claim time.
        for r in &h.rows {
            if let Some(machine) = r.machine.as_deref() {
                indexed
                    .entry((machine, r.generation))
                    .or_default()
                    .push((at, i));
            }
        }
    }
    indexed
        .into_iter()
        .map(|(key, claims)| (key, ClaimSeries::new(claims)))
        .collect()
}

pub(super) struct ObservationIndex<'a> {
    pub(super) by_executor: BTreeMap<ExecutorKey<'a>, Vec<(usize, &'a Observation)>>,
    pub(super) by_time: Vec<(usize, &'a Observation)>,
    pub(super) time_order_changed: bool,
}

impl<'a> ObservationIndex<'a> {
    pub(super) fn new(observations: &'a [Observation]) -> Self {
        let mut observations_by_executor = BTreeMap::<ExecutorKey<'_>, Vec<_>>::new();
        let mut observations_by_time: Vec<_> = observations.iter().enumerate().collect();
        let time_order_changed = !observations_by_time.is_sorted_by_key(|(_, obs)| obs.at);
        if time_order_changed {
            observations_by_time.sort_by_key(|(_, obs)| obs.at);
        }
        for &(i, obs) in &observations_by_time {
            observations_by_executor
                .entry((&obs.machine, obs.generation))
                .or_default()
                .push((i, obs));
        }
        Self {
            by_executor: observations_by_executor,
            by_time: observations_by_time,
            time_order_changed,
        }
    }
}

#[derive(Default)]
pub(super) struct CommandCache {
    configs: BTreeMap<(String, String), Option<serde_yaml::Value>>,
    commands: BTreeMap<(String, String, String), Option<ResolvedCommand>>,
}

#[derive(Clone)]
pub(super) struct ResolvedCommand {
    pub(super) command: String,
    pub(super) identity: Option<String>,
}
fn revision_checks(repo: &str, revision: &str) -> Option<serde_yaml::Value> {
    if revision.is_empty() || revision.starts_with('-') {
        return None;
    }
    let output = cairn_common::git_command::git()
        .args([
            "-C",
            repo,
            "show",
            &format!("{revision}:.cairn/config.yaml"),
        ])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let mut config: serde_yaml::Value = serde_yaml::from_slice(&output.stdout).ok()?;
    Some(std::mem::take(config.get_mut("checks")?))
}

fn revision_command(
    configs: &mut BTreeMap<(String, String), Option<serde_yaml::Value>>,
    repo: &str,
    revision: &str,
    suite: &str,
) -> Option<ResolvedCommand> {
    let checks = configs
        .entry((repo.into(), revision.into()))
        .or_insert_with(|| revision_checks(repo, revision))
        .as_ref()?;
    let check: cairn_config::project_settings::CheckCommand =
        serde_yaml::from_value(checks.get(suite)?.clone()).ok()?;
    Some(ResolvedCommand {
        identity: Some(crate::check_declaration::configured_check_resource_key(
            suite, &check,
        )),
        command: check.command,
    })
}
pub(super) fn command(
    o: &ExtractOptions,
    repos: &BTreeMap<String, String>,
    cache: &mut CommandCache,
    p: &str,
    r: &str,
    s: &str,
) -> Option<ResolvedCommand> {
    let key = (p.into(), r.into(), s.into());
    if let Some(cmd) = o.suite_commands.get(&key) {
        return Some(ResolvedCommand {
            command: cmd.clone(),
            identity: None,
        });
    }
    cache
        .commands
        .entry(key)
        .or_insert_with(|| {
            let repo = repos.get(p)?;
            revision_command(&mut cache.configs, repo, r, s)
                .or_else(|| revision_command(&mut cache.configs, repo, &o.base_commit, s))
        })
        .clone()
}
