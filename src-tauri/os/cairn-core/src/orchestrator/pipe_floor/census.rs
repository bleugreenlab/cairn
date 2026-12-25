use std::collections::{BTreeMap, HashMap, HashSet};

use cairn_procmem::{FdCensus, FdCensusRow, PipeEnd, ProcessIdentity};
use serde::{Deserialize, Serialize};

const UNGROWN_REPORTED_BYTES: u32 = 16_384;

pub(crate) const TOP_FAMILIES: usize = 12;
pub(crate) const TOP_SESSIONS: usize = 10;

pub(crate) const RUNNER_FAMILY: &str = "cairn-orch";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[doc(hidden)]
pub enum SessionState {
    Active,
    Idle,
    Pooled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SessionProcess {
    pub run_id: String,
    pub job_id: Option<String>,
    pub session_id: Option<String>,
    pub family: String,
    pub state: SessionState,
    pub leader: Option<ProcessIdentity>,
}

pub(crate) fn backend_family(backend: Option<&str>) -> String {
    match backend.unwrap_or("claude") {
        "claude" | "claude-cli" | "" => "claude-cli".into(),
        other => other.into(),
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct FamilyCount {
    pub family: String,
    pub processes: u32,
    pub pipe_fds: u64,
    #[serde(default)]
    pub pipe_buffer_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct SessionCount {
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    pub family: String,
    pub state: SessionState,
    pub processes: u32,
    pub pipe_fds: u64,
    #[serde(default)]
    pub pipe_buffer_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AdmissionCounts {
    pub active: usize,
    pub idle: usize,
    pub protected: usize,
    pub pooled_codex_threads: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CensusSummary {
    pub supported: bool,
    pub partial: bool,
    pub unreadable: u32,
    pub took_ms: u64,
    pub processes: u32,
    pub pipe_fds: u64,
    pub families: Vec<FamilyCount>,
    pub sessions: Vec<SessionCount>,
    pub admission: AdmissionCounts,
    #[serde(default)]
    pub host_grown_pipes: u64,
    #[serde(default)]
    pub pipe_buffer_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct CountedProcess {
    pub family: String,
    pub pipe_fds: u32,
    pub pipes: Vec<PipeEnd>,
}

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct Attribution {
    pub supported: bool,
    pub partial: bool,
    pub unreadable: u32,
    pub took_ms: u64,
    pub families: BTreeMap<String, FamilyCount>,
    pub sessions: Vec<SessionCount>,
    pub trees: HashMap<String, Vec<ProcessIdentity>>,
    pub processes: HashMap<ProcessIdentity, CountedProcess>,
    pub pipe_buffers_measured: bool,
    pub cairn_pairs: HashMap<u64, u32>,
    pub cairn_pipe_fds: u64,
    pub host_grown_pipes: u64,
    pub host_pipe_buffer_bytes: u64,
}

#[derive(Default)]
struct Pairs(HashMap<u64, u32>);

impl Pairs {
    fn add(&mut self, pipes: &[PipeEnd]) {
        for pipe in pipes {
            self.0.insert(pipe.pair, pipe.buffer_bytes);
        }
    }

    fn bytes(&self) -> u64 {
        self.0.values().map(|bytes| u64::from(*bytes)).sum()
    }

    fn grown(&self) -> u64 {
        self.0
            .values()
            .filter(|bytes| **bytes > UNGROWN_REPORTED_BYTES)
            .count() as u64
    }
}

pub(crate) fn family_of(row: &FdCensusRow) -> String {
    let name = row
        .path_basename
        .as_deref()
        .filter(|name| !name.is_empty())
        .unwrap_or(&row.comm);
    match name {
        name if name.starts_with("python") => "python".into(),
        "bash" | "zsh" | "fish" | "sh" | "dash" => "shell".into(),
        name => name.into(),
    }
}

pub(crate) fn attribute(
    census: &FdCensus,
    sessions: &[SessionProcess],
    runner_pid: u32,
) -> Attribution {
    let mut children: HashMap<u32, Vec<&FdCensusRow>> = HashMap::new();
    for row in &census.processes {
        children.entry(row.parent_pid).or_default().push(row);
    }
    let mut attribution = Attribution {
        supported: census.supported,
        partial: census.partial,
        unreadable: census.unreadable,
        took_ms: census.took_ms,
        pipe_buffers_measured: census.pipe_buffers_measured,
        ..Attribution::default()
    };
    let mut host = Pairs::default();
    for row in &census.processes {
        host.add(&row.pipes);
    }
    attribution.host_grown_pipes = host.grown();
    attribution.host_pipe_buffer_bytes = host.bytes();
    let mut cairn = Pairs::default();
    let mut family_pairs: HashMap<String, Pairs> = HashMap::new();
    let mut claimed: HashSet<u32> = HashSet::new();
    let mut count = |attribution: &mut Attribution, row: &FdCensusRow, family: &str| {
        family_pairs
            .entry(family.to_string())
            .or_default()
            .add(&row.pipes);
        let entry = attribution
            .families
            .entry(family.to_string())
            .or_insert_with(|| FamilyCount {
                family: family.to_string(),
                ..FamilyCount::default()
            });
        entry.processes += 1;
        entry.pipe_fds += u64::from(row.pipe_fds);
        attribution.processes.insert(
            row.identity(),
            CountedProcess {
                family: family.to_string(),
                pipe_fds: row.pipe_fds,
                pipes: row.pipes.clone(),
            },
        );
    };
    if let Some(runner) = census.row(runner_pid) {
        claimed.insert(runner.pid);
        cairn.add(&runner.pipes);
        attribution.cairn_pipe_fds += u64::from(runner.pipe_fds);
        count(&mut attribution, runner, RUNNER_FAMILY);
    }
    for session in sessions {
        let mut tree = Vec::new();
        let mut pipe_fds = 0u64;
        let mut pairs = Pairs::default();
        let leader = session.leader.and_then(|leader| {
            census
                .row(leader.pid)
                .filter(|row| row.start == leader.start_time)
        });
        if let Some(leader) = leader {
            let mut frontier = vec![leader];
            while let Some(row) = frontier.pop() {
                if !claimed.insert(row.pid) {
                    continue;
                }
                tree.push(row.identity());
                pipe_fds += u64::from(row.pipe_fds);
                pairs.add(&row.pipes);
                cairn.add(&row.pipes);
                count(&mut attribution, row, &session.family);
                if let Some(next) = children.get(&row.pid) {
                    frontier.extend(next.iter().copied());
                }
            }
        }
        attribution.sessions.push(SessionCount {
            run_id: session.run_id.clone(),
            session_id: session.session_id.clone(),
            job_id: session.job_id.clone(),
            family: session.family.clone(),
            state: session.state,
            processes: tree.len() as u32,
            pipe_fds,
            pipe_buffer_bytes: pairs.bytes(),
        });
        attribution.cairn_pipe_fds += pipe_fds;
        attribution.trees.insert(session.run_id.clone(), tree);
    }
    attribution.cairn_pairs = cairn.0;
    for row in &census.processes {
        if !claimed.contains(&row.pid) {
            count(&mut attribution, row, &family_of(row));
        }
    }
    for (name, pairs) in family_pairs {
        if let Some(family) = attribution.families.get_mut(&name) {
            family.pipe_buffer_bytes = pairs.bytes();
        }
    }
    attribution
}

impl Attribution {
    pub(crate) fn pipe_fds(&self) -> u64 {
        self.families.values().map(|family| family.pipe_fds).sum()
    }

    pub(crate) fn cairn_pipe_weight(&self) -> u64 {
        self.weight_including(&HashSet::new())
    }

    pub(crate) fn weight_including(&self, survivors: &HashSet<ProcessIdentity>) -> u64 {
        let alive: Vec<&CountedProcess> = survivors
            .iter()
            .filter_map(|process| self.processes.get(process))
            .collect();
        if self.pipe_buffers_measured {
            let mut pairs = self.cairn_pairs.clone();
            for process in alive {
                for pipe in &process.pipes {
                    pairs.insert(pipe.pair, pipe.buffer_bytes);
                }
            }
            pairs.values().map(|bytes| u64::from(*bytes)).sum()
        } else {
            self.cairn_pipe_fds
                + alive
                    .iter()
                    .map(|process| u64::from(process.pipe_fds))
                    .sum::<u64>()
        }
    }

    pub(crate) fn comparable(&self) -> bool {
        self.supported && !self.partial
    }

    pub(crate) fn session_pipe_weight(&self, run_id: &str) -> u64 {
        self.sessions
            .iter()
            .find(|session| session.run_id == run_id)
            .map_or(0, |session| {
                if self.pipe_buffers_measured {
                    session.pipe_buffer_bytes
                } else {
                    session.pipe_fds
                }
            })
    }

    pub(crate) fn summary(&self, admission: AdmissionCounts) -> CensusSummary {
        let mut families: Vec<FamilyCount> = self.families.values().cloned().collect();
        families.sort_by(|a, b| b.pipe_fds.cmp(&a.pipe_fds).then(a.family.cmp(&b.family)));
        families.truncate(TOP_FAMILIES);
        let mut sessions = self.sessions.clone();
        sessions.sort_by(|a, b| b.pipe_fds.cmp(&a.pipe_fds).then(a.run_id.cmp(&b.run_id)));
        sessions.truncate(TOP_SESSIONS);
        CensusSummary {
            supported: self.supported,
            partial: self.partial,
            unreadable: self.unreadable,
            took_ms: self.took_ms,
            processes: self.processes.len() as u32,
            pipe_fds: self.pipe_fds(),
            families,
            sessions,
            admission,
            host_grown_pipes: self.host_grown_pipes,
            pipe_buffer_bytes: self.host_pipe_buffer_bytes,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FamilyDelta {
    pub family: String,
    pub before: u64,
    pub after: u64,
    #[serde(default)]
    pub before_bytes: u64,
    #[serde(default)]
    pub after_bytes: u64,
}

impl FamilyDelta {
    pub(crate) fn change(&self) -> i64 {
        self.after as i64 - self.before as i64
    }
}

pub(crate) fn family_delta(before: &Attribution, after: &Attribution) -> Vec<FamilyDelta> {
    let names: HashSet<&String> = before
        .families
        .keys()
        .chain(after.families.keys())
        .collect();
    let counts = |attribution: &Attribution, name: &String| {
        attribution
            .families
            .get(name)
            .map_or((0, 0), |family| (family.pipe_fds, family.pipe_buffer_bytes))
    };
    let mut deltas: Vec<FamilyDelta> = names
        .into_iter()
        .map(|name| {
            let (before_fds, before_bytes) = counts(before, name);
            let (after_fds, after_bytes) = counts(after, name);
            FamilyDelta {
                family: name.clone(),
                before: before_fds,
                after: after_fds,
                before_bytes,
                after_bytes,
            }
        })
        .filter(|delta| delta.before != delta.after || delta.before_bytes != delta.after_bytes)
        .collect();
    deltas.sort_by(|a, b| {
        b.change()
            .abs()
            .cmp(&a.change().abs())
            .then(a.family.cmp(&b.family))
    });
    deltas.truncate(TOP_FAMILIES);
    deltas
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_procmem::identity::StartKey;

    fn row(pid: u32, parent: u32, name: &str, pipes: u32) -> FdCensusRow {
        FdCensusRow {
            pid,
            start: StartKey(pid as u64, 0),
            parent_pid: parent,
            comm: name.into(),
            path_basename: Some(name.into()),
            pipe_fds: pipes,
            total_fds: pipes + 3,
            pipes: Vec::new(),
        }
    }

    fn census(rows: Vec<FdCensusRow>) -> FdCensus {
        FdCensus {
            processes: rows,
            supported: true,
            ..FdCensus::default()
        }
    }

    #[test]
    fn sessions_claim_their_trees_before_families_and_a_versioned_cli_is_found_by_its_leader() {
        let census = census(vec![
            row(1, 0, "launchd", 0),
            row(10, 1, "cairn-orch", 99),
            FdCensusRow {
                path_basename: None,
                ..row(20, 10, "2.1.3", 12)
            },
            row(21, 20, "node", 4),
            row(30, 10, "cairn-exec", 22),
            row(31, 30, "bash", 6),
            row(40, 1, "python3.12", 8),
        ]);
        let session = SessionProcess {
            run_id: "run".into(),
            job_id: Some("job".into()),
            session_id: Some("session".into()),
            family: backend_family(None),
            state: SessionState::Idle,
            leader: Some(ProcessIdentity {
                pid: 20,
                start_time: StartKey(20, 0),
            }),
        };
        let attribution = attribute(&census, &[session], 10);
        let family = |name: &str| {
            attribution
                .families
                .get(name)
                .map(|f| (f.processes, f.pipe_fds))
        };
        assert_eq!(family(RUNNER_FAMILY), Some((1, 99)));
        assert_eq!(family("claude-cli"), Some((2, 16)), "the CLI and its child");
        assert_eq!(family("node"), None, "the session's node child rolls up");
        assert_eq!(family("cairn-exec"), Some((1, 22)));
        assert_eq!(family("shell"), Some((1, 6)));
        assert_eq!(family("python"), Some((1, 8)));
        assert_eq!(attribution.sessions[0].pipe_fds, 16);
        assert_eq!(attribution.trees["run"].len(), 2);
        let summary = attribution.summary(AdmissionCounts::default());
        assert_eq!(summary.pipe_fds, 99 + 16 + 22 + 6 + 8);
        assert_eq!(summary.families[0].family, RUNNER_FAMILY);
    }

    #[test]
    fn a_recycled_leader_pid_claims_nothing() {
        let census = census(vec![row(20, 1, "other", 5)]);
        let session = SessionProcess {
            run_id: "run".into(),
            job_id: None,
            session_id: None,
            family: "codex".into(),
            state: SessionState::Idle,
            leader: Some(ProcessIdentity {
                pid: 20,
                start_time: StartKey(1, 0),
            }),
        };
        let attribution = attribute(&census, &[session], 99);
        assert_eq!(attribution.sessions[0].processes, 0);
        assert_eq!(attribution.families["other"].pipe_fds, 5);
    }

    #[test]
    fn the_delta_names_the_largest_moves_first() {
        let before = attribute(
            &census(vec![row(1, 0, "claude", 40), row(2, 0, "node", 10)]),
            &[],
            0,
        );
        let after = attribute(&census(vec![row(2, 0, "node", 12)]), &[], 0);
        let delta = family_delta(&before, &after);
        assert_eq!(
            delta,
            vec![
                FamilyDelta {
                    family: "claude".into(),
                    before: 40,
                    after: 0,
                    before_bytes: 0,
                    after_bytes: 0,
                },
                FamilyDelta {
                    family: "node".into(),
                    before: 10,
                    after: 12,
                    before_bytes: 0,
                    after_bytes: 0,
                },
            ]
        );
    }

    fn pipe(pair: u64, buffer_bytes: u32) -> PipeEnd {
        PipeEnd { pair, buffer_bytes }
    }

    #[test]
    fn a_pipe_held_by_the_runner_and_a_session_counts_once_in_each() {
        let mut runner = row(10, 1, "cairn-orch", 2);
        runner.pipes = vec![pipe(7, 65_536), pipe(9, 16_384)];
        let mut cli = row(20, 10, "claude", 2);
        cli.pipes = vec![pipe(7, 65_536), pipe(8, 16_384)];
        let mut child = row(21, 20, "node", 1);
        child.pipes = vec![pipe(8, 16_384)];
        let mut other = row(40, 1, "clang", 1);
        other.pipes = vec![pipe(30, 65_536)];
        let census = FdCensus {
            pipe_buffers_measured: true,
            ..census(vec![runner, cli, child, other])
        };
        let session = SessionProcess {
            run_id: "run".into(),
            job_id: None,
            session_id: None,
            family: "claude-cli".into(),
            state: SessionState::Idle,
            leader: Some(ProcessIdentity {
                pid: 20,
                start_time: StartKey(20, 0),
            }),
        };
        let attribution = attribute(&census, &[session], 10);
        assert_eq!(attribution.sessions[0].pipe_buffer_bytes, 65_536 + 16_384);
        assert_eq!(attribution.session_pipe_weight("run"), 65_536 + 16_384);
        assert_eq!(
            attribution.cairn_pipe_weight(),
            65_536 + 16_384 + 16_384,
            "pairs 7, 8 and 9 once each; clang's is not Cairn's"
        );
        assert_eq!(
            attribution.families["claude-cli"].pipe_buffer_bytes,
            65_536 + 16_384
        );
        let summary = attribution.summary(AdmissionCounts::default());
        assert_eq!(summary.host_grown_pipes, 2, "pairs 7 and 30");
        assert_eq!(summary.pipe_buffer_bytes, 65_536 * 2 + 16_384 * 2);

        let unmeasured = FdCensus {
            pipe_buffers_measured: false,
            ..census.clone()
        };
        let session = SessionProcess {
            run_id: "run".into(),
            job_id: None,
            session_id: None,
            family: "claude-cli".into(),
            state: SessionState::Idle,
            leader: Some(ProcessIdentity {
                pid: 20,
                start_time: StartKey(20, 0),
            }),
        };
        let attribution = attribute(&unmeasured, &[session], 10);
        assert_eq!(attribution.cairn_pipe_weight(), 2 + 2 + 1);
        assert_eq!(attribution.session_pipe_weight("run"), 3);
    }

    #[test]
    fn an_orphan_keeps_its_pipes_in_the_weight_as_a_survivor() {
        let mut runner = row(10, 1, "cairn-orch", 1);
        runner.pipes = vec![pipe(9, 16_384)];
        let mut orphan = row(21, 1, "node", 1);
        orphan.pipes = vec![pipe(8, 65_536)];
        let census = FdCensus {
            pipe_buffers_measured: true,
            ..census(vec![runner, orphan])
        };
        let attribution = attribute(&census, &[], 10);
        assert_eq!(attribution.cairn_pipe_weight(), 16_384);
        let survivors = HashSet::from([ProcessIdentity {
            pid: 21,
            start_time: StartKey(21, 0),
        }]);
        assert_eq!(attribution.weight_including(&survivors), 16_384 + 65_536);
        let gone = HashSet::from([ProcessIdentity {
            pid: 22,
            start_time: StartKey(22, 0),
        }]);
        assert_eq!(attribution.weight_including(&gone), 16_384);
        assert!(attribution.comparable());
        let partial = attribute(
            &FdCensus {
                partial: true,
                ..census
            },
            &[],
            10,
        );
        assert!(!partial.comparable());
    }
}
