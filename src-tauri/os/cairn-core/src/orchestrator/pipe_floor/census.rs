use std::collections::{BTreeMap, HashMap, HashSet};

use cairn_procmem::{FdCensus, FdCensusRow, PipeEnd, ProcessIdentity};
use serde::{Deserialize, Serialize};

const UNGROWN_REPORTED_BYTES: u32 = 16_384;

pub(crate) const TOP_FAMILIES: usize = 12;
pub(crate) const TOP_SESSIONS: usize = 10;

#[doc(hidden)]
pub const RUNNER_FAMILY: &str = "cairn-orch";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[doc(hidden)]
pub enum SessionState {
    Active,
    Idle,
    Pooled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct SessionProcess {
    pub run_id: String,
    pub job_id: Option<String>,
    pub session_id: Option<String>,
    pub family: String,
    pub state: SessionState,
    pub leader: Option<ProcessIdentity>,
}

#[doc(hidden)]
pub fn backend_family(backend: Option<&str>) -> String {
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
#[doc(hidden)]
pub struct AdmissionCounts {
    pub active: usize,
    pub idle: usize,
    pub protected: usize,
    pub pooled_codex_threads: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct CensusSummary {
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

#[doc(hidden)]
pub fn attribute(census: &FdCensus, sessions: &[SessionProcess], runner_pid: u32) -> Attribution {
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

    #[doc(hidden)]
    pub fn cairn_pipe_weight(&self) -> u64 {
        self.weight_including(&HashSet::new())
    }

    #[doc(hidden)]
    pub fn weight_including(&self, survivors: &HashSet<ProcessIdentity>) -> u64 {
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

    #[doc(hidden)]
    pub fn comparable(&self) -> bool {
        self.supported && !self.partial
    }

    #[doc(hidden)]
    pub fn session_pipe_weight(&self, run_id: &str) -> u64 {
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

    #[doc(hidden)]
    pub fn summary(&self, admission: AdmissionCounts) -> CensusSummary {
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
#[doc(hidden)]
pub struct FamilyDelta {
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

#[doc(hidden)]
pub fn family_delta(before: &Attribution, after: &Attribution) -> Vec<FamilyDelta> {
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
