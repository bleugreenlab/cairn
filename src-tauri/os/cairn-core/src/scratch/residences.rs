use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, UNIX_EPOCH};

use cairn_common::executor_protocol::{
    StoragePressureBand, IDLE_RETENTION_PRESSURE_FREE_BYTES, STORAGE_CRITICAL_FREE_BYTES,
};

use super::{
    decode_component, encode_component, is_job_dir_name, RESPONSE_SCRATCH_DIR, SCRATCH_MAP_DIR,
};
use crate::node_scratch::owner::{owner_fate, OwnerFate};
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, RowExt};

pub const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10 * 60);
const CENSUS_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);
const UNOWNED_QUIET_UNDER_PRESSURE: Duration = Duration::from_secs(24 * 60 * 60);
const UNOWNED_QUIET_WHEN_CRITICAL: Duration = Duration::from_secs(60 * 60);
pub const UNOWNED_QUIET_OUTSIDE_PRESSURE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub const UNOWNED_SIZE_FLOOR: u64 = 1024 * 1024;
#[doc(hidden)]
pub const RECLAIMING_PREFIX: &str = ".reclaiming-";
const REMOVALS_KEPT: usize = 20;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Owner {
    Live {
        jobs: Vec<String>,
    },
    Ended {
        jobs: Vec<String>,
        reason: &'static str,
    },
    Unowned,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Footprint {
    pub logical_bytes: u64,
    pub exclusive_bytes: u64,
    pub newest_write_unix_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub path: PathBuf,
    pub owner: Owner,
    pub footprint: Option<Footprint>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Removal {
    pub name: String,
    pub why: String,
    pub footprint: Footprint,
    pub at_unix_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lines {
    pub pressure_free_bytes: u64,
    pub critical_free_bytes: u64,
}

impl Default for Lines {
    fn default() -> Self {
        Self {
            pressure_free_bytes: IDLE_RETENTION_PRESSURE_FREE_BYTES,
            critical_free_bytes: STORAGE_CRITICAL_FREE_BYTES,
        }
    }
}

impl Lines {
    pub fn band(&self, free_bytes: u64) -> Option<StoragePressureBand> {
        if free_bytes <= self.critical_free_bytes {
            Some(StoragePressureBand::Critical)
        } else if free_bytes <= self.pressure_free_bytes {
            Some(StoragePressureBand::Pressure)
        } else {
            None
        }
    }
}

fn quiet_floor(band: StoragePressureBand) -> Duration {
    match band {
        StoragePressureBand::Pressure => UNOWNED_QUIET_UNDER_PRESSURE,
        StoragePressureBand::Critical => UNOWNED_QUIET_WHEN_CRITICAL,
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub count: usize,
    pub logical_bytes: u64,
    pub exclusive_bytes: u64,
}

impl Tally {
    fn add(&mut self, footprint: &Footprint) {
        self.count += 1;
        self.logical_bytes = self.logical_bytes.saturating_add(footprint.logical_bytes);
        self.exclusive_bytes = self
            .exclusive_bytes
            .saturating_add(footprint.exclusive_bytes);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PressurePass {
    pub at_unix_ms: u64,
    pub band: StoragePressureBand,
    pub free_bytes_before: u64,
    pub free_bytes_after: u64,
    pub asked_bytes: u64,
    pub credited_bytes: u64,
    pub removed: Vec<Removal>,
    pub kept_live: Tally,
    pub kept_quiet: Tally,
    pub kept_small: Tally,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Census {
    pub measured_at_unix_ms: u64,
    pub entries: Vec<Entry>,
}

#[derive(Clone, Debug, Default)]
pub struct Report {
    pub census: Option<Census>,
    pub removals: VecDeque<Removal>,
    pub quiet_removals: VecDeque<Removal>,
    pub quiet_reclaimed: Tally,
    pub pressure: Option<PressurePass>,
}

#[derive(Default)]
pub struct ResidenceState {
    pass: tokio::sync::Mutex<()>,
    report: Mutex<Report>,
}

impl ResidenceState {
    pub fn report(&self) -> Report {
        self.report.lock().unwrap().clone()
    }
}

#[doc(hidden)]
pub struct Candidate {
    pub name: String,
    pub path: PathBuf,
    pub registered: Vec<String>,
    pub unregistered_job: Option<String>,
}

#[doc(hidden)]
pub struct Scan {
    pub candidates: Vec<Candidate>,
    registrations: Vec<(String, String)>,
    staged: Vec<PathBuf>,
}

fn registrations(root: &Path) -> Vec<(String, String)> {
    let Ok(entries) = std::fs::read_dir(root.join(SCRATCH_MAP_DIR)) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let job = decode_component(entry.file_name().to_str()?)?;
            let name = std::fs::read_to_string(entry.path()).ok()?;
            let name = name.trim();
            is_job_dir_name(name).then(|| (job, name.to_owned()))
        })
        .collect()
}

#[cfg(unix)]
fn same_entry(left: &Path, right: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (
        std::fs::symlink_metadata(left),
        std::fs::symlink_metadata(right),
    ) {
        (Ok(left), Ok(right)) => left.dev() == right.dev() && left.ino() == right.ino(),
        _ => false,
    }
}

#[cfg(not(unix))]
fn same_entry(left: &Path, right: &Path) -> bool {
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

#[doc(hidden)]
pub fn scan(root: &Path) -> Scan {
    let registrations = registrations(root);
    let mut by_name: HashMap<&str, Vec<String>> = HashMap::new();
    for (job, name) in &registrations {
        by_name.entry(name.as_str()).or_default().push(job.clone());
    }
    // WHY: On case-folding volumes, spelling changes must not turn a registered live residence into unowned scratch.
    let mut by_folded: HashMap<String, Vec<&str>> = HashMap::new();
    for name in by_name.keys() {
        by_folded
            .entry(name.to_lowercase())
            .or_default()
            .push(*name);
    }
    let mut candidates = Vec::new();
    let mut staged = Vec::new();
    for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(RECLAIMING_PREFIX) {
            staged.push(path);
            continue;
        }
        if name == SCRATCH_MAP_DIR || name == RESPONSE_SCRATCH_DIR {
            continue;
        }
        let registered = match by_name.get(name.as_str()) {
            Some(jobs) => jobs.clone(),
            None => by_folded
                .get(&name.to_lowercase())
                .into_iter()
                .flatten()
                .filter(|spelling| same_entry(&root.join(spelling), &path))
                .flat_map(|spelling| by_name[spelling].iter().cloned())
                .collect(),
        };
        let unregistered_job = registered
            .is_empty()
            .then(|| decode_component(&name))
            .flatten()
            .filter(|job| !job.is_empty() && !job.contains('/'));
        candidates.push(Candidate {
            name,
            path,
            registered,
            unregistered_job,
        });
    }
    candidates.sort_by(|a, b| a.name.cmp(&b.name));
    Scan {
        candidates,
        registrations,
        staged,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum JobFate {
    Owner(OwnerFate),
    Missing,
}

pub(crate) async fn job_fate(
    dbs: &DbState,
    job_id: &str,
    owners: &mut HashMap<(Option<String>, Option<String>), OwnerFate>,
) -> JobFate {
    let db = match cairn_core_base::routing::routing_db_for_id(dbs, job_id).await {
        Ok(db) => db,
        Err(error) => return JobFate::Owner(OwnerFate::Unknown(error.to_string())),
    };
    let row = db
        .query_opt(
            "SELECT issue_id, thread_id FROM jobs WHERE id = ?1",
            (job_id.to_owned(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await;
    match row {
        Err(error) => JobFate::Owner(OwnerFate::Unknown(error.to_string())),
        Ok(None) => JobFate::Missing,
        Ok(Some(key)) => {
            if let Some(fate) = owners.get(&key) {
                return JobFate::Owner(fate.clone());
            }
            let fate = owner_fate(dbs, key.0.as_deref(), key.1.as_deref()).await;
            owners.insert(key, fate.clone());
            JobFate::Owner(fate)
        }
    }
}

pub(crate) fn held_jobs(orch: &Orchestrator) -> HashSet<String> {
    let mut held = orch.process_state.live_job_ids();
    held.extend(
        orch.repl_state
            .liveness()
            .into_iter()
            .filter(|(_, (alive, _))| *alive)
            .map(|((job, _), _)| job),
    );
    held
}

#[doc(hidden)]
pub fn classify(
    candidate: &Candidate,
    fates: &HashMap<String, JobFate>,
    held: &HashSet<String>,
) -> Owner {
    let jobs = if !candidate.registered.is_empty() {
        candidate.registered.clone()
    } else {
        match &candidate.unregistered_job {
            Some(job) if matches!(fates.get(job), Some(JobFate::Owner(_))) => vec![job.clone()],
            _ => return Owner::Unowned,
        }
    };
    let mut reason = None;
    for job in &jobs {
        if held.contains(job) {
            return Owner::Live { jobs };
        }
        match fates.get(job) {
            Some(JobFate::Missing) => {
                reason.get_or_insert("its job no longer exists");
            }
            Some(JobFate::Owner(OwnerFate::Ended(why))) => {
                reason.get_or_insert(*why);
            }
            _ => return Owner::Live { jobs },
        }
    }
    match reason {
        Some(reason) => Owner::Ended { jobs, reason },
        None => Owner::Live { jobs },
    }
}

fn unix_ms(time: std::time::SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

pub fn measure(path: &Path) -> Footprint {
    let mut footprint = Footprint::default();
    let mut pending = vec![path.to_path_buf()];
    while let Some(current) = pending.pop() {
        let Ok(metadata) = std::fs::symlink_metadata(&current) else {
            continue;
        };
        if let Ok(modified) = metadata.modified() {
            footprint.newest_write_unix_ms = footprint.newest_write_unix_ms.max(unix_ms(modified));
        }
        if metadata.is_dir() {
            if let Ok(children) = std::fs::read_dir(&current) {
                pending.extend(children.flatten().map(|child| child.path()));
            }
        } else if metadata.is_file() {
            footprint.logical_bytes = footprint.logical_bytes.saturating_add(metadata.len());
            footprint.exclusive_bytes = footprint
                .exclusive_bytes
                .saturating_add(cairn_common::cow::exclusive_bytes(&current, &metadata));
        }
    }
    footprint
}

pub(crate) fn remove_staged(path: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

pub(crate) fn stage(root: &Path, path: &Path) -> io::Result<PathBuf> {
    let staged = root.join(format!(
        "{RECLAIMING_PREFIX}{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::rename(path, &staged)?;
    Ok(staged)
}

fn remove(root: &Path, path: &Path) -> io::Result<()> {
    remove_staged(&stage(root, path)?)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn remove_for_test(root: &Path, path: &Path) -> io::Result<()> {
    remove(root, path)
}

fn remove_ended(root: &Path, entries: &mut Vec<Entry>, now_unix_ms: u64) -> Vec<Removal> {
    let mut removals = Vec::new();
    entries.retain(|entry| {
        let Owner::Ended { reason, .. } = &entry.owner else {
            return true;
        };
        let footprint = measure(&entry.path);
        match remove(root, &entry.path) {
            Ok(()) => {
                log::info!(
                    "scratch: removed {} ({} logical, {} exclusive): {reason}",
                    entry.name,
                    footprint.logical_bytes,
                    footprint.exclusive_bytes
                );
                removals.push(Removal {
                    name: entry.name.clone(),
                    why: (*reason).to_owned(),
                    footprint,
                    at_unix_ms: now_unix_ms,
                });
                false
            }
            Err(error) => {
                log::warn!(
                    "scratch: could not remove {} ({reason}); retried next pass: {error}",
                    entry.name
                );
                true
            }
        }
    });
    removals
}

fn remove_quiet_unowned(root: &Path, entries: &mut Vec<Entry>, now_unix_ms: u64) -> Vec<Removal> {
    let cutoff = now_unix_ms.saturating_sub(UNOWNED_QUIET_OUTSIDE_PRESSURE.as_millis() as u64);
    let mut removals = Vec::new();
    entries.retain(|entry| {
        let (Owner::Unowned, Some(footprint)) = (&entry.owner, entry.footprint) else {
            return true;
        };
        if footprint.newest_write_unix_ms > cutoff
            || footprint.exclusive_bytes < UNOWNED_SIZE_FLOOR
        {
            return true;
        }
        let last_write = rfc3339(footprint.newest_write_unix_ms);
        match remove(root, &entry.path) {
            Ok(()) => {
                log::info!(
                    "scratch: removed unowned {} ({} logical, {} exclusive): nothing written since {last_write}, seven days quiet",
                    entry.name,
                    footprint.logical_bytes,
                    footprint.exclusive_bytes
                );
                removals.push(Removal {
                    name: entry.name.clone(),
                    why: format!("unowned, nothing written since {last_write}, seven days quiet"),
                    footprint,
                    at_unix_ms: now_unix_ms,
                });
                false
            }
            Err(error) => {
                log::warn!(
                    "scratch: could not remove unowned {} (seven days quiet); retried next pass: {error}",
                    entry.name
                );
                true
            }
        }
    });
    removals
}

fn rfc3339(unix_ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(unix_ms as i64).map_or_else(
        || format!("{unix_ms} ms"),
        |at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    )
}

fn unregister_ended(root: &Path, registrations: &[(String, String)], ended_jobs: &HashSet<String>) {
    for (job, name) in registrations {
        if !ended_jobs.contains(job) || root.join(name).exists() {
            continue;
        }
        let record = root.join(SCRATCH_MAP_DIR).join(encode_component(job));
        match std::fs::remove_file(&record) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => log::warn!("scratch: could not unregister job {job}: {error}"),
        }
    }
}

fn pressure_pass(
    root: &Path,
    entries: &mut Vec<Entry>,
    lines: Lines,
    now_unix_ms: u64,
    free: &dyn Fn() -> Option<u64>,
) -> Option<PressurePass> {
    let free_bytes_before = free()?;
    let band = lines.band(free_bytes_before)?;
    let floor = quiet_floor(band);
    let cutoff = now_unix_ms.saturating_sub(floor.as_millis() as u64);
    let asked_bytes = lines
        .pressure_free_bytes
        .saturating_sub(free_bytes_before)
        .max(1);
    let mut kept_live = Tally::default();
    let mut kept_quiet = Tally::default();
    let mut kept_small = Tally::default();
    let mut candidates = Vec::new();
    for (at, entry) in entries.iter().enumerate() {
        let Some(footprint) = entry.footprint else {
            continue;
        };
        match entry.owner {
            Owner::Live { .. } => kept_live.add(&footprint),
            Owner::Unowned if footprint.newest_write_unix_ms > cutoff => kept_quiet.add(&footprint),
            Owner::Unowned if footprint.exclusive_bytes < UNOWNED_SIZE_FLOOR => {
                kept_small.add(&footprint)
            }
            Owner::Unowned => candidates.push((at, footprint)),
            Owner::Ended { .. } => {}
        }
    }
    candidates.sort_by(|(a_at, a), (b_at, b)| {
        b.exclusive_bytes
            .cmp(&a.exclusive_bytes)
            .then(a.newest_write_unix_ms.cmp(&b.newest_write_unix_ms))
            .then(entries[*a_at].name.cmp(&entries[*b_at].name))
    });
    let why = format!(
        "unowned, nothing written for {}h, taken under disk pressure ({band:?})",
        floor.as_secs() / 3600
    );
    let mut credited_bytes = 0_u64;
    let mut removed = Vec::new();
    let mut taken = HashSet::new();
    for (at, footprint) in candidates {
        if credited_bytes >= asked_bytes {
            break;
        }
        let entry = &entries[at];
        let ahead = free().unwrap_or(0);
        match remove(root, &entry.path) {
            Ok(()) => {
                let gained = free().unwrap_or(ahead).saturating_sub(ahead);
                credited_bytes =
                    credited_bytes.saturating_add(footprint.exclusive_bytes.max(gained));
                log::info!(
                    "scratch: removed {} under disk pressure ({band:?}): {} logical, {} exclusive, volume gained {gained}; nothing written since {}",
                    entry.name,
                    footprint.logical_bytes,
                    footprint.exclusive_bytes,
                    footprint.newest_write_unix_ms
                );
                removed.push(Removal {
                    name: entry.name.clone(),
                    why: why.clone(),
                    footprint,
                    at_unix_ms: now_unix_ms,
                });
                taken.insert(at);
            }
            Err(error) => log::warn!(
                "scratch: could not remove {} under disk pressure: {error}",
                entry.name
            ),
        }
    }
    let mut at = 0;
    entries.retain(|_| {
        let keep = !taken.contains(&at);
        at += 1;
        keep
    });
    Some(PressurePass {
        at_unix_ms: now_unix_ms,
        band,
        free_bytes_before,
        free_bytes_after: free().unwrap_or(free_bytes_before),
        asked_bytes,
        credited_bytes,
        removed,
        kept_live,
        kept_quiet,
        kept_small,
    })
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn pressure_pass_for_test(
    root: &Path,
    entries: &mut Vec<Entry>,
    lines: Lines,
    now_unix_ms: u64,
    free: &dyn Fn() -> Option<u64>,
) -> Option<PressurePass> {
    pressure_pass(root, entries, lines, now_unix_ms, free)
}

pub async fn maintain(orch: &Orchestrator) {
    let lines = orch.fleet.colocated_storage_lines().map_or_else(
        Lines::default,
        |(pressure_free_bytes, critical_free_bytes)| Lines {
            pressure_free_bytes,
            critical_free_bytes,
        },
    );
    let root = cairn_common::scratch::scratch_root();
    let volume = root.clone();
    let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
    tick(orch, root, lines, now, move || {
        cairn_common::volume::space(&volume)
            .ok()
            .map(|space| space.free_bytes)
    })
    .await;
    remove_ended_agy_sessions(orch, &cairn_common::paths::agy_sessions_root()).await;
    crate::execution::check_log_retention::remove_ended_check_logs(orch, now).await;
}

#[doc(hidden)]
pub async fn remove_ended_agy_sessions(orch: &Orchestrator, root: &Path) {
    let jobs: Vec<(String, PathBuf)> = std::fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let job = decode_component(entry.file_name().to_str()?)?;
            Some((job, entry.path()))
        })
        .collect();
    let mut owners = HashMap::new();
    for (job, path) in jobs {
        let fate = job_fate(&orch.db, &job, &mut owners).await;
        if !matches!(fate, JobFate::Missing | JobFate::Owner(OwnerFate::Ended(_)))
            || held_jobs(orch).contains(&job)
        {
            continue;
        }
        if let Err(error) = remove_staged(&path) {
            log::warn!(
                "scratch: could not remove {}; retried next pass: {error}",
                path.display()
            );
        }
    }
}

pub(crate) async fn tick<F>(
    orch: &Orchestrator,
    root: PathBuf,
    lines: Lines,
    now_unix_ms: u64,
    free: F,
) where
    F: Fn() -> Option<u64> + Send + Sync + 'static,
{
    let state = orch.host_scratch.clone();
    let _pass = state.pass.lock().await;
    crate::node_scratch::lifecycle::close_ended(orch).await;
    crate::node_scratch::lifecycle::retry_closed(orch).await;

    let scan_root = root.clone();
    let scan = match tokio::task::spawn_blocking(move || scan(&scan_root)).await {
        Ok(scan) => scan,
        Err(error) => {
            log::warn!("scratch: scanning {} failed: {error}", root.display());
            return;
        }
    };
    let jobs: BTreeSet<&String> = scan
        .registrations
        .iter()
        .map(|(job, _)| job)
        .chain(
            scan.candidates
                .iter()
                .filter_map(|candidate| candidate.unregistered_job.as_ref()),
        )
        .collect();
    let mut owners = HashMap::new();
    let mut fates = HashMap::new();
    for job in jobs {
        let fate = job_fate(&orch.db, job, &mut owners).await;
        fates.insert(job.clone(), fate);
    }
    let held = held_jobs(orch);
    let mut entries: Vec<Entry> = scan
        .candidates
        .iter()
        .map(|candidate| Entry {
            name: candidate.name.clone(),
            path: candidate.path.clone(),
            owner: classify(candidate, &fates, &held),
            footprint: None,
        })
        .collect();
    let ended_jobs: HashSet<String> = fates
        .iter()
        .filter(|(job, fate)| {
            !held.contains(*job)
                && matches!(fate, JobFate::Missing | JobFate::Owner(OwnerFate::Ended(_)))
        })
        .map(|(job, _)| job.clone())
        .collect();
    let census_stale = state
        .report
        .lock()
        .unwrap()
        .census
        .as_ref()
        .is_none_or(|census| {
            now_unix_ms.saturating_sub(census.measured_at_unix_ms)
                >= CENSUS_INTERVAL.as_millis() as u64
        });

    let work = tokio::task::spawn_blocking(move || {
        for staged in &scan.staged {
            if let Err(error) = remove_staged(staged) {
                log::warn!(
                    "scratch: could not finish removing {}: {error}",
                    staged.display()
                );
            }
        }
        let removals = remove_ended(&root, &mut entries, now_unix_ms);
        unregister_ended(&root, &scan.registrations, &ended_jobs);
        let pressured = free().is_some_and(|free_bytes| lines.band(free_bytes).is_some());
        let measured = census_stale || pressured;
        let mut pressure = None;
        let mut quiet = Vec::new();
        if measured {
            for entry in &mut entries {
                entry.footprint = Some(measure(&entry.path));
            }
            quiet = remove_quiet_unowned(&root, &mut entries, now_unix_ms);
            if pressured {
                pressure = pressure_pass(&root, &mut entries, lines, now_unix_ms, &free);
            }
        }
        (entries, removals, quiet, measured, pressure)
    })
    .await;
    let (entries, removals, quiet, measured, pressure) = match work {
        Ok(done) => done,
        Err(error) => {
            log::warn!("scratch: maintenance pass failed: {error}");
            return;
        }
    };

    let mut report = state.report.lock().unwrap();
    for removal in removals {
        report.removals.push_back(removal);
    }
    while report.removals.len() > REMOVALS_KEPT {
        report.removals.pop_front();
    }
    for removal in quiet {
        report.quiet_reclaimed.add(&removal.footprint);
        report.quiet_removals.push_back(removal);
    }
    while report.quiet_removals.len() > REMOVALS_KEPT {
        report.quiet_removals.pop_front();
    }
    if measured {
        report.census = Some(Census {
            measured_at_unix_ms: now_unix_ms,
            entries,
        });
    } else if let Some(census) = report.census.as_mut() {
        let footprints: HashMap<String, Option<Footprint>> = census
            .entries
            .drain(..)
            .map(|entry| (entry.name, entry.footprint))
            .collect();
        census.entries = entries
            .into_iter()
            .map(|mut entry| {
                entry.footprint = footprints.get(&entry.name).copied().flatten();
                entry
            })
            .collect();
    }
    if pressure.is_some() {
        report.pressure = pressure;
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn tick_for_test<F>(
    orch: &Orchestrator,
    root: PathBuf,
    lines: Lines,
    now_unix_ms: u64,
    free: F,
) where
    F: Fn() -> Option<u64> + Send + Sync + 'static,
{
    tick(orch, root, lines, now_unix_ms, free).await
}

pub async fn end_thread(orch: &Orchestrator, db: &LocalDb, thread_id: &str) {
    let jobs = match db
        .query_all(
            "SELECT id FROM jobs WHERE thread_id = ?1 AND issue_id IS NULL",
            (thread_id.to_owned(),),
            |row| row.text(0),
        )
        .await
    {
        Ok(jobs) => jobs,
        Err(error) => {
            log::warn!("scratch: list the jobs of closed thread {thread_id}: {error}");
            return;
        }
    };
    remove_for_jobs(orch, jobs).await;
}

pub(crate) async fn remove_for_jobs(orch: &Orchestrator, jobs: Vec<String>) -> bool {
    let held = held_jobs(orch);
    let (held, free): (Vec<String>, Vec<String>) =
        jobs.into_iter().partition(|job| held.contains(job));
    if !held.is_empty() {
        log::info!(
            "scratch: still running, so their residences stay until they stop: {}",
            held.join(", ")
        );
    }
    let removed = tokio::task::spawn_blocking(move || {
        let mut removed = true;
        for job in free {
            removed &= super::remove_job_scratch_dir(&job);
        }
        removed
    })
    .await
    .unwrap_or(false);
    removed && held.is_empty()
}
