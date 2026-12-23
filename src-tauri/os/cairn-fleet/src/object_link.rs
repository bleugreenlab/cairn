use cairn_common::executor_protocol::{BlobServing, ObjectTransferCoordinate, RepositoryIdentity};
use cairn_config::fleet::ObjectMirrorSettings;
use cairn_core_base::object_plane::ObjectPlaneState;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Mutex,
    time::Instant,
};

const MAX_PENDING_PER_MIRROR: usize = 4096;

#[derive(Default)]
pub struct ObjectLink(pub Mutex<LinkState>);

#[derive(Default)]
pub struct LinkState {
    pub revoked: bool,
    pub opt_out_sent: bool,
    pub proof_jkt: Option<String>,
    pub mirror: Option<Mirror>,
    pub drains_reports: bool,
}

pub struct Mirror {
    pub caps: ObjectMirrorSettings,
    pub keys: Vec<cairn_common::object_grant::VerifyingKey>,
    pub serving: Option<BlobServing>,
    pub holdings: HashMap<RepositoryIdentity, HashSet<String>>,
    pub pending: HashMap<RepositoryIdentity, BTreeMap<String, Replication>>,
    pub flush_scheduled: bool,
}

pub enum Replication {
    Queued,
    InFlight {
        coordinate: ObjectTransferCoordinate,
        expires: Instant,
    },
}

impl Mirror {
    pub fn holds(&self, repository: &RepositoryIdentity, commit: &str) -> bool {
        self.holdings
            .get(repository)
            .is_some_and(|held| held.contains(commit))
    }

    pub fn enqueue(&mut self, repository: &RepositoryIdentity, commit: &str) -> bool {
        let now = Instant::now();
        self.pending.retain(|_, commits| {
            commits.retain(|_, state| !matches!(state, Replication::InFlight { expires, .. } if *expires <= now));
            !commits.is_empty()
        });
        if self.holds(repository, commit)
            || self.pending.values().map(BTreeMap::len).sum::<usize>() >= MAX_PENDING_PER_MIRROR
        {
            return false;
        }
        let commits = self.pending.entry(repository.clone()).or_default();
        if commits.contains_key(commit) {
            return false;
        }
        commits.insert(commit.to_owned(), Replication::Queued);
        !std::mem::replace(&mut self.flush_scheduled, true)
    }

    pub fn acknowledge(
        &mut self,
        plane: &ObjectPlaneState,
        repository: &RepositoryIdentity,
        commit: &str,
    ) {
        if let Some(commits) = self.pending.get_mut(repository) {
            if let Some(Replication::InFlight { coordinate, .. }) = commits.remove(commit) {
                revoke_pull(plane, &coordinate);
            }
            if commits.is_empty() {
                self.pending.remove(repository);
            }
        }
    }
}

pub fn revoke_pull(plane: &ObjectPlaneState, coordinate: &ObjectTransferCoordinate) {
    plane.revoke_request(
        &coordinate.request_id,
        &coordinate.attempt_id,
        &coordinate.executor_id,
        coordinate.connection_generation,
    );
}

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use cairn_common::executor_protocol::{
    ExecutorInspection, ExecutorMessage, GitObjectFormat, ObjectServeOutcome,
    EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::identity::PrincipalRef;
use cairn_common::object_grant::{
    proof_key_thumbprint, ObjectGrantRefusal, VerifyingKey, ALG_ED25519,
};
use cairn_config::fleet::FleetConfig;
use cairn_core_base::object_plane::REPLICATION_TTL;

use crate::connection::{judge_link, ExecutorConnectionState};
use crate::{link_clock, runtime::FleetRuntime, unix_time_ms};

const COALESCE_FOR: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub struct MirrorOptIn {
    pub caps: ObjectMirrorSettings,
    pub device_id: String,
    pub projects: Vec<String>,
}

impl MirrorOptIn {
    fn matches(&self, entry: &ExecutorConnectionState) -> bool {
        entry.identity.device_id == self.device_id
    }

    fn permits(&self, entry: &ExecutorConnectionState, repository: &RepositoryIdentity) -> bool {
        self.matches(entry)
            && crate::eligibility::projects_serve(&self.projects, &repository.project_id)
    }
}

fn valid_commit(repository: &RepositoryIdentity, commit: &str) -> bool {
    repository.object_format == GitObjectFormat::Sha1
        && commit.len() == 40
        && commit
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub struct RouteTarget {
    pub audience: PrincipalRef,
    pub kid: String,
    pub serving: BlobServing,
    pub principal: PrincipalRef,
    pub jkt: String,
}

fn supports(entry: &ExecutorConnectionState) -> bool {
    !entry.colocated
}

fn machine(entry: &ExecutorConnectionState) -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: entry.identity.device_id.clone(),
    }
}

fn live(entry: &ExecutorConnectionState) -> bool {
    supports(entry)
        && !entry.sender.is_closed()
        && matches!(
            judge_link(entry, unix_time_ms(), EXECUTOR_PROGRESS_FRESHNESS_MS),
            link_clock::LinkJudgement::Fresh
        )
}

fn valid_serving(serving: &BlobServing) -> bool {
    !serving.endpoints.is_empty()
        && serving.endpoints.len() <= 32
        && serving.endpoints.iter().all(|endpoint| {
            endpoint
                .parse::<SocketAddr>()
                .is_ok_and(|address| address.port() != 0)
        })
        && base64::engine::general_purpose::STANDARD
            .decode(&serving.spki_sha256)
            .is_ok_and(|pin| pin.len() == 32)
}

impl<H> FleetRuntime<H> {
    pub fn hydrate_object_mirrors(&self, config: &FleetConfig) {
        *self.object_mirror_settings.lock().unwrap() = Some(
            config
                .object_mirrors
                .iter()
                .filter_map(|(id, caps)| {
                    let enrolled = config.remote_executors.get(id)?;
                    Some((
                        id.clone(),
                        MirrorOptIn {
                            caps: *caps,
                            device_id: enrolled.device_id.clone(),
                            projects: enrolled.project_ids.clone(),
                        },
                    ))
                })
                .collect(),
        );
    }

    pub fn revoke_object_link(&self, executor_id: &str, generation: u64) {
        let connections = self.connections.lock();
        if let Some(entry) = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
        {
            let mut link = entry.object_link.0.lock().unwrap();
            if link.mirror.take().is_some() {
                let _ = entry.sender.send(ExecutorMessage::ObjectMirrorRevoked {});
            }
            link.proof_jkt = None;
            link.revoked = true;
        }
    }

    pub fn route_for(
        &self,
        repository: &RepositoryIdentity,
        commit: &str,
        requester: &str,
        generation: u64,
    ) -> Option<RouteTarget> {
        let connections = self.connections.lock();
        let requester = connections.get(requester).filter(|entry| {
            entry.generation == generation && supports(entry) && !entry.sender.is_closed()
        })?;
        let principal = machine(requester);
        let jkt = requester.object_link.0.lock().unwrap().proof_jkt.clone()?;
        let settings = self.object_mirror_settings.lock().unwrap();
        let settings = settings.as_ref()?;
        connections
            .values()
            .filter(|entry| {
                live(entry)
                    && machine(entry) != principal
                    && settings
                        .get(&entry.identity.executor_id)
                        .is_some_and(|setting| setting.permits(entry, repository))
            })
            .filter_map(|entry| {
                let link = entry.object_link.0.lock().unwrap();
                let mirror = link.mirror.as_ref()?;
                let serving = mirror.serving.as_ref()?;
                let kid = &mirror.keys.first()?.kid;
                mirror.holds(repository, commit).then(|| {
                    (
                        entry.identity.executor_id.as_str(),
                        machine(entry),
                        serving.clone(),
                        kid.clone(),
                    )
                })
            })
            .min_by_key(|(id, ..)| *id)
            .map(|(_, audience, serving, kid)| RouteTarget {
                audience,
                serving,
                principal,
                jkt,
                kid,
            })
    }

    pub fn queue_replication(
        &self,
        repository: &RepositoryIdentity,
        commit: &str,
    ) -> Vec<(String, u64)> {
        if !valid_commit(repository, commit) {
            return Vec::new();
        }
        let connections = self.connections.lock();
        let settings = self.object_mirror_settings.lock().unwrap();
        let Some(settings) = settings.as_ref() else {
            return Vec::new();
        };
        connections
            .iter()
            .filter(|(id, entry)| {
                live(entry)
                    && settings
                        .get(*id)
                        .is_some_and(|setting| setting.permits(entry, repository))
            })
            .filter_map(|(id, entry)| {
                let mut link = entry.object_link.0.lock().unwrap();
                let mirror = link.mirror.as_mut()?;
                mirror.serving.as_ref()?;
                mirror
                    .enqueue(repository, commit)
                    .then(|| (id.clone(), entry.generation))
            })
            .collect()
    }

    pub fn send_replication(&self, plane: &ObjectPlaneState, id: &str, generation: u64) {
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(id)
            .filter(|entry| entry.generation == generation)
        else {
            return;
        };
        let settings = self.object_mirror_settings.lock().unwrap();
        let Some(settings) = settings.as_ref() else {
            return;
        };
        let mut link = entry.object_link.0.lock().unwrap();
        let Some(mirror) = link.mirror.as_mut() else {
            return;
        };
        mirror.flush_scheduled = false;
        let live = live(entry);
        for (repository, pending) in &mut mirror.pending {
            let can_send = live
                && settings
                    .get(id)
                    .is_some_and(|setting| setting.permits(entry, repository));
            let mut sends = Vec::new();
            pending.retain(|commit, state| {
                if !matches!(state, Replication::Queued) {
                    return true;
                }
                let Some(coordinate) = can_send
                    .then(|| {
                        plane.authorize_replication(id, generation, repository.clone(), commit)
                    })
                    .flatten()
                else {
                    return false;
                };
                sends.push(commit.clone());
                *state = Replication::InFlight {
                    coordinate,
                    expires: Instant::now() + REPLICATION_TTL,
                };
                true
            });
            if !sends.is_empty()
                && entry
                    .sender
                    .send(ExecutorMessage::ReplicateCommits {
                        repository: repository.clone(),
                        commits: sends.clone(),
                    })
                    .is_err()
            {
                for commit in sends {
                    if let Some(Replication::InFlight { coordinate, .. }) = pending.remove(&commit)
                    {
                        revoke_pull(plane, &coordinate);
                    }
                }
            }
        }
        mirror.pending.retain(|_, commits| !commits.is_empty());
    }

    pub fn handle_object_message(
        &self,
        plane: &ObjectPlaneState,
        executor_id: &str,
        generation: u64,
        message: &ExecutorMessage,
        replicate: impl Fn(&RepositoryIdentity, &str),
    ) -> bool {
        if !matches!(
            message,
            ExecutorMessage::ObjectProofKey { .. }
                | ExecutorMessage::ObjectMirrorReady { .. }
                | ExecutorMessage::MirrorHoldings { .. }
                | ExecutorMessage::ObjectServeReport { .. }
        ) {
            return false;
        }
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation && supports(entry))
        else {
            return true;
        };
        let mut link = entry.object_link.0.lock().unwrap();
        if link.revoked {
            return true;
        }
        match message {
            ExecutorMessage::ObjectProofKey { alg, public_key }
                if alg == ALG_ED25519 && public_key.len() == 32 =>
            {
                let jkt = proof_key_thumbprint(public_key);
                if link.proof_jkt.as_deref() != Some(jkt.as_str()) {
                    link.proof_jkt = plane
                        .grant_events
                        .record_proof_key(&machine(entry), &jkt)
                        .then_some(jkt);
                }
            }
            ExecutorMessage::ObjectMirrorReady { serving } if valid_serving(serving) => {
                if let Some(mirror) = &mut link.mirror {
                    mirror.serving = Some(serving.clone());
                }
            }
            ExecutorMessage::MirrorHoldings {
                repository,
                added,
                removed,
                full,
            } => {
                if let Some(mirror) = &mut link.mirror {
                    let holdings = mirror.holdings.entry(repository.clone()).or_default();
                    if *full {
                        holdings.clear();
                    }
                    for commit in removed {
                        holdings.remove(commit);
                    }
                    holdings.extend(
                        added
                            .iter()
                            .filter(|commit| valid_commit(repository, commit))
                            .cloned(),
                    );
                    for commit in added {
                        mirror.acknowledge(plane, repository, commit);
                    }
                }
            }
            ExecutorMessage::ObjectServeReport { events }
                if events.len() <= 256 && link.drains_reports =>
            {
                let principal = machine(entry);
                plane.grant_events.record_serve_report(&principal, events);
                let Some(mirror) = &mut link.mirror else {
                    return true;
                };
                let mut misses = Vec::new();
                for event in events {
                    if matches!(
                        event.outcome,
                        ObjectServeOutcome::Refused {
                            reason: ObjectGrantRefusal::NotHeld
                        }
                    ) {
                        if let Some((repository, commit)) = plane
                            .grant_events
                            .take_reported_miss(&principal, &event.grant_id)
                        {
                            if let Some(held) = mirror.holdings.get_mut(&repository) {
                                held.remove(&commit);
                            }
                            misses.push((repository, commit));
                        }
                    }
                }
                drop(link);
                drop(connections);
                for (repository, commit) in misses {
                    replicate(&repository, &commit);
                }
            }
            _ => {}
        }
        true
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn schedule_object_replication(
        self: &Arc<Self>,
        plane: &std::sync::Arc<ObjectPlaneState>,
        runtime: Option<&tokio::runtime::Handle>,
        repository: &RepositoryIdentity,
        commit: &str,
    ) {
        let queued = self.queue_replication(repository, commit);
        if !queued.is_empty() {
            let fleet = self.clone();
            let plane = plane.clone();
            cairn_common::task::spawn_onto(
                runtime,
                async move {
                    tokio::time::sleep(COALESCE_FOR).await;
                    for (id, generation) in queued {
                        fleet.send_replication(&plane, &id, generation);
                    }
                },
                || {},
            );
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn inspect_object_mirrors(
        &self,
        plane: &ObjectPlaneState,
        inspections: &mut [ExecutorInspection],
    ) {
        let mirrors = self.object_mirror_settings.lock().unwrap().clone();
        for inspection in inspections {
            let Some(opt_in) = mirrors
                .as_ref()
                .and_then(|mirrors| mirrors.get(&inspection.health.identity.executor_id))
                .filter(|opt_in| opt_in.device_id == inspection.health.identity.device_id)
            else {
                continue;
            };
            inspection.object_mirror =
                Some(plane.grant_events.mirror_counters(&PrincipalRef::Machine {
                    device_id: opt_in.device_id.clone(),
                }));
        }
    }

    pub fn refresh_object_mirror_assignments(
        &self,
        plane: &ObjectPlaneState,
        only: Option<(&str, u64)>,
        read_keys: impl FnOnce() -> Option<Vec<VerifyingKey>>,
    ) {
        let _refresh = self.object_mirror_refresh.lock().unwrap();
        let configured_mirrors = match self.object_mirror_settings.lock().unwrap().as_ref() {
            Some(settings) => !settings.is_empty(),
            None => return,
        };
        let keys = configured_mirrors.then(read_keys).flatten();
        let connections = self.connections.lock();
        let settings = self.object_mirror_settings.lock().unwrap();
        let Some(settings) = settings.as_ref() else {
            return;
        };
        for (id, entry) in connections.iter() {
            if !supports(entry)
                || only.is_some_and(|(id_now, gen)| id != id_now || entry.generation != gen)
            {
                continue;
            }
            let mut link = entry.object_link.0.lock().unwrap();
            if link.revoked {
                continue;
            }
            match settings.get(id).filter(|setting| setting.matches(entry)) {
                Some(setting) => {
                    let Some(keys) = keys.as_ref() else {
                        continue;
                    };
                    let caps = setting.caps;
                    if link
                        .mirror
                        .as_ref()
                        .is_some_and(|mirror| mirror.caps == caps && mirror.keys == *keys)
                    {
                        continue;
                    }
                    if entry
                        .sender
                        .send(ExecutorMessage::ObjectMirrorAssigned {
                            verifying_keys: keys.clone(),
                            store_cap_bytes: caps.store_cap_bytes,
                            pack_cache_cap_bytes: caps.pack_cache_cap_bytes,
                        })
                        .is_ok()
                    {
                        link.opt_out_sent = false;
                        link.drains_reports = true;
                        match &mut link.mirror {
                            Some(mirror) => {
                                mirror.caps = caps;
                                mirror.keys.clone_from(keys);
                            }
                            None => {
                                link.mirror = Some(Mirror {
                                    caps,
                                    keys: keys.clone(),
                                    serving: None,
                                    holdings: HashMap::new(),
                                    pending: HashMap::new(),
                                    flush_scheduled: false,
                                })
                            }
                        }
                    }
                }
                None => {
                    if link.mirror.take().is_some() {
                        plane.clear_replication(id, entry.generation);
                    }
                    if !link.opt_out_sent {
                        link.opt_out_sent = entry
                            .sender
                            .send(ExecutorMessage::ObjectMirrorRevoked {})
                            .is_ok();
                    }
                }
            }
        }
    }
}
