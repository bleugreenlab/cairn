//! The object-plane inventory is evidence from one enrolled link, never a
//! fact carried over to its replacement.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::Engine as _;
use cairn_common::executor_protocol::{
    BlobServing, ExecutorMessage, GitObjectFormat, ObjectServeOutcome, ObjectTransferCoordinate,
    PeerFeature, RepositoryIdentity, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::identity::PrincipalRef;
use cairn_common::object_grant::{proof_key_thumbprint, ObjectGrantRefusal, ALG_ED25519};
use cairn_config::fleet::{FleetConfig, ObjectMirrorSettings};

use super::{
    link_clock, residency_routes::judge_link, unix_time_ms, ExecutorConnectionState, Fleet,
};
use crate::orchestrator::{
    object_plane::{ObjectPlaneState, REPLICATION_TTL},
    Orchestrator,
};

const COALESCE_FOR: Duration = Duration::from_millis(250);
const MAX_PENDING_PER_MIRROR: usize = 4096;

#[derive(Default)]
pub(super) struct ObjectLink(Mutex<LinkState>);

#[derive(Default)]
struct LinkState {
    revoked: bool,
    opt_out_sent: bool,
    proof_jkt: Option<String>,
    mirror: Option<Mirror>,
    /// This link was assigned as a mirror at some point in its generation.
    /// Opt-out takes `mirror`, ending routes and replication, but the revoked
    /// mirror then flushes the outcomes of grants it was already serving; its
    /// authenticated reports are journaled until the generation ends.
    drains_reports: bool,
}

struct Mirror {
    caps: ObjectMirrorSettings,
    keys: Vec<cairn_common::object_grant::VerifyingKey>,
    serving: Option<BlobServing>,
    holdings: HashMap<RepositoryIdentity, HashSet<String>>,
    pending: HashMap<RepositoryIdentity, BTreeMap<String, Replication>>,
    flush_scheduled: bool,
}

enum Replication {
    Queued,
    InFlight {
        coordinate: ObjectTransferCoordinate,
        expires: Instant,
    },
}

impl Mirror {
    fn holds(&self, repository: &RepositoryIdentity, commit: &str) -> bool {
        self.holdings
            .get(repository)
            .is_some_and(|held| held.contains(commit))
    }

    fn enqueue(&mut self, repository: &RepositoryIdentity, commit: &str) -> bool {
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

    fn acknowledge(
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

fn revoke_pull(plane: &ObjectPlaneState, coordinate: &ObjectTransferCoordinate) {
    plane.revoke_request(
        &coordinate.request_id,
        &coordinate.attempt_id,
        &coordinate.executor_id,
        coordinate.connection_generation,
    );
}

#[derive(Clone)]
pub(super) struct MirrorOptIn {
    caps: ObjectMirrorSettings,
    device_id: String,
    projects: Vec<String>,
}

impl MirrorOptIn {
    fn matches(&self, entry: &ExecutorConnectionState) -> bool {
        entry.identity.device_id == self.device_id
    }

    fn permits(&self, entry: &ExecutorConnectionState, repository: &RepositoryIdentity) -> bool {
        self.matches(entry)
            && super::requirements::projects_serve(&self.projects, &repository.project_id)
    }
}

fn valid_commit(repository: &RepositoryIdentity, commit: &str) -> bool {
    repository.object_format == GitObjectFormat::Sha1
        && commit.len() == 40
        && commit
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) struct RouteTarget {
    pub(crate) audience: PrincipalRef,
    pub(crate) kid: String,
    pub(crate) serving: BlobServing,
    pub(crate) principal: PrincipalRef,
    pub(crate) jkt: String,
}

fn supports(entry: &ExecutorConnectionState) -> bool {
    !entry.colocated && entry.peer_protocol.supports(PeerFeature::ObjectPlaneMirror)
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

impl Fleet {
    pub(super) fn attach_object_route(
        &self,
        orch: &Orchestrator,
        request: &cairn_common::executor_protocol::CellRequest,
        selected: &super::SelectedExecutor,
        message: &mut ExecutorMessage,
    ) -> Option<crate::orchestrator::object_plane::PendingObjectRoute> {
        if selected.colocated {
            return None;
        }
        let routes = match message {
            ExecutorMessage::Granted { object_routes, .. }
            | ExecutorMessage::ResidencyRequest { object_routes, .. } => object_routes,
            _ => return None,
        };
        let pending =
            orch.mint_object_routes(request, &selected.executor_id, selected.generation, routes)?;
        // An optional route must not make a previously valid launch too big.
        if super::drain_projection::validate_launch_frame(message).is_err() {
            match message {
                ExecutorMessage::Granted { object_routes, .. }
                | ExecutorMessage::ResidencyRequest { object_routes, .. } => object_routes.clear(),
                _ => unreachable!(),
            }
            return None;
        }
        Some(pending)
    }

    pub(super) fn hydrate_object_mirrors(&self, config: &FleetConfig) {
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

    pub(super) fn revoke_object_link(&self, executor_id: &str, generation: u64) {
        let connections = self.lock_connections();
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

    pub(crate) fn route_for(
        &self,
        repository: &RepositoryIdentity,
        commit: &str,
        requester: &str,
        generation: u64,
    ) -> Option<RouteTarget> {
        let connections = self.lock_connections();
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

    fn queue_replication(
        &self,
        repository: &RepositoryIdentity,
        commit: &str,
    ) -> Vec<(String, u64)> {
        if !valid_commit(repository, commit) {
            return Vec::new();
        }
        let connections = self.lock_connections();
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

    fn send_replication(&self, plane: &ObjectPlaneState, id: &str, generation: u64) {
        let connections = self.lock_connections();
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

    fn handle_object_message(
        &self,
        orch: &Orchestrator,
        executor_id: &str,
        generation: u64,
        message: &ExecutorMessage,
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
        let connections = self.lock_connections();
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
        let plane = &orch.object_plane;
        match message {
            ExecutorMessage::ObjectProofKey { alg, public_key }
                if alg == ALG_ED25519 && public_key.len() == 32 =>
            {
                let jkt = proof_key_thumbprint(public_key);
                if link.proof_jkt.as_deref() != Some(jkt.as_str()) {
                    // Without a journal slot the key stays unregistered: no
                    // grant can bind it, and this executor fetches from the
                    // runner until it registers again.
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
                // A miss reported after opt-out says nothing about a store
                // this runner still routes to.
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
                    orch.replicate_object_commit(&repository, &commit);
                }
            }
            _ => {}
        }
        true
    }
}

impl Orchestrator {
    pub(crate) fn replicate_object_commit(&self, repository: &RepositoryIdentity, commit: &str) {
        let queued = self.fleet.queue_replication(repository, commit);
        if !queued.is_empty() {
            let fleet = self.fleet.clone();
            let plane = self.object_plane.clone();
            self.spawn_detached(async move {
                tokio::time::sleep(COALESCE_FOR).await;
                for (id, generation) in queued {
                    fleet.send_replication(&plane, &id, generation);
                }
            });
        }
    }

    /// The fleet's inspections, each assigned mirror's carrying its grant
    /// journal counters: the journal is the orchestrator's, not the fleet's.
    pub fn inspect_executors(
        &self,
        captured_at_unix_ms: u64,
    ) -> Vec<cairn_common::executor_protocol::ExecutorInspection> {
        let mut inspections = self.fleet.inspect_executors(captured_at_unix_ms);
        let mirrors = self.fleet.object_mirror_settings.lock().unwrap().clone();
        for inspection in &mut inspections {
            let Some(opt_in) = mirrors
                .as_ref()
                .and_then(|mirrors| mirrors.get(&inspection.health.identity.executor_id))
                .filter(|opt_in| opt_in.device_id == inspection.health.identity.device_id)
            else {
                continue;
            };
            inspection.object_mirror = Some(self.object_plane.grant_events.mirror_counters(
                &PrincipalRef::Machine {
                    device_id: opt_in.device_id.clone(),
                },
            ));
        }
        inspections
    }

    pub(crate) fn object_grant_issuer(&self) -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: self.anon_device_manager.device_id(),
        }
    }

    /// Called by transport only after enrollment has authenticated the link.
    pub fn handle_object_mirror_message(
        &self,
        executor_id: &str,
        generation: u64,
        message: &ExecutorMessage,
    ) -> bool {
        self.fleet
            .handle_object_message(self, executor_id, generation, message)
    }

    /// Announce opt-in after Ready, and refresh the entire keyset after rotation.
    /// Seal-store I/O may block; callers on the transport use the blocking pool.
    pub fn refresh_object_mirror_assignments(&self, only: Option<(&str, u64)>) {
        let _refresh = self.fleet.object_mirror_refresh.lock().unwrap();
        let configured_mirrors = match self.fleet.object_mirror_settings.lock().unwrap().as_ref() {
            Some(settings) => !settings.is_empty(),
            None => return,
        };
        let keys = if configured_mirrors {
            match self
                .object_plane
                .grant_signer
                .keys(&self.object_grant_issuer())
            {
                Ok(keys) => Some(keys),
                Err(error) => {
                    log::warn!("Object mirror signing is unavailable: {error}");
                    None
                }
            }
        } else {
            None
        };
        let connections = self.fleet.lock_connections();
        let settings = self.fleet.object_mirror_settings.lock().unwrap();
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
                        // A locked secret store is not an instruction to erase
                        // a configured mirror's warm objects.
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
                        self.object_plane.clear_replication(id, entry.generation);
                    }
                    // A prior assignment can have ended while this machine was
                    // offline. Repeat the authoritative opt-out on its new link.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fleet::{
        selected_executor,
        tests::{fleet_entry_at, targeted_request, test_orchestrator},
    };
    use crate::orchestrator::object_plane::grant_events::GrantEventJournal;
    use cairn_common::executor_protocol::{
        ObjectServeEvent, RepositoryLocator, ResidencyFence, ResidencyHolder, ResidencyOperation,
        ResidencyRuntimeConfig,
    };
    use cairn_common::object_grant::VerifyingKey;
    use tokio::sync::mpsc;

    const MIRROR: &str = "mirror";
    const REQUESTER: &str = "requester";
    const GENERATION: u64 = 1;

    fn repository() -> RepositoryIdentity {
        RepositoryIdentity {
            project_id: "p".into(),
            repository_id: "repo".into(),
            object_format: GitObjectFormat::Sha1,
        }
    }

    fn attach(fleet: &Fleet, id: &str) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let (_, mut entry) = fleet_entry_at(id, "linux", 0, &[], unix_time_ms());
        let (tx, rx) = mpsc::unbounded_channel();
        entry.sender = tx;
        fleet.lock_connections().insert(id.into(), entry);
        rx
    }

    fn assign(fleet: &Fleet, keys: Vec<VerifyingKey>) {
        let caps = ObjectMirrorSettings::default();
        *fleet.object_mirror_settings.lock().unwrap() = Some(BTreeMap::from([(
            MIRROR.into(),
            MirrorOptIn {
                caps,
                device_id: "device-mirror".into(),
                projects: vec!["p".into()],
            },
        )]));
        let connections = fleet.lock_connections();
        let mut link = connections[MIRROR].object_link.0.lock().unwrap();
        link.drains_reports = true;
        link.mirror = Some(Mirror {
            caps,
            keys,
            serving: Some(BlobServing {
                endpoints: vec!["127.0.0.1:3851".into()],
                spki_sha256: base64::engine::general_purpose::STANDARD.encode([1; 32]),
            }),
            holdings: HashMap::new(),
            pending: HashMap::new(),
            flush_scheduled: false,
        });
    }

    fn record_holdings(orch: &Orchestrator, commit: &str) {
        assert!(orch.handle_object_mirror_message(
            MIRROR,
            GENERATION,
            &ExecutorMessage::MirrorHoldings {
                repository: repository(),
                added: vec![commit.to_owned()],
                removed: Vec::new(),
                full: false,
            },
        ));
    }

    fn register_requester(orch: &Orchestrator) {
        assert!(orch.handle_object_mirror_message(
            REQUESTER,
            GENERATION,
            &ExecutorMessage::ObjectProofKey {
                alg: ALG_ED25519.into(),
                public_key: vec![2; 32]
            },
        ));
    }

    #[tokio::test]
    async fn mirror_misses_coalesce_and_non_live_links_get_no_route() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let _requester = attach(&orch.fleet, REQUESTER);
        let mut mirror = attach(&orch.fleet, MIRROR);
        assign(&orch.fleet, vec![VerifyingKey::ed25519(vec![1; 32])]);
        register_requester(&orch);
        let repo = repository();
        let first = "a".repeat(40);
        let second = "b".repeat(40);
        assert!(orch
            .fleet
            .route_for(&repo, &first, REQUESTER, GENERATION)
            .is_none());
        assert_eq!(
            orch.fleet.queue_replication(&repo, &first),
            vec![(MIRROR.into(), GENERATION)]
        );
        assert!(orch.fleet.queue_replication(&repo, &first).is_empty());
        assert!(orch.fleet.queue_replication(&repo, &second).is_empty());
        let plane = &orch.object_plane;
        plane
            .issue_credential(
                MIRROR,
                "device-mirror",
                "runner",
                GENERATION,
                unix_time_ms(),
            )
            .unwrap();
        orch.fleet.send_replication(plane, MIRROR, GENERATION);
        assert_eq!(
            mirror.try_recv().ok().and_then(|message| match message {
                ExecutorMessage::ReplicateCommits {
                    repository,
                    commits,
                } => Some((repository, commits)),
                _ => None,
            }),
            Some((repo.clone(), vec![first.clone(), second])),
        );
        assert!(orch.fleet.queue_replication(&repo, &first).is_empty());
        let transfer = {
            let connections = orch.fleet.lock_connections();
            let link = connections[MIRROR].object_link.0.lock().unwrap();
            let pending = &link.mirror.as_ref().unwrap().pending[&repo][&first];
            let Replication::InFlight { coordinate, .. } = pending else {
                panic!("pull did not go out");
            };
            coordinate.clone()
        };
        assert!(orch.authorizes_object_transfer(&transfer, &first));
        assert!(!orch.authorizes_object_delta_upload(&transfer, &first));
        record_holdings(&orch, &first);
        assert!(!orch.authorizes_object_transfer(&transfer, &first));
        assert!(orch
            .fleet
            .route_for(&repo, &first, REQUESTER, GENERATION)
            .is_some());
        orch.fleet
            .lock_connections()
            .get_mut(MIRROR)
            .unwrap()
            .last_progress_unix_ms =
            unix_time_ms().saturating_sub(EXECUTOR_PROGRESS_FRESHNESS_MS + 1);
        assert!(orch
            .fleet
            .route_for(&repo, &first, REQUESTER, GENERATION)
            .is_none());
    }

    #[tokio::test]
    async fn only_authoritative_opt_out_revokes_a_returning_mirrors_store() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let mut mirror = attach(&orch.fleet, MIRROR);
        orch.refresh_object_mirror_assignments(Some((MIRROR, GENERATION)));
        assert!(mirror.try_recv().is_err());

        orch.fleet.hydrate_object_mirrors(&FleetConfig::default());
        orch.refresh_object_mirror_assignments(Some((MIRROR, GENERATION)));
        assert!(matches!(
            mirror.try_recv().unwrap(),
            ExecutorMessage::ObjectMirrorRevoked {}
        ));
        orch.refresh_object_mirror_assignments(None);
        assert!(mirror.try_recv().is_err());
    }

    #[tokio::test]
    async fn only_assigned_mirror_links_can_report_serve_outcomes() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let _requester = attach(&orch.fleet, REQUESTER);
        let _mirror = attach(&orch.fleet, MIRROR);
        assign(&orch.fleet, vec![VerifyingKey::ed25519(vec![1; 32])]);
        let message = ExecutorMessage::ObjectServeReport {
            events: vec![ObjectServeEvent {
                grant_id: "grant".into(),
                outcome: ObjectServeOutcome::Refused {
                    reason: ObjectGrantRefusal::NotHeld,
                },
            }],
        };
        assert!(orch.handle_object_mirror_message(REQUESTER, GENERATION, &message));
        assert!(orch.object_plane.grant_events.counters().refused.is_empty());
        assert!(orch.handle_object_mirror_message(MIRROR, GENERATION, &message));
        assert_eq!(
            orch.object_plane.grant_events.counters().refused[ObjectGrantRefusal::NotHeld.code()],
            1
        );
    }

    /// Opt-out ends routes and replication at once, but the revoked mirror's
    /// flushed outcomes still reach the journal over the same generation.
    /// A link that was never a mirror in its generation stays unheard.
    #[tokio::test]
    async fn an_opted_out_mirror_drains_its_reports_over_the_same_generation() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let _requester = attach(&orch.fleet, REQUESTER);
        let mut mirror = attach(&orch.fleet, MIRROR);
        assign(&orch.fleet, vec![VerifyingKey::ed25519(vec![1; 32])]);
        orch.fleet.hydrate_object_mirrors(&FleetConfig::default());
        orch.refresh_object_mirror_assignments(Some((MIRROR, GENERATION)));
        assert!(matches!(
            mirror.try_recv().unwrap(),
            ExecutorMessage::ObjectMirrorRevoked {}
        ));
        assert!(orch.fleet.lock_connections()[MIRROR]
            .object_link
            .0
            .lock()
            .unwrap()
            .mirror
            .is_none());

        let report = ExecutorMessage::ObjectServeReport {
            events: vec![ObjectServeEvent {
                grant_id: "grant".into(),
                outcome: ObjectServeOutcome::Refused {
                    reason: ObjectGrantRefusal::Aborted,
                },
            }],
        };
        let journal = &orch.object_plane.grant_events;
        let mut writer = journal
            .writer(orch.db.local.clone(), orch.object_grant_issuer())
            .unwrap();
        assert!(orch.handle_object_mirror_message(REQUESTER, GENERATION, &report));
        assert_eq!(writer.drain().await, 0, "never a mirror: ignored");
        assert!(orch.handle_object_mirror_message(MIRROR, GENERATION, &report));
        assert_eq!(writer.drain().await, 1);
        assert_eq!(
            journal
                .mirror_counters(&PrincipalRef::Machine {
                    device_id: "device-mirror".into()
                })
                .refused[ObjectGrantRefusal::Aborted.code()],
            1
        );

        // A replacement link for the same machine was never assigned.
        let _mirror = attach(&orch.fleet, MIRROR);
        assert!(orch.handle_object_mirror_message(MIRROR, GENERATION, &report));
        assert_eq!(writer.drain().await, 0);
    }

    /// An unchanged key is not registered twice, and a changed key that
    /// finds the journal full stays unregistered, so it gets no route,
    /// rather than waiting in memory for a slot.
    #[tokio::test]
    async fn proof_key_registration_needs_a_journal_slot_and_a_new_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut orch = test_orchestrator(dir.path()).await;
        let mut plane = ObjectPlaneState::default();
        plane.grant_events = GrantEventJournal::with_capacity(1);
        orch.object_plane = std::sync::Arc::new(plane);
        let _requester = attach(&orch.fleet, REQUESTER);
        let registered = || {
            orch.fleet.lock_connections()[REQUESTER]
                .object_link
                .0
                .lock()
                .unwrap()
                .proof_jkt
                .clone()
        };
        let register = |key: u8| {
            assert!(orch.handle_object_mirror_message(
                REQUESTER,
                GENERATION,
                &ExecutorMessage::ObjectProofKey {
                    alg: ALG_ED25519.into(),
                    public_key: vec![key; 32]
                },
            ));
        };
        register(2);
        // The only slot is taken; a repeat that needed one would unregister.
        register(2);
        assert_eq!(registered(), Some(proof_key_thumbprint(&[2; 32])));

        register(3);
        assert_eq!(registered(), None, "no slot, no key, no route");
        let journal = &orch.object_plane.grant_events;
        assert_eq!(journal.counters().dropped["proof_key_registered"], 1);
        let mut writer = journal
            .writer(orch.db.local.clone(), orch.object_grant_issuer())
            .unwrap();
        assert_eq!(writer.drain().await, 1, "only the first registration");
        assert_eq!(writer.drain().await, 0, "nothing held beside the queue");

        register(3);
        assert_eq!(registered(), Some(proof_key_thumbprint(&[3; 32])));
        assert_eq!(writer.drain().await, 1);
    }

    #[tokio::test]
    async fn residency_routes_commit_only_after_send_and_journal_pressure_leaves_them_out() {
        let dir = tempfile::tempdir().unwrap();
        let mut orch = test_orchestrator(dir.path()).await;
        let mut plane = ObjectPlaneState::default();
        plane.grant_events = GrantEventJournal::with_capacity(1);
        orch.object_plane = std::sync::Arc::new(plane);
        crate::security::secret_store::open_for_test();
        let keys = orch
            .object_plane
            .grant_signer
            .keys(&orch.object_grant_issuer())
            .unwrap();
        let _mirror = attach(&orch.fleet, MIRROR);
        let mut requester = attach(&orch.fleet, REQUESTER);
        assign(&orch.fleet, keys);
        register_requester(&orch);
        let selected = selected_executor(&orch.fleet.lock_connections()[REQUESTER]);
        let mut request = targeted_request("linux");
        request.base_commit = "a".repeat(40);
        let repo = repository();
        request.repository = RepositoryLocator::ManagedObjects {
            project_id: repo.project_id,
            repository_id: repo.repository_id,
            object_format: repo.object_format,
        };
        record_holdings(&orch, &request.base_commit);

        let frame = || ExecutorMessage::ResidencyRequest {
            correlation_id: "correlation".into(),
            config: ResidencyRuntimeConfig::NotRequired,
            operation: ResidencyOperation::RefreshCheckout {
                fence: ResidencyFence {
                    holder: ResidencyHolder::Job {
                        job_id: "job".into(),
                    },
                    incarnation_id: "incarnation".into(),
                    cell_epoch: 1,
                },
                base_commit: request.base_commit.clone(),
                require_clean: true,
                hold_for_terminal_command: false,
            },
            granted_entry_id: None,
            object_routes: Vec::new(),
        };
        let journal = &orch.object_plane.grant_events;
        let mut writer = journal
            .writer(orch.db.local.clone(), orch.object_grant_issuer())
            .unwrap();
        assert_eq!(writer.drain().await, 1); // Registration, not issuance.
        let mut message = frame();
        let pending = orch
            .fleet
            .attach_object_route(&orch, &request, &selected, &mut message)
            .unwrap();
        let ExecutorMessage::ResidencyRequest { object_routes, .. } = &message else {
            unreachable!();
        };
        let claims = object_routes[0].grant.unverified_claims().unwrap();
        assert_eq!(claims.issuer, orch.object_grant_issuer());
        assert_eq!(claims.cnf.jkt, proof_key_thumbprint(&[2; 32]));

        let mut unrouted = frame();
        assert!(orch
            .fleet
            .attach_object_route(&orch, &request, &selected, &mut unrouted)
            .is_none());
        selected.sender.send(unrouted).unwrap();
        assert!(
            matches!(requester.try_recv().unwrap(), ExecutorMessage::ResidencyRequest { object_routes, .. } if object_routes.is_empty())
        );
        drop(requester);
        assert!(selected.sender.send(message).is_err());
        drop(pending);
        assert_eq!(writer.drain().await, 0);
        assert_eq!(journal.counters().issued, 0);
        assert!(journal.reserve_issued().is_some());

        let mut requester = attach(&orch.fleet, REQUESTER);
        register_requester(&orch);
        assert_eq!(writer.drain().await, 1);
        let selected = selected_executor(&orch.fleet.lock_connections()[REQUESTER]);
        let mut message = frame();
        let pending = orch
            .fleet
            .attach_object_route(&orch, &request, &selected, &mut message)
            .unwrap();
        selected.sender.send(message).unwrap();
        pending.delivered(&orch.object_plane);
        assert!(
            matches!(requester.try_recv().unwrap(), ExecutorMessage::ResidencyRequest { object_routes, .. } if object_routes.len() == 1)
        );
        assert_eq!(writer.drain().await, 1);
        assert_eq!(journal.counters().issued, 1);
        assert_eq!(journal.counters().routed, 1);
    }
}
