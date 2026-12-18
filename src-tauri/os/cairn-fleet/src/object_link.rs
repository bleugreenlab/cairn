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
    /// This link was assigned as a mirror at some point in its generation.
    /// Opt-out takes `mirror`, ending routes and replication, but the revoked
    /// mirror then flushes the outcomes of grants it was already serving; its
    /// authenticated reports are journaled until the generation ends.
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
