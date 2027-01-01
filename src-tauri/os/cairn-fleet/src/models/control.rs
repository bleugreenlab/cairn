use super::records::Heads;
use super::state::ModelPlacement;
use crate::pools::Pool;
use cairn_common::executor_protocol::{MachineModelResident, MachineRole};
use cairn_core_base::storage::LocalDb;
use cairn_inference::control::Request;
use cairn_inference::DeploymentId;
use futures_util::future::BoxFuture;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

pub trait DeploymentControl: Send + Sync {
    fn request<'a>(
        &'a self,
        db: &'a LocalDb,
        heads: &'a dyn Heads,
        id: &'a str,
        request: Request,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<String, String>>;
    fn launch<'a>(
        &'a self,
        db: &'a LocalDb,
        heads: &'a dyn Heads,
        id: &'a DeploymentId,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn note_waiting<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        on: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn note_withheld<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        on: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn refuse<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        reason: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>>;
}

pub trait Host: Send + Sync {
    fn heads(&self) -> &dyn Heads;
    fn inference(&self) -> &dyn DeploymentControl;
    fn models(&self) -> &ModelPlacement;
    fn pools(&self) -> Vec<Pool>;
    fn roles(&self) -> BTreeMap<String, MachineRole>;
    fn publish(&self, by_machine: HashMap<String, Vec<MachineModelResident>>);
}

pub trait PlacementHost: Send + Sync {
    fn database(&self) -> &LocalDb;
    fn config_dir(&self) -> &Path;
    fn placement(&self) -> &dyn Host;
}
