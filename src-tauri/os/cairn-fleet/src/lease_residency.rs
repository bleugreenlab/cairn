use crate::placement::PlacementRefusal;
use cairn_common::executor_protocol::{
    ResidencyAcquireRequest, ResidencyFence, ResidencyHolder, ResidencyOperation, ResidencyResult,
    ResidentProcessEvent,
};
use futures_util::future::BoxFuture;

pub type ResidentSubscriber = Box<dyn Fn(ResidentProcessEvent) + Send + Sync>;

pub trait ResidentSubscriptionGuard: Send + Sync {}

pub trait LeaseResidency: Send + Sync {
    fn acquire(
        &self,
        request: ResidencyAcquireRequest,
        fenced_spawn: bool,
        log_failure: bool,
    ) -> BoxFuture<'_, Result<ResidencyFence, PlacementRefusal>>;
    fn operate(&self, operation: ResidencyOperation) -> BoxFuture<'_, ResidencyResult>;
    fn renew<'a>(&'a self, fence: &'a ResidencyFence) -> BoxFuture<'a, Result<(), String>>;
    fn release<'a>(&'a self, fence: &'a ResidencyFence) -> BoxFuture<'a, Result<(), String>>;
    fn stop<'a>(
        &'a self,
        fence: &'a ResidencyFence,
        process_key: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn service_holders(&self) -> Vec<ResidencyHolder>;
    fn live_processes(&self, holder: &ResidencyHolder) -> Option<(ResidencyFence, Vec<String>)>;
    fn route_executor(&self, holder: &ResidencyHolder) -> Option<String>;
    fn executor_name(&self, executor_id: &str) -> String;
    fn take_eviction(&self, holder: &ResidencyHolder) -> bool;
    fn home_refusal(&self, holder: &ResidencyHolder, fenced_spawn: bool) -> Option<String>;
    fn machine_lost(&self, machine: &str) -> bool;
    fn wait_for_machine<'a>(&'a self, machine: &'a str) -> BoxFuture<'a, ()>;
    fn subscribe(&self, subscriber: ResidentSubscriber) -> Box<dyn ResidentSubscriptionGuard>;
}
