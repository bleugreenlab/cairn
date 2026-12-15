//! The engine's handoff queue for route deliveries and ledgered messages.

use std::collections::HashMap;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::Arc;
use std::sync::{Mutex, OnceLock};

use tokio::sync::mpsc;

use crate::routes::ChannelSubmission;

/// What a provider's router inbox carries: a route-sink submission, or an
/// agent message the write side has already ledgered as a `pending` intent.
#[derive(Debug)]
pub enum RouterSubmission {
    Route(Box<ChannelSubmission>),
    AgentMessage { intent_id: String },
}

static ROUTE_SUBMISSIONS: OnceLock<
    Mutex<HashMap<&'static str, mpsc::UnboundedSender<RouterSubmission>>>,
> = OnceLock::new();

/// The one provider a route submission is for: the destination's provider
/// for a directed sink. An undirected submission is for every provider.
fn route_submission_provider(submission: &crate::routes::ChannelSubmission) -> Option<&str> {
    submission
        .destination
        .as_ref()
        .map(|address| address.provider().id())
}

fn route_submission_slot(
) -> &'static Mutex<HashMap<&'static str, mpsc::UnboundedSender<RouterSubmission>>> {
    ROUTE_SUBMISSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register(provider: &'static str, sender: mpsc::UnboundedSender<RouterSubmission>) {
    route_submission_slot()
        .lock()
        .expect("route submission slot poisoned")
        .insert(provider, sender);
}

pub fn unregister(provider: &str) {
    route_submission_slot()
        .lock()
        .expect("route submission slot poisoned")
        .remove(provider);
}

/// Hands an enqueued agent message to its provider's router for immediate
/// delivery. Soft by design: the `pending` row is the durable record, so with no
/// router running (or one that has just stopped) the next sweep delivers it.
pub fn submit_agent_message(provider_id: &str, intent_id: &str) {
    let sender = route_submission_slot()
        .lock()
        .expect("route submission slot poisoned")
        .get(provider_id)
        .cloned();
    let Some(sender) = sender else {
        return;
    };
    if sender
        .send(RouterSubmission::AgentMessage {
            intent_id: intent_id.to_string(),
        })
        .is_err()
    {
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .remove(provider_id);
    }
}

/// Hands a channel route to the optional external-channel runtime. Non-channel
/// sinks are independent of channel admission, so absence here is deliberately soft.
pub fn submit_route(
    submission: crate::routes::ChannelSubmission,
) -> Result<(), Box<crate::routes::ChannelSubmission>> {
    let senders = route_submission_slot()
        .lock()
        .expect("route submission slot poisoned")
        .clone();
    if senders.is_empty() {
        return Err(Box::new(submission));
    }

    let directed_provider = route_submission_provider(&submission);
    let mut delivered = false;
    for (provider, sender) in senders {
        if directed_provider.is_some_and(|directed| directed != provider) {
            continue;
        }
        if sender
            .send(RouterSubmission::Route(Box::new(submission.clone())))
            .is_ok()
        {
            delivered = true;
            if provider == "discord" {
                super::wake_discord_surfaces();
            }
        } else {
            route_submission_slot()
                .lock()
                .expect("route submission slot poisoned")
                .remove(provider);
        }
    }
    delivered.then_some(()).ok_or(Box::new(submission))
}

/// Stands in for `provider`'s running router: while it lives, every route
/// submission [`submit_route`] directs at `provider` is held here instead of
/// reaching a transport. Captures of one provider are serialized process-wide,
/// because its submission slot is a global and a second capture would
/// silently take the first one's submissions.
#[cfg(any(test, feature = "test-utils"))]
pub struct RouteSubmissionCapture {
    provider: &'static str,
    receiver: mpsc::UnboundedReceiver<RouterSubmission>,
    _serial: tokio::sync::OwnedMutexGuard<()>,
}

#[cfg(any(test, feature = "test-utils"))]
impl RouteSubmissionCapture {
    pub(crate) async fn new(provider: &'static str) -> Self {
        type ProviderCaptureLocks = Mutex<HashMap<&'static str, Arc<tokio::sync::Mutex<()>>>>;
        static SERIAL: OnceLock<ProviderCaptureLocks> = OnceLock::new();
        let lock = SERIAL
            .get_or_init(Mutex::default)
            .lock()
            .expect("capture serial poisoned")
            .entry(provider)
            .or_default()
            .clone();
        let serial = lock.lock_owned().await;
        let (sender, receiver) = mpsc::unbounded_channel();
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .insert(provider, sender);
        Self {
            provider,
            receiver,
            _serial: serial,
        }
    }

    /// Every route submission received so far, in arrival order.
    pub(crate) fn take(&mut self) -> Vec<crate::routes::ChannelSubmission> {
        let mut submissions = Vec::new();
        while let Ok(submission) = self.receiver.try_recv() {
            if let RouterSubmission::Route(submission) = submission {
                submissions.push(*submission);
            }
        }
        submissions
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for RouteSubmissionCapture {
    fn drop(&mut self) {
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .remove(self.provider);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directed_route_selects_only_its_addressed_provider() {
        use crate::routes::{ChannelSubmission, RouteFact};

        let submission = ChannelSubmission {
            route_id: "route-test".into(),
            scope_key: "workspace".into(),
            project_id: None,
            fact: RouteFact {
                source: "attention".into(),
                identity: "directed".into(),
                fields: Default::default(),
                origin: None,
                summary: None,
                route_provenance: None,
            },
            transforms_json: None,
            created_at: 1,
            binding_ref: "route:route-test:directed".into(),
            text: "notify".into(),
            context: "[Cairn]".into(),
            job_id: None,
            initiated_by: None,
            destination: Some("discord:1/2".parse().unwrap()),
            fact_log_id: None,
        };
        assert_eq!(route_submission_provider(&submission), Some("discord"));
        let providers = ["imessage", "telegram", "discord"];
        assert_eq!(
            providers
                .into_iter()
                .filter(|provider| route_submission_provider(&submission) == Some(*provider))
                .collect::<Vec<_>>(),
            ["discord"]
        );
    }
}
