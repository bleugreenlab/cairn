//! The runner's half of the resident-process relay: one context per terminal,
//! REPL, workflow runtime, or service process placed on a machine other than
//! the runner's.
//!
//! A resident process on a remote cannot reach the runner's loopback callback,
//! so its executor serves a local URL for that one process and forwards what
//! arrives there over the authenticated link, with the process's identity and
//! the credential it presented. The executor proves which process called; the
//! context here decides what that process may do. The two halves meet on the
//! relay id, a random routing name minted for one start of one process.
//!
//! A context lives as long as its process. It is registered before the start is
//! sent, bound to the executor link the start went out on, and learns the
//! process generation from the start's answer, because the executor assigns
//! generations. It is revoked when the process exits or is stopped, when its
//! residency is released, and when another process starts at its key. A link
//! that closes only *detaches* it: the executor re-announces its live relays as
//! the first frame of the next link ([`ResidentRelays::reattach`]), and a
//! context it does not announce is revoked then. Contexts are not persisted, so
//! a runner restart ends every one; a relayed call after that is refused as
//! unknown and its process has to be restarted (cairn/5562 follow-up A).
//!
//! Two kinds of authority, because the two kinds of resident authenticate
//! differently:
//!
//! - A terminal or REPL presents a per-process capability the runner minted and
//!   keeps only the SHA-256 of. A job's (a node's, task's or thread's) speaks
//!   for that job: the
//!   call is marked as that job's process and the dispatcher resolves the run
//!   it acts as on every call, so it outlives the turn that created it. A
//!   project's speaks for no run.
//! - A project service presents run bearers that change with every call. Each
//!   is bound to the relay audience of the executor the
//!   service runs on, and the run it verifies to must belong to this
//!   incarnation of this service.
//!
//! Either way the request is then held to its run by
//! [`cairn_core_base::callback_binding::bind_request_to_run`], the same rule the HTTP
//! callback applies to a bearer.

use crate::callback_sink::{CallbackSink, ServiceIncarnation, VerifiedServiceRun};
use std::collections::HashMap;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use rand::RngCore;
use sha2::{Digest, Sha256};

use cairn_common::executor_protocol::{
    RelayAuthorization, RelayIdentity, ResidencyHolder, ResidentRelayGrant,
};
use cairn_common::wire_vocabulary::ResidentRelayId;

use cairn_common::protocol::CallbackRequest;

/// What a relayed resident process is allowed to present, and for whom.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ResidentRelayAuthority {
    /// A terminal or REPL: the digest of the capability in its environment,
    /// and the run it speaks for. `None` for a process no run created, whose
    /// calls may name neither a run nor a thread.
    RunCapability {
        run_id: Option<String>,
        capability_digest: [u8; 32],
    },
    /// A node's or task's terminal or REPL: the digest of the capability in
    /// its environment, and the job it speaks for. Its calls are marked
    /// [`cairn_common::protocol::DispatchOrigin::RelayedJobProcess`] and carry
    /// no run from here; `dispatch::resolve_job_process_request` resolves one.
    JobCapability {
        job_id: String,
        capability_digest: [u8; 32],
    },
    /// One incarnation of a project service.
    ServiceBearers(ServiceIncarnation),
}

struct ResidentRelayContext {
    executor_id: String,
    /// The connection generation of the link the process's start went out on,
    /// or of the link that re-announced it. `None` between links.
    binding: Option<u64>,
    holder: ResidencyHolder,
    process_key: String,
    /// Learned from the start's answer, or from the first call when that
    /// answer has not been processed yet.
    process_generation: Option<u64>,
    /// An exit observed before the generation was learned.
    exited_generation: Option<u64>,
    authority: ResidentRelayAuthority,
    /// Unregisters the capability from output scrubbing when the context
    /// ends. Held, never read.
    _capability: Option<cairn_common::security::registry::SecretGuard<'static>>,
}

/// One relayed call, as its executor described it.
pub struct ResidentRelayCall<'a> {
    pub relay_id: &'a ResidentRelayId,
    pub holder: &'a ResidencyHolder,
    pub process_key: &'a str,
    pub process_generation: u64,
    pub authorization: &'a RelayAuthorization,
}

/// Every live resident relay this runner holds.
#[derive(Default)]
pub struct ResidentRelays {
    contexts: HashMap<ResidentRelayId, ResidentRelayContext>,
}

fn random_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn digest(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

fn register_capability(
    process_key: &str,
    capability: &str,
) -> Option<cairn_common::security::registry::SecretGuard<'static>> {
    use cairn_common::security::{
        registry::registry,
        secret::{SecretCategory, SecretId, SecretMaterial},
    };
    static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let id = SecretId::new(format!(
        "resident-relay-capability:{process_key}:{sequence}"
    ));
    match registry().register(
        id.clone(),
        SecretCategory::CallbackCredential,
        "resident process relay capability",
        SecretMaterial::from_string(capability.to_string()),
    ) {
        Ok(guard) => Some(guard),
        Err(error) => {
            tracing::warn!(secret = %id, %error, "resident relay capability was not registered for scrubbing");
            None
        }
    }
}

/// A capability minted for a terminal or REPL, and the relay grant that
/// carries its calls.
pub struct MintedResidentRelay {
    pub grant: ResidentRelayGrant,
    /// The per-process capability, sent in the start's `CAIRN_MCP_SECRET` (the
    /// executor strips it there on unix and attaches it on the lineage socket);
    /// `None` for a service, which presents its run bearers instead.
    pub capability: Option<String>,
}

impl ResidentRelays {
    /// Open a context for a process about to start on `executor_id` at
    /// `process_key`, ending any context an earlier start left there.
    ///
    /// `run_id` is the run a terminal or REPL speaks for; `service` names the
    /// incarnation a service's bearers must belong to. Exactly one applies.
    pub fn register(
        &mut self,
        executor_id: &str,
        holder: &ResidencyHolder,
        process_key: &str,
        authority: RegisteredAuthority,
    ) -> MintedResidentRelay {
        self.revoke_process(holder, process_key);
        let relay_id = ResidentRelayId(random_token());
        let (authority, capability, guard) = match authority {
            RegisteredAuthority::Run { run_id } => {
                let capability = random_token();
                let guard = register_capability(process_key, &capability);
                (
                    ResidentRelayAuthority::RunCapability {
                        run_id,
                        capability_digest: digest(&capability),
                    },
                    Some(capability),
                    guard,
                )
            }
            RegisteredAuthority::Job { job_id } => {
                let capability = random_token();
                let guard = register_capability(process_key, &capability);
                (
                    ResidentRelayAuthority::JobCapability {
                        job_id,
                        capability_digest: digest(&capability),
                    },
                    Some(capability),
                    guard,
                )
            }
            RegisteredAuthority::Service(incarnation) => (
                ResidentRelayAuthority::ServiceBearers(incarnation),
                None,
                None,
            ),
        };
        self.contexts.insert(
            relay_id.clone(),
            ResidentRelayContext {
                executor_id: executor_id.to_string(),
                binding: None,
                holder: holder.clone(),
                process_key: process_key.to_string(),
                process_generation: None,
                exited_generation: None,
                authority,
                _capability: guard,
            },
        );
        MintedResidentRelay {
            grant: ResidentRelayGrant { relay_id },
            capability,
        }
    }

    /// Bind a context to the link its start is being sent on.
    pub fn bind(
        &mut self,
        relay_id: &ResidentRelayId,
        executor_id: &str,
        generation: u64,
    ) -> Result<(), String> {
        let context = self
            .contexts
            .get_mut(relay_id)
            .ok_or_else(|| "this process's callback relay was revoked before its start was sent; start it again".to_string())?;
        if context.executor_id != executor_id {
            let expected = context.executor_id.clone();
            self.contexts.remove(relay_id);
            return Err(format!(
                "this process's callback relay was opened for executor {expected}, but its environment is on {executor_id}; start it again"
            ));
        }
        context.binding = Some(generation);
        Ok(())
    }

    /// Record the generation the executor assigned the process's start.
    pub fn learn_generation(&mut self, relay_id: &ResidentRelayId, generation: u64) {
        let exited = match self.contexts.get_mut(relay_id) {
            Some(context) => {
                context.process_generation = Some(generation);
                context.exited_generation == Some(generation)
            }
            None => return,
        };
        if exited {
            self.contexts.remove(relay_id);
        }
    }

    pub fn revoke(&mut self, relay_id: &ResidentRelayId) {
        self.contexts.remove(relay_id);
    }

    /// End the context of whatever runs, or ran, at `process_key`.
    pub fn revoke_process(&mut self, holder: &ResidencyHolder, process_key: &str) {
        self.contexts.retain(|_, context| {
            !(context.holder == *holder && context.process_key == process_key)
        });
    }

    /// End every context in a released residency.
    pub fn revoke_holder(&mut self, holder: &ResidencyHolder) {
        self.contexts.retain(|_, context| context.holder != *holder);
    }

    /// A process exited: end its context.
    pub fn process_exited(
        &mut self,
        executor_id: &str,
        holder: &ResidencyHolder,
        process_key: &str,
        generation: u64,
    ) {
        self.contexts.retain(|_, context| {
            if context.executor_id != executor_id
                || context.holder != *holder
                || context.process_key != process_key
            {
                return true;
            }
            match context.process_generation {
                Some(known) => known != generation,
                // The start's answer has not been read yet. Kept, with the
                // exit remembered, so learning that generation ends it.
                None => {
                    context.exited_generation = Some(generation);
                    true
                }
            }
        });
    }

    /// The link these contexts were bound to closed. They wait for the
    /// executor's next link to re-announce them.
    pub fn detach(&mut self, executor_id: &str, generation: u64) {
        for context in self.contexts.values_mut() {
            if context.executor_id == executor_id && context.binding == Some(generation) {
                context.binding = None;
            }
        }
    }

    /// An executor opened link `generation` naming the relays it still serves.
    ///
    /// An announced relay this runner holds for that executor, at the same
    /// process, is bound to the new link. A held relay that was waiting for a
    /// link and was not announced is gone from the executor and is revoked.
    /// One already bound to this link was started on it after the executor
    /// composed the announcement, and is kept. An announced relay this runner
    /// does not hold is ignored: its calls are refused as unknown.
    pub fn reattach(&mut self, executor_id: &str, generation: u64, relays: &[RelayIdentity]) {
        let mut announced = std::collections::HashSet::new();
        for relay in relays {
            let RelayIdentity::Resident {
                relay_id,
                holder,
                process_key,
                process_generation,
            } = relay
            else {
                continue;
            };
            let Some(context) = self.contexts.get_mut(relay_id) else {
                continue;
            };
            let same_process = context.executor_id == executor_id
                && context.holder == *holder
                && context.process_key == *process_key
                && context
                    .process_generation
                    .is_none_or(|known| known == *process_generation);
            if !same_process {
                continue;
            }
            context.process_generation = Some(*process_generation);
            context.binding = Some(generation);
            announced.insert(relay_id.clone());
        }
        self.contexts.retain(|relay_id, context| {
            context.executor_id != executor_id
                || context.binding == Some(generation)
                || announced.contains(relay_id)
        });
    }

    /// Decide one relayed call. On success `request.run_id` names the run the
    /// call is dispatched as, except for a job's process, whose call is marked
    /// as that job's and whose run the dispatcher resolves.
    ///
    /// Every origin set here is set from the context, never from the request:
    /// a request's own `origin` never deserializes, and this overwrites it.
    ///
    /// `verify_service` verifies a service's bearer against an audience and
    /// says which incarnation its run belongs to.
    pub fn authorize(
        &mut self,
        executor_id: &str,
        generation: u64,
        call: &ResidentRelayCall<'_>,
        request: &mut CallbackRequest,
        verify_service: &dyn Fn(&str, &str) -> Result<VerifiedServiceRun, String>,
    ) -> Result<(), String> {
        let context = self.contexts.get_mut(call.relay_id).ok_or_else(|| {
            "unknown resident relay: the process ended, or the runner restarted since it started; restart the terminal, REPL, or service".to_string()
        })?;
        if context.executor_id != executor_id {
            return Err("this resident relay belongs to a different executor".into());
        }
        match context.binding {
            Some(bound) if bound == generation => {}
            Some(_) => {
                return Err(
                    "this resident relay is bound to a different link of its executor".into(),
                );
            }
            None => return Err(
                "this resident relay has not been re-announced since its executor's link was lost"
                    .into(),
            ),
        }
        if context.holder != *call.holder || context.process_key != call.process_key {
            return Err("this resident relay belongs to a different process".into());
        }
        match context.process_generation {
            Some(known) if known != call.process_generation => {
                return Err(
                    "this resident relay belongs to an earlier start of this process".into(),
                );
            }
            Some(_) => {}
            None => context.process_generation = Some(call.process_generation),
        }
        let token = call
            .authorization
            .bearer_token()
            .ok_or_else(|| "a relayed call must present a `Bearer` credential".to_string())?;
        let run_id = match &context.authority {
            ResidentRelayAuthority::RunCapability {
                run_id,
                capability_digest,
            } => {
                if !cairn_core_base::callback_binding::constant_time_eq(
                    &digest(token),
                    capability_digest,
                ) {
                    return Err(
                        "this credential is not the one this process was started with".into(),
                    );
                }
                run_id.clone()
            }
            ResidentRelayAuthority::JobCapability {
                job_id,
                capability_digest,
            } => {
                if !cairn_core_base::callback_binding::constant_time_eq(
                    &digest(token),
                    capability_digest,
                ) {
                    return Err(
                        "this credential is not the one this process was started with".into(),
                    );
                }
                // Only a pool credential resolves a thread.
                request.thread_id = None;
                request.origin = Some(cairn_common::protocol::DispatchOrigin::RelayedJobProcess(
                    cairn_common::protocol::RelayedJobProcess {
                        job_id: job_id.clone(),
                        process: cairn_common::protocol::RelayedProcess {
                            relay_id: call.relay_id.clone(),
                            process_key: context.process_key.clone(),
                        },
                    },
                ));
                return Ok(());
            }
            ResidentRelayAuthority::ServiceBearers(incarnation) => {
                let verified = verify_service(token, executor_id)?;
                let same_service = verified.incarnation.project_id == incarnation.project_id
                    && verified.incarnation.owner_key == incarnation.owner_key
                    && verified.incarnation.service == incarnation.service;
                let same_generation = verified.incarnation.generation == incarnation.generation;
                if !same_service || (verified.standing && !same_generation) {
                    return Err(format!(
                        "run {} does not belong to this incarnation of service `{}`",
                        verified.run_id, incarnation.service
                    ));
                }
                if verified.standing {
                    cairn_core_base::callback_binding::bind_request_to_run(
                        request,
                        &verified.run_id,
                    )?;
                    request.origin =
                        Some(cairn_common::protocol::DispatchOrigin::StandingService {
                            run_id: verified.run_id,
                            generation: verified.incarnation.generation,
                        });
                    return Ok(());
                }
                Some(verified.run_id)
            }
        };
        match run_id {
            Some(run_id) => {
                cairn_core_base::callback_binding::bind_request_to_run(request, &run_id)
            }
            None => {
                if request.run_id.as_deref().is_some_and(|run| !run.is_empty()) {
                    return Err("this process was started for no run and cannot claim one".into());
                }
                cairn_core_base::callback_binding::hold_to_run_less_process(request)?;
                request.origin = Some(
                    cairn_common::protocol::DispatchOrigin::RelayedRunLessProcess(
                        cairn_common::protocol::RelayedProcess {
                            relay_id: call.relay_id.clone(),
                            process_key: context.process_key.clone(),
                        },
                    ),
                );
                Ok(())
            }
        }
    }

    /// Whether the process behind this relay is, as far as this runner can tell,
    /// still running. A context waiting for its executor's next link, or holding
    /// an exit it has not matched to a generation yet, counts as ended.
    pub fn is_live(&self, relay_id: &ResidentRelayId) -> bool {
        self.contexts
            .get(relay_id)
            .is_some_and(|context| context.binding.is_some() && context.exited_generation.is_none())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn is_empty(&self) -> bool {
        self.contexts.is_empty()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn len(&self) -> usize {
        self.contexts.len()
    }

    /// The relay this runner holds for the process at `process_key`, if any.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn relay_of_process(
        &self,
        holder: &ResidencyHolder,
        process_key: &str,
    ) -> Option<ResidentRelayId> {
        self.contexts
            .iter()
            .find(|(_, context)| context.holder == *holder && context.process_key == process_key)
            .map(|(relay_id, _)| relay_id.clone())
    }
}

/// Who a new relay context will authorize.
pub enum RegisteredAuthority {
    /// A process that speaks for one fixed run (a workflow runtime), or for
    /// none (a project terminal).
    Run {
        run_id: Option<String>,
    },
    /// A node's or task's terminal or REPL, which speaks for its job.
    Job {
        job_id: String,
    },
    Service(ServiceIncarnation),
}

/// Authorize one relayed resident call against the fleet's contexts and the host's
/// service bearers. On success `request.run_id` is the run the call
/// is dispatched as.
pub fn authorize_resident_relay(
    relays: &mut ResidentRelays,
    sink: &dyn CallbackSink,
    executor_id: &str,
    generation: u64,
    call: &ResidentRelayCall<'_>,
    request: &mut CallbackRequest,
) -> Result<(), String> {
    relays.authorize(
        executor_id,
        generation,
        call,
        request,
        &|token, audience| sink.verify_service_relay(token, audience),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn holder() -> ResidencyHolder {
        ResidencyHolder::Job {
            job_id: "job".into(),
        }
    }

    fn bearer(value: &str) -> RelayAuthorization {
        RelayAuthorization(format!("Bearer {value}"))
    }

    fn request(run_id: Option<&str>) -> CallbackRequest {
        CallbackRequest {
            cwd: "/".into(),
            run_id: run_id.map(str::to_string),
            tool: "read_batch".into(),
            payload: serde_json::json!({"paths": ["cairn:~"]}),
            ..CallbackRequest::default()
        }
    }

    fn no_services(_: &str, _: &str) -> Result<VerifiedServiceRun, String> {
        Err("no services here".into())
    }

    /// A terminal's relay, started and answered at generation 4 on link 7.
    fn started_terminal(relays: &mut ResidentRelays) -> (ResidentRelayId, String) {
        let minted = relays.register(
            "machine-b",
            &holder(),
            "shell",
            RegisteredAuthority::Run {
                run_id: Some("run-1".into()),
            },
        );
        let relay_id = minted.grant.relay_id;
        relays.bind(&relay_id, "machine-b", 7).unwrap();
        relays.learn_generation(&relay_id, 4);
        (relay_id, minted.capability.unwrap())
    }

    fn call<'a>(
        relay_id: &'a ResidentRelayId,
        holder: &'a ResidencyHolder,
        process_key: &'a str,
        process_generation: u64,
        authorization: &'a RelayAuthorization,
    ) -> ResidentRelayCall<'a> {
        ResidentRelayCall {
            relay_id,
            holder,
            process_key,
            process_generation,
            authorization,
        }
    }

    #[test]
    fn every_mismatch_is_refused_by_name() {
        let mut relays = ResidentRelays::default();
        let (relay_id, capability) = started_terminal(&mut relays);
        let holder = holder();
        let other_holder = ResidencyHolder::Job {
            job_id: "other".into(),
        };
        let auth = bearer(&capability);
        let wrong = bearer("not-the-capability");
        let unknown = ResidentRelayId("unknown".into());
        let cases: Vec<(&str, &str, u64, ResidentRelayCall<'_>, CallbackRequest)> = vec![
            (
                "unknown relay",
                "machine-b",
                7,
                call(&unknown, &holder, "shell", 4, &auth),
                request(None),
            ),
            (
                "wrong capability",
                "machine-b",
                7,
                call(&relay_id, &holder, "shell", 4, &wrong),
                request(None),
            ),
            (
                "wrong executor",
                "machine-c",
                7,
                call(&relay_id, &holder, "shell", 4, &auth),
                request(None),
            ),
            (
                "stale link",
                "machine-b",
                6,
                call(&relay_id, &holder, "shell", 4, &auth),
                request(None),
            ),
            (
                "other process",
                "machine-b",
                7,
                call(&relay_id, &other_holder, "shell", 4, &auth),
                request(None),
            ),
            (
                "other key",
                "machine-b",
                7,
                call(&relay_id, &holder, "other", 4, &auth),
                request(None),
            ),
            (
                "earlier start",
                "machine-b",
                7,
                call(&relay_id, &holder, "shell", 3, &auth),
                request(None),
            ),
            (
                "foreign run",
                "machine-b",
                7,
                call(&relay_id, &holder, "shell", 4, &auth),
                request(Some("run-2")),
            ),
        ];
        for (case, executor, generation, call, mut request) in cases {
            assert!(
                relays
                    .authorize(executor, generation, &call, &mut request, &no_services)
                    .is_err(),
                "{case} must be refused"
            );
        }
        let mut threaded = request(None);
        threaded.thread_id = Some("thread".into());
        relays
            .authorize(
                "machine-b",
                7,
                &call(&relay_id, &holder, "shell", 4, &auth),
                &mut threaded,
                &no_services,
            )
            .unwrap();
        assert_eq!(threaded.run_id.as_deref(), Some("run-1"));
        assert_eq!(threaded.thread_id, None, "a thread cannot re-attribute it");
        let mut fine = request(None);
        assert!(
            relays
                .authorize(
                    "machine-b",
                    7,
                    &call(&relay_id, &holder, "shell", 4, &auth),
                    &mut fine,
                    &no_services
                )
                .is_ok(),
            "refusals change nothing about the context"
        );
    }

    #[test]
    fn an_exited_or_stopped_or_replaced_process_loses_its_relay() {
        let holder = holder();
        for end in ["exit", "stop", "release", "replace"] {
            let mut relays = ResidentRelays::default();
            let (relay_id, capability) = started_terminal(&mut relays);
            match end {
                "exit" => relays.process_exited("machine-b", &holder, "shell", 4),
                "stop" => relays.revoke_process(&holder, "shell"),
                "release" => relays.revoke_holder(&holder),
                _ => {
                    relays.register(
                        "machine-b",
                        &holder,
                        "shell",
                        RegisteredAuthority::Run {
                            run_id: Some("run-1".into()),
                        },
                    );
                }
            }
            let auth = bearer(&capability);
            relays
                .authorize(
                    "machine-b",
                    7,
                    &call(&relay_id, &holder, "shell", 4, &auth),
                    &mut request(None),
                    &no_services,
                )
                .unwrap_err();
        }
    }

    #[test]
    fn an_exit_of_another_generation_does_not_end_a_relay_and_an_early_exit_does() {
        let holder = holder();
        let mut relays = ResidentRelays::default();
        let (_, _) = started_terminal(&mut relays);
        relays.process_exited("machine-b", &holder, "shell", 3);
        assert_eq!(relays.len(), 1);

        let mut relays = ResidentRelays::default();
        let minted = relays.register(
            "machine-b",
            &holder,
            "shell",
            RegisteredAuthority::Run { run_id: None },
        );
        relays.bind(&minted.grant.relay_id, "machine-b", 7).unwrap();
        relays.process_exited("machine-b", &holder, "shell", 1);
        assert_eq!(relays.len(), 1, "kept until its generation is known");
        relays.learn_generation(&minted.grant.relay_id, 1);
        assert_eq!(relays.len(), 0, "the exit it already saw ends it");
    }

    #[test]
    fn a_link_gap_detaches_and_reattachment_restores_or_revokes() {
        let holder = holder();
        let mut relays = ResidentRelays::default();
        let (kept, capability) = started_terminal(&mut relays);
        let minted = relays.register(
            "machine-b",
            &holder,
            "other",
            RegisteredAuthority::Run { run_id: None },
        );
        let dropped = minted.grant.relay_id;
        relays.bind(&dropped, "machine-b", 7).unwrap();
        relays.detach("machine-b", 7);

        let auth = bearer(&capability);
        relays
            .authorize(
                "machine-b",
                7,
                &call(&kept, &holder, "shell", 4, &auth),
                &mut request(None),
                &no_services,
            )
            .unwrap_err();

        relays.reattach(
            "machine-b",
            8,
            &[
                RelayIdentity::Resident {
                    relay_id: kept.clone(),
                    holder: holder.clone(),
                    process_key: "shell".into(),
                    process_generation: 4,
                },
                RelayIdentity::Resident {
                    relay_id: ResidentRelayId("never-held".into()),
                    holder: holder.clone(),
                    process_key: "x".into(),
                    process_generation: 1,
                },
                RelayIdentity::Batch {
                    runner_context_id: "ctx".into(),
                    request_id: "r".into(),
                    attempt_id: "a".into(),
                },
            ],
        );
        relays
            .authorize(
                "machine-b",
                8,
                &call(&kept, &holder, "shell", 4, &auth),
                &mut request(None),
                &no_services,
            )
            .unwrap();
        assert_eq!(relays.len(), 1, "the relay it did not announce is revoked");
    }

    #[test]
    fn reattachment_keeps_a_relay_already_started_on_the_new_link_and_ignores_other_machines() {
        let holder = holder();
        let mut relays = ResidentRelays::default();
        let fresh = relays.register(
            "machine-b",
            &holder,
            "new",
            RegisteredAuthority::Run { run_id: None },
        );
        relays.bind(&fresh.grant.relay_id, "machine-b", 8).unwrap();
        let elsewhere = relays.register(
            "machine-c",
            &holder,
            "there",
            RegisteredAuthority::Run { run_id: None },
        );
        relays
            .bind(&elsewhere.grant.relay_id, "machine-c", 2)
            .unwrap();
        relays.detach("machine-c", 2);
        relays.reattach("machine-b", 8, &[]);
        assert_eq!(relays.len(), 2);
    }

    #[test]
    fn a_relay_bound_to_the_wrong_machine_is_refused_and_dropped() {
        let mut relays = ResidentRelays::default();
        let minted = relays.register(
            "machine-b",
            &holder(),
            "shell",
            RegisteredAuthority::Run { run_id: None },
        );
        assert!(relays.bind(&minted.grant.relay_id, "machine-c", 1).is_err());
        assert_eq!(relays.len(), 0);
    }

    /// A node's terminal speaks for its job. Its relay marks the call as that
    /// job's process from the context alone, sets no run (the dispatcher
    /// resolves one), keeps the run it claims for the dispatcher to check, and
    /// drops any thread the caller named.
    #[test]
    fn a_job_terminal_is_marked_as_its_jobs_process_from_its_context() {
        let holder = ResidencyHolder::Job {
            job_id: "job-1".into(),
        };
        let mut relays = ResidentRelays::default();
        let minted = relays.register(
            "machine-b",
            &holder,
            "shell",
            RegisteredAuthority::Job {
                job_id: "job-1".into(),
            },
        );
        let relay_id = minted.grant.relay_id;
        relays.bind(&relay_id, "machine-b", 7).unwrap();
        relays.learn_generation(&relay_id, 4);
        let capability = minted.capability.expect("a terminal gets a capability");
        fn call<'a>(
            relay_id: &'a ResidentRelayId,
            holder: &'a ResidencyHolder,
            authorization: &'a RelayAuthorization,
        ) -> ResidentRelayCall<'a> {
            ResidentRelayCall {
                relay_id,
                holder,
                process_key: "shell",
                process_generation: 4,
                authorization,
            }
        }
        let started_with = bearer(&capability);
        let forged = bearer("not-the-capability");

        for claimed in [None, Some("run-created-it")] {
            let mut request = CallbackRequest {
                cwd: "/".into(),
                run_id: claimed.map(str::to_string),
                thread_id: Some("thread-elsewhere".into()),
                tool: "write".into(),
                payload: serde_json::json!({"changes": []}),
                ..Default::default()
            };
            relays
                .authorize(
                    "machine-b",
                    7,
                    &call(&relay_id, &holder, &started_with),
                    &mut request,
                    &no_services,
                )
                .unwrap();
            let process = request.relayed_job_process().expect("marked");
            assert_eq!(process.job_id, "job-1");
            assert_eq!(process.process.relay_id, relay_id);
            assert_eq!(process.process.process_key, "shell");
            assert_eq!(request.run_id.as_deref(), claimed);
            assert_eq!(request.thread_id, None);
            assert!(!request.is_unverified_local());
        }

        let mut request = CallbackRequest::default();
        relays
            .authorize(
                "machine-b",
                7,
                &call(&relay_id, &holder, &forged),
                &mut request,
                &no_services,
            )
            .unwrap_err();
        assert_eq!(request.origin, None);
    }

    #[test]
    fn a_runless_process_may_not_name_a_run() {
        let holder = holder();
        let mut relays = ResidentRelays::default();
        let minted = relays.register(
            "machine-b",
            &holder,
            "shell",
            RegisteredAuthority::Run { run_id: None },
        );
        let relay_id = minted.grant.relay_id;
        relays.bind(&relay_id, "machine-b", 1).unwrap();
        let auth = bearer(&minted.capability.unwrap());
        let mut fine = request(None);
        relays
            .authorize(
                "machine-b",
                1,
                &call(&relay_id, &holder, "shell", 1, &auth),
                &mut fine,
                &no_services,
            )
            .unwrap();
        assert_eq!(fine.run_id, None);
        assert!(
            fine.is_unverified_local(),
            "it is limited and labelled as any run-less caller is"
        );
        let named = fine.relayed_run_less_process().unwrap();
        assert_eq!(named.relay_id, relay_id);
        assert_eq!(named.process_key, "shell");
        assert!(relays
            .authorize(
                "machine-b",
                1,
                &call(&relay_id, &holder, "shell", 1, &auth),
                &mut request(Some("run")),
                &no_services
            )
            .is_err());
    }

    #[test]
    fn a_relay_stops_being_live_when_its_process_ends_or_its_link_is_lost() {
        let holder = holder();
        for end in ["exit", "stop", "release", "replace", "link", "early exit"] {
            let mut relays = ResidentRelays::default();
            let (relay_id, _) = started_terminal(&mut relays);
            assert!(relays.is_live(&relay_id), "{end}");
            match end {
                "exit" => relays.process_exited("machine-b", &holder, "shell", 4),
                "stop" => relays.revoke_process(&holder, "shell"),
                "release" => relays.revoke_holder(&holder),
                "replace" => {
                    relays.register(
                        "machine-b",
                        &holder,
                        "shell",
                        RegisteredAuthority::Run { run_id: None },
                    );
                }
                "link" => relays.detach("machine-b", 7),
                _ => {
                    relays
                        .contexts
                        .get_mut(&relay_id)
                        .unwrap()
                        .process_generation = None;
                    relays.process_exited("machine-b", &holder, "shell", 4);
                }
            }
            assert!(!relays.is_live(&relay_id), "{end}");
        }
    }

    fn incarnation(generation: u64) -> ServiceIncarnation {
        ServiceIncarnation {
            project_id: "p".into(),
            owner_key: String::new(),
            service: "echo".into(),
            generation,
        }
    }

    #[test]
    fn a_service_bearer_is_verified_at_its_executors_relay_audience_and_held_to_its_incarnation() {
        let holder = ResidencyHolder::Service {
            service_id: "project:p:echo".into(),
        };
        let mut relays = ResidentRelays::default();
        let minted = relays.register(
            "machine-b",
            &holder,
            "svc-2",
            RegisteredAuthority::Service(incarnation(2)),
        );
        assert!(
            minted.capability.is_none(),
            "a service presents its bearers, not a capability"
        );
        let relay_id = minted.grant.relay_id;
        relays.bind(&relay_id, "machine-b", 1).unwrap();
        relays.learn_generation(&relay_id, 1);
        let verify = |token: &str, executor_id: &str| {
            if executor_id != "machine-b" {
                return Err("wrong audience".to_string());
            }
            let verified = |run_id: &str, incarnation, standing| {
                Ok(VerifiedServiceRun {
                    run_id: run_id.into(),
                    incarnation,
                    standing,
                })
            };
            match token {
                "standing" => verified("run-standing", incarnation(2), true),
                "delegated" => verified("run-call", incarnation(2), false),
                // A call retried on this incarnation after an earlier one
                // failed keeps the delegation minted for the earlier one.
                "retried" => verified("run-retried", incarnation(1), false),
                "previous" => verified("run-old", incarnation(1), true),
                "other" => verified(
                    "run-judge",
                    ServiceIncarnation {
                        service: "judge".into(),
                        ..incarnation(2)
                    },
                    false,
                ),
                _ => Err("expired".to_string()),
            }
        };
        for (token, run) in [
            ("standing", "run-standing"),
            ("delegated", "run-call"),
            ("retried", "run-retried"),
        ] {
            let auth = bearer(token);
            let mut request = request(None);
            relays
                .authorize(
                    "machine-b",
                    1,
                    &call(&relay_id, &holder, "svc-2", 1, &auth),
                    &mut request,
                    &verify,
                )
                .unwrap();
            assert_eq!(request.run_id.as_deref(), Some(run));
            assert_eq!(
                request.origin,
                (token == "standing").then(|| {
                    cairn_common::protocol::DispatchOrigin::StandingService {
                        run_id: run.to_string(),
                        generation: 2,
                    }
                })
            );
            let wire = serde_json::to_value(&request).unwrap();
            assert!(serde_json::from_value::<CallbackRequest>(wire)
                .unwrap()
                .origin
                .is_none());
        }
        for token in ["previous", "other", "expired"] {
            let auth = bearer(token);
            assert!(
                relays
                    .authorize(
                        "machine-b",
                        1,
                        &call(&relay_id, &holder, "svc-2", 1, &auth),
                        &mut request(None),
                        &verify
                    )
                    .is_err(),
                "{token}"
            );
        }
    }
}

type ResidentProcessSubscriber =
    std::sync::Arc<dyn Fn(cairn_common::executor_protocol::ResidentProcessEvent) + Send + Sync>;

#[derive(Default)]
pub(crate) struct ResidentProcessSubscribers {
    next_id: u64,
    entries: Vec<(u64, ResidentProcessSubscriber)>,
}

#[must_use = "dropping the subscription unregisters the subscriber at once; hold it for as long as events matter, or `detach` it for a subscriber that lives as long as the fleet"]
pub struct ResidentProcessSubscription {
    id: u64,
    subscribers: std::sync::Weak<std::sync::Mutex<ResidentProcessSubscribers>>,
}

impl ResidentProcessSubscription {
    pub fn detach(mut self) {
        self.subscribers = std::sync::Weak::new();
    }
}

impl Drop for ResidentProcessSubscription {
    fn drop(&mut self) {
        if let Some(subscribers) = self.subscribers.upgrade() {
            let id = self.id;
            subscribers
                .lock()
                .unwrap()
                .entries
                .retain(|(entry, _)| *entry != id);
        }
    }
}

impl crate::lease_residency::ResidentSubscriptionGuard for ResidentProcessSubscription {}

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
    pub fn settle_resident_event(
        &self,
        executor_id: &str,
        mut event: cairn_common::executor_protocol::ResidentProcessEvent,
    ) -> Vec<cairn_common::executor_protocol::ResidentProcessEvent> {
        let holder_key = event.holder.storage_key();
        match &mut event.event {
            cairn_common::executor_protocol::ResidentProcessEventKind::Output {
                stream,
                data,
                ..
            } => {
                let settled = self.resident_output.lock().unwrap().settle_resident_bytes(
                    executor_id,
                    &holder_key,
                    &event.process_key,
                    event.process_generation,
                    *stream,
                    data,
                );
                // WHY: The terminal counts every PTY chunk even when its bytes are held back by the scrubber.
                if settled.is_empty()
                    && *stream != cairn_common::executor_protocol::ResidentProcessStream::Pty
                {
                    return Vec::new();
                }
                *data = settled;
                vec![event]
            }
            cairn_common::executor_protocol::ResidentProcessEventKind::State {
                status: cairn_common::executor_protocol::ResidentProcessStatus::Exited { .. },
            } => {
                let tails = crate::output_guard::finish_resident_process(
                    &self.resident_output,
                    executor_id,
                    &holder_key,
                    &event.process_key,
                    event.process_generation,
                );
                debug_assert!(tails.len() as u64 <= crate::output_guard::RELEASED_TAIL_SEQUENCES);
                let mut sequence = u64::MAX - tails.len() as u64;
                let mut settled: Vec<cairn_common::executor_protocol::ResidentProcessEvent> = tails
                    .into_iter()
                    .map(|(stream, data)| {
                        sequence += 1;
                        cairn_common::executor_protocol::ResidentProcessEvent {
                            event:
                                cairn_common::executor_protocol::ResidentProcessEventKind::Output {
                                    sequence,
                                    stream,
                                    data,
                                },
                            ..event.clone()
                        }
                    })
                    .collect();
                settled.push(event);
                settled
            }
            cairn_common::executor_protocol::ResidentProcessEventKind::State { .. }
            | cairn_common::executor_protocol::ResidentProcessEventKind::OutputEnded { .. }
            | cairn_common::executor_protocol::ResidentProcessEventKind::StorageStopped {
                ..
            } => vec![event],
        }
    }

    pub fn end_relay_of_exited_process(
        &self,
        executor_id: &str,
        event: &cairn_common::executor_protocol::ResidentProcessEvent,
    ) {
        if matches!(
            event.event,
            cairn_common::executor_protocol::ResidentProcessEventKind::State {
                status: cairn_common::executor_protocol::ResidentProcessStatus::Exited { .. }
            }
        ) {
            self.resident_relays().process_exited(
                executor_id,
                &event.holder,
                &event.process_key,
                event.process_generation,
            );
        }
    }

    pub fn resident_event_is_current(
        &self,
        executor_id: &str,
        generation: u64,
        event: &cairn_common::executor_protocol::ResidentProcessEvent,
    ) -> bool {
        let connections = self.connections.lock();
        let Some(connection) = connections
            .get(executor_id)
            .filter(|connection| connection.generation == generation)
        else {
            return false;
        };
        !connection.snapshot.cells.iter().any(|cell| {
            let holds_event = cell
                .residency
                .as_ref()
                .is_some_and(|residency| residency.holder == event.holder);
            if !holds_event {
                return false;
            }
            if cell.cell_epoch > event.cell_epoch {
                return true;
            }
            cell.cell_epoch == event.cell_epoch
                && cell
                    .occupancy
                    .processes
                    .get(&event.process_key)
                    .is_some_and(|process| process.generation > event.process_generation)
        })
    }

    pub fn residency_silence_diagnostic(&self, executor_id: &str, generation: u64) -> String {
        let now = crate::unix_time_ms();
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            return "residency operation lost its executor connection generation".into();
        };
        let report_silence_ms = now.saturating_sub(entry.last_progress_unix_ms);
        let now_ns = crate::link_clock::monotonic_now_ns();
        if let Some(reader_silence_ms) = entry
            .link_clock
            .reader_silence_ms(now_ns)
            .filter(|silence| *silence > crate::link_clock::READER_ABSENT_AFTER_MS)
        {
            let (phase, age_ms) = entry.link_clock.ingest_state(now_ns);
            format!(
                "runner socket reader stopped turning over ({reader_silence_ms}ms silent; ingest {} for {age_ms}ms)",
                phase.as_str()
            )
        } else if report_silence_ms
            > cairn_common::executor_protocol::EXECUTOR_PROGRESS_FRESHNESS_MS
        {
            format!(
                "executor snapshot stream stopped reporting residency progress ({report_silence_ms}ms silent)"
            )
        } else {
            let executor = crate::connection::executor_public_name(entry);
            let phase = entry
                .snapshot
                .in_flight_residency_operations
                .values()
                .max_by_key(|evidence| evidence.last_progress_unix_ms)
                .map(|evidence| format!("{:?}", evidence.state))
                .unwrap_or_else(|| "no request-scoped phase".into());
            format!(
                "executor {executor} stopped publishing residency operation progress; last observed phase: {phase}"
            )
        }
    }

    pub fn subscribe_resident_process_events(
        &self,
        subscriber: impl Fn(cairn_common::executor_protocol::ResidentProcessEvent)
            + Send
            + Sync
            + 'static,
    ) -> ResidentProcessSubscription {
        let mut subscribers = self.resident_process_subscribers.lock().unwrap();
        let id = subscribers.next_id;
        subscribers.next_id += 1;
        subscribers
            .entries
            .push((id, std::sync::Arc::new(subscriber)));
        ResidentProcessSubscription {
            id,
            subscribers: std::sync::Arc::downgrade(&self.resident_process_subscribers),
        }
    }

    pub fn publish_resident_process_event(
        &self,
        event: cairn_common::executor_protocol::ResidentProcessEvent,
    ) {
        // WHY: A subscriber can drop its registration during delivery, so call it outside the registry lock.
        let subscribers: Vec<ResidentProcessSubscriber> = self
            .resident_process_subscribers
            .lock()
            .unwrap()
            .entries
            .iter()
            .map(|(_, subscriber)| subscriber.clone())
            .collect();
        for subscriber in subscribers {
            subscriber(event.clone());
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn resident_process_subscriber_count(&self) -> usize {
        self.resident_process_subscribers
            .lock()
            .unwrap()
            .entries
            .len()
    }
}
