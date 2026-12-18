//! The production service launch host: a service process is a resident process
//! under a service lease, one lease per (project, owner, service), reused by
//! every incarnation so a rolling replace runs both generations in one cell.

use async_trait::async_trait;
use cairn_common::executor_protocol::{
    OwnerDeathPolicy, ProcessSandboxMode, ResidencyFootprint, ResidentProcessCwdRoot,
    ResidentProcessEventKind, ResidentProcessStatus, ResidentProcessStream, ResidentStreamFraming,
};
use cairn_common::wire_vocabulary::ResidentRuntimeAsset;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

use crate::project_services::types::{
    HostEvent, HostInput, HostProcess, LaunchError, LaunchSpec, MachineView, ProbeOutput,
    ResidentCallback,
};
use crate::project_services::ServiceOwner;
use crate::service_placement::{
    acquire_service_lease, ResidentLaunch, ServiceIdentity, ServiceLease, ServicePlacementError,
};

const SERVICE_ROLE: &str = "service";

#[derive(Default)]
pub struct LeaseHost {
    leases: Mutex<HashMap<String, Arc<ServiceLease>>>,
}

fn holder_id(project_id: &str, owner: &ServiceOwner, service: &str) -> String {
    match owner {
        ServiceOwner::Project => format!("project:{project_id}:{service}"),
        ServiceOwner::Thread { id, .. } => format!("thread:{project_id}:{id}:{service}"),
        ServiceOwner::Pack { pack, machine, .. } => format!("{pack}/{service}@{machine}"),
    }
}

fn holder_label(spec: &LaunchSpec) -> String {
    match &spec.owner {
        ServiceOwner::Project => format!("{}/{}", spec.project_key, spec.service),
        ServiceOwner::Thread { home, .. } => {
            format!("{}/{}/{}", spec.project_key, home.path(), spec.service)
        }
        ServiceOwner::Pack { pack, machine, .. } => {
            format!("{pack}/{} on {machine}", spec.service)
        }
    }
}

/// The package under `service/`, with `@cairn/sdk` beside it so the entry's
/// bare import resolves.
fn runtime_assets(
    host: &dyn LeaseLaunchHost,
    spec: &LaunchSpec,
) -> Result<Vec<ResidentRuntimeAsset>, String> {
    let mut assets: Vec<ResidentRuntimeAsset> = spec
        .files
        .iter()
        .map(|(path, data)| ResidentRuntimeAsset {
            path: format!("service/{path}"),
            data: data.clone(),
        })
        .collect();
    host.collect_sdk_assets(&mut assets)?;
    cairn_common::runtime::validate_runtime_assets(&assets)
        .map_err(|error| format!("service package and runtime rejected: {error}"))?;
    Ok(assets)
}

// WHY: Service process confinement applies regardless of service purpose.
fn launch_for(host: &dyn LeaseLaunchHost, spec: &LaunchSpec) -> Result<ResidentLaunch, String> {
    if let Some(native) = &spec.native {
        return Ok(native_launch(native));
    }
    let mut launch = process_for(spec);
    launch.runtime_assets = runtime_assets(host, spec)?;
    Ok(launch)
}

/// A machine service's resident: outside any fence, because it exists to
/// reach the machine (Axon talks to the accessibility daemon's socket). The
/// pack's pinned artifact runs unconfined; an override runs under the
/// operator credential floor, so a binary of someone's naming cannot read the
/// operator's authority secret. It carries no environment of Cairn's and no
/// relay: a native resident holds no bearer.
fn native_launch(native: &crate::project_services::declaration::NativeLaunch) -> ResidentLaunch {
    ResidentLaunch::with_mode(
        native.program.clone(),
        native.args.clone(),
        native.sandbox_mode,
    )
}

/// Whether the service's process spawns under a fence, read from the launch
/// it gets, so its residency is placed only on a machine that can apply one.
/// A project or thread service always does; a machine service never does.
fn spawns_fenced(spec: &LaunchSpec) -> bool {
    match &spec.native {
        Some(native) => native_launch(native),
        None => process_for(spec),
    }
    .sandbox_mode
    .applies_fence()
}

fn process_for(spec: &LaunchSpec) -> ResidentLaunch {
    let loader = format!(
        "await import(process.env.CAIRN_RUNTIME_ASSETS + \"/service/{}\")",
        spec.declaration
            .entry()
            .unwrap_or(crate::project_services::declaration::DEFAULT_ENTRY)
            .replace('"', "\\\"")
    );
    ResidentLaunch {
        program: "bun".to_string(),
        args: vec!["-e".to_string(), loader],
        env: spec.env.clone(),
        runtime_assets: Vec::new(),
        runtime_packages: Vec::new(),
        sandbox_mode: ProcessSandboxMode::Confined,
        cwd_root: ResidentProcessCwdRoot::ResidencyScratch,
        relay: None,
        // The service protocol is one JSON frame per stdout line. That holds by
        // `serve()`'s convention, not by construction: a raw write to fd 1 lands
        // here too, and a multi-line secret in it would be released in pieces
        // (cairn/5852).
        stdout_framing: ResidentStreamFraming::Lines,
    }
}

/// Where a service may run: its declaration's `executor`, by machine name,
/// platform, and toolchains, exactly as a `run` selector would place it.
///
/// A declaration that names a machine is held to it. One that does not leaves
/// the choice to the fleet, which ranks a services-only machine first, then
/// the runner's own, then any other only when the forecast says home is
/// clearly slower (the `services` route of the placement profile). Since the
/// resident is a `bun` process, an unnamed selector also requires the `bun`
/// toolchain, so the fleet never chooses a machine whose probe did not
/// measure one.
///
/// A service elsewhere reaches Cairn through its executor's resident relay,
/// with bearers bound to that relay, so placement is a choice and not a pin.
fn service_selector(spec: &LaunchSpec) -> cairn_common::executor_protocol::ExecutorSelector {
    use cairn_common::executor_protocol::ExecutorSelector;
    if let ServiceOwner::Pack { machine, .. } = &spec.owner {
        return crate::service_placement::named_executor(machine);
    }
    let declared = spec.declaration.executor.clone().unwrap_or_default();
    let mut required_toolchains = declared.required_toolchains;
    if declared.name.is_none() && !required_toolchains.iter().any(|name| name == "bun") {
        required_toolchains.push("bun".to_string());
    }
    ExecutorSelector {
        name: declared.name,
        os: declared.os,
        required_toolchains,
        ..ExecutorSelector::default()
    }
}

/// How long a service free to run anywhere waits, once in a runner's life, for
/// the colocated executor to attach before placing without it.
const FIRST_COLOCATED_ATTACH_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// What the supervisor is told about a refused placement or start. Only a
/// refusal the substrate made without judging the service is `Unplaced`: a
/// residency the fleet would not grant, a start it could not route, or a
/// start the executor would not admit.
fn launch_error(error: ServicePlacementError) -> LaunchError {
    match &error {
        ServicePlacementError::Unroutable(_)
        | ServicePlacementError::Ungranted(_)
        | ServicePlacementError::Unadmitted(_) => LaunchError::Unplaced(error.to_string()),
        _ => LaunchError::Failed(error.to_string()),
    }
}

impl LeaseHost {
    async fn lease(
        &self,
        host: &dyn LeaseLaunchHost,
        spec: &LaunchSpec,
    ) -> Result<Arc<ServiceLease>, LaunchError> {
        let id = holder_id(&spec.project_id, &spec.owner, &spec.service);
        if let Some(lease) = self.leases.lock().await.get(&id) {
            return Ok(lease.clone());
        }
        let selector = service_selector(spec);
        // Held outside the map's lock: a runner whose executor never comes makes
        // each service wait out the bound, not every service in turn.
        if selector.name.is_none() {
            host.wait_for_first_colocated_attach(FIRST_COLOCATED_ATTACH_WAIT)
                .await;
        }
        let mut leases = self.leases.lock().await;
        if let Some(lease) = leases.get(&id) {
            return Ok(lease.clone());
        }
        let label = holder_label(spec);
        // A machine service claims nothing, as desktop automation did: it is
        // the machine's own program, not work admitted onto the machine.
        let footprint = if spec.native.is_some() {
            ResidencyFootprint {
                memory_bytes: 0,
                disk_growth_bytes: 0,
            }
        } else {
            ResidencyFootprint {
                memory_bytes: spec.declaration.limits.memory_mb as u64 * 1024 * 1024,
                disk_growth_bytes: 64 * 1024 * 1024,
            }
        };
        let lease = Arc::new(
            acquire_service_lease(
                host.residency(),
                ServiceIdentity {
                    id: &id,
                    label: &label,
                },
                selector,
                footprint,
                OwnerDeathPolicy {
                    heartbeat_timeout_ms: 90_000,
                    reclaim_grace_ms: 30_000,
                },
                spawns_fenced(spec),
            )
            .await
            .map_err(launch_error)?,
        );
        lease.spawn_renewal();
        leases.insert(id, lease.clone());
        Ok(lease)
    }
}

#[async_trait]
impl ServiceHost for LeaseHost {
    async fn callback(
        &self,
        host: &dyn LeaseLaunchHost,
        spec: &LaunchSpec,
    ) -> Result<ResidentCallback, LaunchError> {
        let lease = self.lease(host, spec).await?;
        Ok(resident_callback(host, lease.executor_id().as_deref()))
    }

    async fn launch(
        &self,
        host: &dyn LeaseLaunchHost,
        spec: &LaunchSpec,
    ) -> Result<HostProcess, LaunchError> {
        let mut launch = launch_for(host, spec)?;
        let lease = self.lease(host, spec).await?;
        // Before the relay below is bound to the lease's machine: a home that
        // will not start this process is left now, so the grant names the
        // machine the process actually runs on.
        lease.settle_home(&launch).await.map_err(launch_error)?;
        // Generation-keyed, so a replacement starts beside the generation it
        // replaces rather than over it.
        let key = format!("svc-{}", spec.generation);
        // On another machine the service calls back through its executor's
        // relay, which accepts only bearers of this incarnation's runs. A
        // native resident has neither a bearer nor a relay.
        let relayed = match spec.native {
            Some(_) => None,
            None => match resident_callback(host, lease.executor_id().as_deref()) {
                ResidentCallback::Relayed { executor_id } => Some(executor_id),
                // A service reaches Cairn only through its executor's relay,
                // which keeps its bearer out of its launch environment. With
                // no route there is no relay to name, and the start would
                // carry the bearer in its environment to whichever machine
                // took it, so it waits for a route instead.
                ResidentCallback::Direct { .. } => {
                    return Err(LaunchError::Unplaced(
                        "no executor routes this service's residency, so it has no callback relay"
                            .into(),
                    ));
                }
            },
        };
        if let Some(executor_id) = relayed {
            host.refuse_runner_credentials(&launch.env)?;
            let holder = cairn_common::executor_protocol::ResidencyHolder::Service {
                service_id: holder_id(&spec.project_id, &spec.owner, &spec.service),
            };
            let minted = host.register_relay(
                &executor_id,
                &holder,
                &key,
                crate::resident_relay::RegisteredAuthority::Service(
                    crate::callback_sink::ServiceIncarnation {
                        project_id: spec.project_id.clone(),
                        owner_key: spec.owner.key().to_string(),
                        service: spec.service.clone(),
                        generation: spec.generation,
                    },
                ),
            );
            launch.relay = Some(minted);
        }
        let mut subscription = lease
            .start_resident(&key, SERVICE_ROLE, &launch)
            .await
            .map_err(launch_error)?;
        if let (Some(native), ServiceOwner::Pack { pack, machine, .. }) =
            (&spec.native, &spec.owner)
        {
            host.record_native_launch(&format!("{pack}/{}", spec.service), machine, native)
                .await;
        }
        let (sender, events) = mpsc::unbounded_channel();
        let mut machine_lost = lease.machine_lost_signal();
        cairn_common::task::spawn(async move {
            loop {
                // Biased: a report and the stream's closure can arrive together,
                // and the supervisor stops reading at the exit the closure becomes.
                let event = tokio::select! {
                    biased;
                    Ok(()) = machine_lost.changed() => {
                        if let Some(executor_id) = machine_lost.borrow_and_update().clone() {
                            let _ = sender.send(HostEvent::MachineLost { executor_id });
                        }
                        continue;
                    }
                    event = subscription.recv() => event,
                };
                let Some(event) = event else { break };
                match event.event {
                    ResidentProcessEventKind::Output { stream, data, .. } => {
                        let event = match stream {
                            ResidentProcessStream::Stderr => HostEvent::Stderr(data),
                            ResidentProcessStream::Stdout | ResidentProcessStream::Pty => {
                                HostEvent::Stdout(data)
                            }
                        };
                        let _ = sender.send(event);
                    }
                    ResidentProcessEventKind::State {
                        status:
                            ResidentProcessStatus::Exited {
                                exit_code,
                                executor_lost,
                                ..
                            },
                    } => {
                        let detail = if executor_lost {
                            "its executor disconnected"
                        } else {
                            "the process exited"
                        };
                        let _ = sender.send(HostEvent::Exited {
                            code: exit_code,
                            detail: detail.to_string(),
                            executor_lost,
                        });
                        return;
                    }
                    ResidentProcessEventKind::StorageStopped { evidence } => {
                        let _ = sender.send(HostEvent::Stderr(evidence.describe().into_bytes()));
                    }
                    ResidentProcessEventKind::State { .. }
                    | ResidentProcessEventKind::OutputEnded { .. } => {}
                }
            }
            let _ = sender.send(HostEvent::Exited {
                code: None,
                detail: "its event stream closed".to_string(),
                executor_lost: false,
            });
        });
        Ok(HostProcess {
            executor: lease.executor_name(),
            input: Arc::new(LeaseInput { lease, key }),
            events,
        })
    }

    async fn probe(
        &self,
        host: &dyn LeaseLaunchHost,
        spec: &LaunchSpec,
        program: &str,
        args: Vec<String>,
        timeout: std::time::Duration,
    ) -> Result<crate::project_services::types::ProbeOutput, String> {
        let lease = self
            .lease(host, spec)
            .await
            .map_err(|error| error.to_string())?;
        let output = lease
            .run_one_shot(program, args, timeout)
            .await
            .map_err(|error| error.to_string())?;
        Ok(crate::project_services::types::ProbeOutput {
            stdout: output.stdout,
            stderr: output.stderr,
            exit_code: output.exit_code,
        })
    }

    fn machines(&self, host: &dyn LeaseLaunchHost) -> Vec<MachineView> {
        host.machines()
    }

    async fn release(&self, project_id: &str, owner: &ServiceOwner, service: &str) {
        let lease = self
            .leases
            .lock()
            .await
            .remove(&holder_id(project_id, owner, service));
        if let Some(lease) = lease {
            if let Err(error) = lease.release().await {
                tracing::warn!(%error, service, "could not release a service lease");
            }
        }
    }
}

struct LeaseInput {
    lease: Arc<ServiceLease>,
    key: String,
}

#[async_trait]
impl HostInput for LeaseInput {
    async fn write(&self, bytes: &[u8]) -> Result<(), String> {
        self.lease
            .write_input(&self.key, bytes)
            .await
            .map_err(|error| error.to_string())
    }

    async fn kill(&self) {
        let _ = self.lease.stop_resident(&self.key).await;
    }
}

use super::declaration::NativeLaunch;
use crate::lease_residency::LeaseResidency;
use crate::resident_relay::RegisteredAuthority;
use cairn_common::executor_protocol::{ResidencyHolder, ResidentRelayGrant};

#[async_trait]
pub trait LeaseLaunchHost: Send + Sync {
    fn residency(&self) -> Arc<dyn LeaseResidency>;
    fn runner_callback_url(&self) -> String;
    fn machines(&self) -> Vec<MachineView>;
    fn collect_sdk_assets(&self, assets: &mut Vec<ResidentRuntimeAsset>) -> Result<(), String>;
    fn refuse_runner_credentials(&self, env: &[(String, String)]) -> Result<(), String>;
    fn register_relay(
        &self,
        executor_id: &str,
        holder: &ResidencyHolder,
        key: &str,
        authority: RegisteredAuthority,
    ) -> ResidentRelayGrant;
    async fn wait_for_first_colocated_attach(&self, timeout: std::time::Duration);
    async fn record_native_launch(&self, service_key: &str, machine: &str, native: &NativeLaunch);
}

/// Places service processes and carries their pipes.
#[async_trait]
pub trait ServiceHost: Send + Sync {
    async fn callback(
        &self,
        host: &dyn LeaseLaunchHost,
        spec: &LaunchSpec,
    ) -> Result<ResidentCallback, LaunchError>;
    async fn launch(
        &self,
        host: &dyn LeaseLaunchHost,
        spec: &LaunchSpec,
    ) -> Result<HostProcess, LaunchError>;
    /// Run `program args` once where `spec` is placed, as a native service's
    /// status probe.
    async fn probe(
        &self,
        host: &dyn LeaseLaunchHost,
        spec: &LaunchSpec,
        program: &str,
        args: Vec<String>,
        timeout: std::time::Duration,
    ) -> Result<ProbeOutput, String>;
    fn machines(&self, host: &dyn LeaseLaunchHost) -> Vec<MachineView>;
    /// The service has stopped; give back whatever its placement holds.
    async fn release(&self, project_id: &str, owner: &ServiceOwner, service: &str);
}

/// The one decision a project service's launch makes about its callback, from
/// the executor it is placed on.
///
/// Every placed service is relayed, this runner's own colocated executor
/// included, as terminals, REPLs and workflows are. The executor holds the
/// service's bearer and attaches it to what the service sends on its lineage
/// callback socket, so on macOS and Linux no bearer sits in the service's
/// launch environment. A service with no placement is answered `Direct`, and a
/// leased start refuses it as unplaced rather than launch it with its bearer.
fn resident_callback(
    host: &dyn LeaseLaunchHost,
    placed_executor: Option<&str>,
) -> ResidentCallback {
    match placed_executor {
        Some(executor_id) => ResidentCallback::Relayed {
            executor_id: executor_id.to_string(),
        },
        None => ResidentCallback::Direct {
            url: host.runner_callback_url(),
        },
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    pub fn echo_spec() -> LaunchSpec {
        let package = crate::project_services::declaration::package_from_files(
            "echo",
            vec![
                (
                    "service.yaml".into(),
                    include_bytes!("../../../../../.cairn/services/echo/service.yaml").to_vec(),
                ),
                (
                    "main.ts".into(),
                    include_bytes!("../../../../../.cairn/services/echo/main.ts").to_vec(),
                ),
            ],
        )
        .unwrap();
        LaunchSpec {
            project_id: "p".into(),
            project_key: "cairn".into(),
            owner: ServiceOwner::Project,
            service: "echo".into(),
            generation: 1,
            declaration: package.declaration,
            files: package.files,
            env: vec![("CAIRN_SERVICE".into(), "echo".into())],
            native: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::ResidentProcessIoMode;
    /// A machine service's holder carries `/` and `@`. The storage key splits
    /// on its first `:` only, and the executor names the scratch it keys by the
    /// owner id only after `safe_component`, so both take the id as it is.
    #[test]
    fn a_machine_service_holder_round_trips_through_its_storage_key() {
        use cairn_common::executor_protocol::{RepositoryLocator, ResidencyHolder};
        let id = holder_id("", &ServiceOwner::pack("axon", "bgsrv-mac"), "axon");
        let holder = ResidencyHolder::Service {
            service_id: id.clone(),
        };
        assert_eq!(
            ResidencyHolder::parse_storage_key(&holder.storage_key()),
            Some(holder)
        );
        let scratch = RepositoryLocator::ScratchOnly {
            owner_id: id.clone(),
        };
        assert_eq!(scratch.project_id(), id);
        assert_eq!(scratch.repository_id(), id);
    }

    /// Only the substrate's own refusals reach the supervisor as `Unplaced`:
    /// a start it could not route, a residency it would not grant, and a start
    /// the executor would not admit.
    #[test]
    fn only_the_substrates_refusals_are_unplaced() {
        for unplaced in [
            ServicePlacementError::Unroutable("lagging".into()),
            ServicePlacementError::Ungranted("no executor is currently attached".into()),
            ServicePlacementError::Unadmitted("resident storage guard refused preparation".into()),
        ] {
            assert!(matches!(launch_error(unplaced), LaunchError::Unplaced(_)));
        }
        for refused in [
            ServicePlacementError::Operation("spawn failed".into()),
            ServicePlacementError::Unavailable("no admission".into()),
            ServicePlacementError::InvalidRequest("bad".into()),
        ] {
            assert!(matches!(launch_error(refused), LaunchError::Failed(_)));
        }
    }

    /// The structural half of confinement: the process is a pipe, never a
    /// listener, and always confined.
    #[test]
    fn a_service_process_is_a_confined_pipe() {
        let package = crate::project_services::declaration::package_from_files(
            "echo",
            vec![
                ("service.yaml".into(), b"name: Echo\n".to_vec()),
                ("main.ts".into(), b"serve({})".to_vec()),
            ],
        )
        .unwrap();
        let spec = LaunchSpec {
            project_id: "p".into(),
            project_key: "cairn".into(),
            owner: ServiceOwner::Project,
            service: "echo".into(),
            generation: 1,
            declaration: package.declaration,
            files: package.files,
            env: vec![("CAIRN_SERVICE".into(), "echo".into())],
            native: None,
        };
        let selector = service_selector(&spec);
        assert_eq!(
            selector,
            cairn_common::executor_protocol::ExecutorSelector {
                required_toolchains: vec!["bun".to_string()],
                ..Default::default()
            },
            "a declaration that names no machine leaves the choice to the fleet, among machines with bun"
        );
        let mut remote = spec.clone();
        remote.declaration.executor = Some(cairn_common::executor_protocol::ExecutorSelector {
            os: Some("linux".into()),
            required_toolchains: vec!["uv".into()],
            ..Default::default()
        });
        let selector = service_selector(&remote);
        assert_eq!(selector.name, None);
        assert_eq!(selector.os.as_deref(), Some("linux"));
        assert_eq!(
            selector.required_toolchains,
            vec!["uv".to_string(), "bun".to_string()],
            "declared toolchains are kept, and bun is added once"
        );
        remote.declaration.executor = Some(cairn_common::executor_protocol::ExecutorSelector {
            required_toolchains: vec!["bun".into()],
            ..Default::default()
        });
        assert_eq!(
            service_selector(&remote).required_toolchains,
            vec!["bun".to_string()]
        );
        remote.declaration.executor = Some(cairn_common::executor_protocol::ExecutorSelector {
            name: Some("machine-b".into()),
            ..Default::default()
        });
        let named = service_selector(&remote);
        assert_eq!(
            named.name.as_deref(),
            Some("machine-b"),
            "a named machine still wins"
        );
        assert!(named.required_toolchains.is_empty());
        let launch = process_for(&spec);
        assert_eq!(launch.program, "bun");
        assert_eq!(launch.sandbox_mode, ProcessSandboxMode::Confined);
        assert!(launch.args[1].contains("/service/main.ts"));
        let process = launch.spec();
        assert_eq!(process.io, ResidentProcessIoMode::Pipe);
        assert_eq!(process.stdout_framing, ResidentStreamFraming::Lines);
        assert!(process.sandbox_policy.is_none());
    }

    /// A thread's service is launched by the same path as a project's: the
    /// same confined pipe and the same placement rule. It holds a lease of its own, never its project namesake's.
    #[test]
    fn a_thread_service_process_is_the_same_confined_pipe_on_its_own_lease() {
        let uri = "cairn://p/cairn/spanish/services/echo";
        let package = super::super::declaration::thread_package(
            "echo",
            uri,
            &serde_json::json!({"files": {"main.ts": "serve({})"}}),
        )
        .unwrap();
        let owner = ServiceOwner::Thread {
            id: "t-1".into(),
            home: cairn_uri::ThreadHome::top("spanish"),
        };
        let spec = LaunchSpec {
            project_id: "p".into(),
            project_key: "cairn".into(),
            owner: owner.clone(),
            service: "echo".into(),
            generation: 1,
            declaration: package.declaration,
            files: package.files,
            env: vec![("CAIRN_SERVICE".into(), "echo".into())],
            native: None,
        };

        // A machine service's override runs under the credential floor, the
        // pack's pinned artifact unconfined, and neither carries a policy.
        use crate::project_services::declaration::NativeLaunch;
        let overriding = native_launch(&NativeLaunch::overriding(
            "/opt/probe".to_string(),
            vec!["mcp".to_string()],
            None,
        ));
        assert_eq!(overriding.sandbox_mode, ProcessSandboxMode::CredentialFloor);
        assert_eq!(
            overriding.spec().sandbox_mode,
            ProcessSandboxMode::CredentialFloor
        );
        assert!(overriding.spec().sandbox_policy.is_none());
        let artifact = native_launch(&NativeLaunch::artifact(
            "managed:kit/probe".to_string(),
            vec!["mcp".to_string()],
            None,
        ));
        assert_eq!(artifact.sandbox_mode, ProcessSandboxMode::Unconfined);
        let elsewhere = super::super::declaration::thread_package(
            "echo",
            uri,
            &serde_json::json!({"files": {"main.ts": "serve({})"}, "manifest": {"executor": {"os": "linux"}}}),
        )
        .unwrap();
        let mut remote = spec.clone();
        remote.declaration = elsewhere.declaration;
        assert_eq!(service_selector(&remote).os.as_deref(), Some("linux"));
        assert_ne!(
            holder_id("p", &owner, "echo"),
            holder_id("p", &ServiceOwner::Project, "echo")
        );
    }
}
