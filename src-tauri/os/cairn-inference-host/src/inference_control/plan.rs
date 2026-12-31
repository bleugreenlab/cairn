use cairn_core::internal::orchestrator::inference_records::Heads;
use std::collections::BTreeMap;

use cairn_common::executor_protocol::{
    DeploymentApiKey, DeploymentOperation, DeploymentScript, DeploymentServes, PeerBlobSource,
};
use cairn_inference::control::{START_TIMEOUT_SECS, STOPPED_HEALTH_WAIT_SECS, STOP_TIMEOUT_SECS};
use cairn_inference::render::{
    render, render_dedicated_ranks, DedicatedContainerRuntime, RenderedRank,
};
use cairn_inference::{
    unknown_address, Address, Addresses, Deployment, Inventory, MachineName, Network,
};

pub(super) struct Plan {
    pub(super) dedicated: bool,
    pub(super) workers: Vec<RenderedRank>,
    pub(super) start: String,
    pub(super) stop: Option<String>,
    pub(super) cleanup: Option<String>,
    pub(super) health_url: String,
    pub(super) head: Address,
    pub(super) api_key: Option<DeploymentApiKey>,
    pub(super) serves: Option<DeploymentServes>,
}

impl Plan {
    pub(super) async fn of_heads(
        inventory: &Inventory,
        deployment: &Deployment,
        heads: &dyn Heads,
        api_key: Option<DeploymentApiKey>,
    ) -> Result<Self, String> {
        let mut runtimes = BTreeMap::new();
        if deployment
            .machines
            .iter()
            .any(|host| heads.has_inference_binding(host.as_str()))
        {
            for host in &deployment.machines {
                if !heads.has_inference_binding(host.as_str()) {
                    return Err("a deployment cannot mix dedicated and legacy ranks".into());
                }
                runtimes.insert(host.clone(), heads.dedicated_runtime(host.as_str()).await?);
            }
        }
        Self::render_plan(inventory, deployment, &heads.network(), api_key, &runtimes)
    }

    pub(super) fn of(
        inventory: &Inventory,
        deployment: &Deployment,
        network: &Network,
        api_key: Option<DeploymentApiKey>,
    ) -> Result<Self, String> {
        Self::render_plan(inventory, deployment, network, api_key, &BTreeMap::new())
    }

    pub(super) fn render_plan(
        inventory: &Inventory,
        deployment: &Deployment,
        network: &Network,
        api_key: Option<DeploymentApiKey>,
        runtimes: &BTreeMap<MachineName, DedicatedContainerRuntime>,
    ) -> Result<Self, String> {
        let profile = inventory
            .profiles
            .get(&deployment.profile)
            .ok_or_else(|| format!("its profile {} is missing", deployment.profile))?;
        let addresses = Addresses::new(inventory, network);
        let machines = addresses.machines_at(deployment);
        let dedicated = !runtimes.is_empty();
        let (start, stop, cleanup, workers) = if dedicated {
            let mut ranks = render_dedicated_ranks(profile, deployment, &machines, runtimes)
                .map_err(|refusal| refusal.0)?;
            let index = ranks
                .iter()
                .position(|rank| rank.machine == deployment.head)
                .ok_or("the dedicated plan has no head rank")?;
            let head = ranks.remove(index);
            (head.start, Some(head.stop.clone()), Some(head.stop), ranks)
        } else {
            let facts = inventory.model_of(profile).map(|model| &model.facts);
            let rendered =
                render(profile, facts, deployment, &machines).map_err(|refusal| refusal.0)?;
            (rendered.start, rendered.stop, rendered.cleanup, Vec::new())
        };
        let (head, serves) = head_health(deployment, profile, &addresses)?;
        Ok(Self {
            dedicated,
            workers,
            start,
            stop,
            cleanup,
            health_url: deployment.health_url(&head.address),
            head,
            api_key,
            serves,
        })
    }

    pub(super) fn head_operation(&self, operation: DeploymentOperation) -> DeploymentOperation {
        if self.dedicated {
            DeploymentOperation::DedicatedHead {
                operation: Box::new(operation),
            }
        } else {
            operation
        }
    }

    pub(super) fn start_operation(&self, peer_sources: Vec<PeerBlobSource>) -> DeploymentOperation {
        self.head_operation(DeploymentOperation::Start {
            script: self.start.clone(),
            timeout_secs: START_TIMEOUT_SECS,
            health_url: self.health_url.clone(),
            cleanup: self.cleanup.clone().map(|script| DeploymentScript {
                script,
                timeout_secs: STOP_TIMEOUT_SECS,
            }),
            api_key: self.api_key.clone(),
            peer_sources,
            serves: self.serves.clone(),
        })
    }

    pub(super) fn stop_operation(&self) -> Option<DeploymentOperation> {
        Some(self.head_operation(DeploymentOperation::Stop {
            script: self.stop.clone()?,
            health_url: self.health_url.clone(),
            timeout_secs: STOP_TIMEOUT_SECS,
            stopped_health_wait_secs: STOPPED_HEALTH_WAIT_SECS,
            api_key: self.api_key.clone(),
            serves: self.serves.clone(),
        }))
    }
}

pub(super) fn head_health(
    deployment: &Deployment,
    profile: &cairn_inference::profile::InferenceProfile,
    addresses: &Addresses<'_>,
) -> Result<(Address, Option<DeploymentServes>), String> {
    let head = addresses.from_orch(&deployment.head).ok_or_else(|| {
        format!(
            "its health URL cannot be formed because the head {}",
            unknown_address(&deployment.head)
        )
    })?;
    let serves = profile
        .engine
        .server()
        .and_then(|server| server.models_path())
        .map(|path| DeploymentServes {
            url: deployment.url(&head.address, path),
            model: profile.served_name.clone(),
        });
    Ok((head, serves))
}

pub(crate) fn rendered_head(
    inventory: &Inventory,
    deployment: &Deployment,
    network: &Network,
) -> Result<Address, String> {
    Plan::of(inventory, deployment, network, None).map(|plan| plan.head)
}
