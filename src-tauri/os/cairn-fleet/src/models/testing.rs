use super::requests::{Request, RequestId, RequestState};
use super::rules::Acquirable;
use super::settings::Ms;
use crate::pools::{Pool, PoolKey, PoolMember};
use cairn_inference::control::Phase;
use cairn_inference::DeploymentId;
use std::collections::{BTreeMap, BTreeSet};

pub const SPARKS: &str = "sp1+sp2";

pub fn d(id: &str) -> DeploymentId {
    id.into()
}

pub fn pool(machines: &[&str]) -> Pool {
    Pool {
        key: PoolKey::of(machines.iter().copied()),
        members: machines
            .iter()
            .map(|machine| PoolMember {
                machine: machine.to_string(),
                link_address: None,
            })
            .collect(),
        rate_gbps: (machines.len() > 1).then_some(200),
    }
}

pub fn acquirable(id: &str, model: &str, machines: &[&str], pool: &str) -> Acquirable {
    Acquirable {
        deployment: d(id),
        model: model.to_string(),
        machines: machines.iter().map(|m| m.to_string()).collect(),
        head: machines[0].to_string(),
        pool: Some(pool.into()),
        refused: None,
        verbs: BTreeSet::new(),
        reserved_for: None,
        standby: false,
    }
}

pub fn catalog() -> BTreeMap<DeploymentId, Acquirable> {
    [
        acquirable("dsv4f-tp2", "deepseek", &["sp1", "sp2"], SPARKS),
        acquirable("qwen36-fast", "qwen", &["sp1"], SPARKS),
        acquirable("other", "other", &["sp2"], SPARKS),
    ]
    .into_iter()
    .map(|a| (a.deployment.clone(), a))
    .collect()
}

pub fn request(id: RequestId, deployment: &str, at: Ms) -> Request {
    Request {
        id,
        pool: SPARKS.into(),
        deployment: d(deployment),
        model: deployment.to_string(),
        requester: format!("agent-{id}"),
        at,
        state: RequestState::Waiting,
    }
}

pub fn ready(mut request: Request, at: Ms) -> Request {
    request.state = RequestState::Ready { at };
    request
}

pub fn healthy(since_ms: Ms) -> Phase {
    Phase::Healthy {
        since_ms,
        load_ms: None,
    }
}

pub fn starting(since_ms: Ms) -> Phase {
    Phase::Starting {
        since_ms,
        requested_ms: since_ms,
        leftover: Default::default(),
    }
}

pub fn reserving(since_ms: Ms) -> Phase {
    Phase::Reserving {
        since_ms,
        waiting_on: None,
        withheld: false,
    }
}

pub fn failed(at_ms: Ms, reason: &str) -> Phase {
    Phase::Failed {
        at_ms,
        reason: reason.into(),
        was_healthy: false,
        cause: cairn_inference::control::FailureCause::Profile,
    }
}

pub fn died(at_ms: Ms, reason: &str) -> Phase {
    Phase::Failed {
        at_ms,
        reason: reason.into(),
        was_healthy: true,
        cause: cairn_inference::control::FailureCause::Profile,
    }
}

pub fn machines(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|m| m.to_string()).collect()
}

pub fn inventory() -> cairn_inference::Inventory {
    cairn_inference::Inventory::from_yaml(
            r#"
    models:
      - {name: deepseek-ai/DeepSeek-V4-Flash}
      - {name: nvidia/Qwen3.6-35B}
      - {name: Qwen/Qwen3-Embedding-4B}
    profiles:
      - {id: dsv4f-tp2, model: {name: deepseek-ai/DeepSeek-V4-Flash}, servedName: deepseek-v4-flash, engine: {kind: command, start: ./start.sh}, requirements: {machines: 2}, aliases: [dsv4-flash]}
      - {id: qwen36-fast, model: {name: nvidia/Qwen3.6-35B}, servedName: qwen36-fast, engine: {kind: command, start: ./start.sh}, requirements: {machines: 1}}
      - {id: embed, model: {name: Qwen/Qwen3-Embedding-4B}, servedName: embed, engine: {kind: command, start: ./start.sh}, requirements: {machines: 1}}
    deployments:
      - {id: dsv4f-tp2, profile: dsv4f-tp2, machines: [sp1, sp2], head: sp1, apiPort: 8888, apiPath: /v1, healthPath: /v1/models}
      - {id: qwen36-fast, profile: qwen36-fast, machines: [sp1], head: sp1, apiPort: 8001, apiPath: /v1, healthPath: /v1/models}
      - {id: embed-fedora, profile: embed, machines: [fedora], head: fedora, apiPort: 8090, apiPath: /v1, healthPath: /health}
      - {id: embed-bbs, profile: embed, machines: [bbs], head: bbs, apiPort: 8090, apiPath: /v1, healthPath: /health}
    "#,
        )
        .unwrap()
}
