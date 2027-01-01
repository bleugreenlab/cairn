use std::time::Duration;

use cairn_common::cairnos_act::SetupAct;
use cairn_common::executor_protocol::BoxSetupAttestation;
use cairn_common::identity::PrincipalRef;
use cairn_config::fleet::FleetConfig;
use cairn_config::settings::read_fleet_strict;
use cairn_core_base::account::device_enrollment::box_setup::{
    issue, standing, SetupGrant, SetupGrantRefusal,
};
use cairn_db::storage::box_setup_approval::{spent_approval, BoxSetupApproval};

use super::*;

#[derive(Debug, Clone)]
pub struct RemovalRequest {
    pub requested_by: PrincipalRef,
    pub provenance: String,
    pub acknowledged: bool,
}

#[derive(Debug, Clone)]
pub struct BoxAdmission {
    pub act: SetupAct,
    pub ceremony_id: String,
    pub executor_id: String,
    pub expected_device_id: Option<String>,
    pub platform: RemotePlatform,
    pub lifetime: Duration,
    pub removal: Option<RemovalRequest>,
}

// WHY: no Debug, so the grant cannot reach a log through its holder.
pub struct AdmittedBox {
    pub grant: String,
    pub device_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AdmissionRefused {
    #[error("No spent approval on this installation covers this box setup")]
    NotApproved,
    #[error("The approval and the request disagree about replacing a machine")]
    RemovalNotApproved,
    #[error("This setup's grant was already used; joining again needs a new setup")]
    AlreadyUsed,
    #[error("The executor ID {0} was already used, and is never given to another machine")]
    ExecutorIdTaken(String),
    #[error("The name {0} already belongs to another machine")]
    NameTaken(String),
    #[error("The box cannot be registered: {0}")]
    Invalid(String),
    #[error("The machine being replaced was not removed: {0}")]
    RemovalRefused(String),
    #[error("The box could not be admitted: {0}")]
    Unavailable(String),
}

impl AdmissionRefused {
    fn of(refusal: SetupGrantRefusal, executor_id: &str) -> Self {
        match refusal {
            SetupGrantRefusal::AlreadyUsed => Self::AlreadyUsed,
            SetupGrantRefusal::ExecutorIdTaken => Self::ExecutorIdTaken(executor_id.into()),
        }
    }
}

fn unavailable(error: impl ToString) -> AdmissionRefused {
    AdmissionRefused::Unavailable(error.to_string())
}

static ADMISSIONS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub fn new_box_executor_id(box_name: &str) -> String {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let name = safe_executor_id(box_name);
    let name = if name.is_empty() { "box" } else { &name };
    format!("{name}-{}", &suffix[..12])
}

fn box_config(
    admission: &BoxAdmission,
    approved: &BoxSetupAttestation,
) -> Result<RemoteExecutorConfig, AdmissionRefused> {
    if let SetupAct::Install {
        image_architecture, ..
    } = &admission.act
    {
        let approved = match image_architecture.as_str() {
            "amd64" | "x86_64" => RemotePlatform::LinuxX86_64,
            "arm64" | "aarch64" => RemotePlatform::LinuxArm64,
            other => {
                return Err(AdmissionRefused::Invalid(format!(
                    "{other} is not an architecture Cairn runs on"
                )))
            }
        };
        if approved != admission.platform {
            return Err(AdmissionRefused::Invalid(
                "its platform is not the one its operator approved".into(),
            ));
        }
    }
    let config = RemoteExecutorConfig {
        host: None,
        ssh_user: None,
        platform: admission.platform,
        binary_path: None,
        cairn_home: None,
        setup_id: Some(approved.setup_id.clone()),
        executor_id: admission.executor_id.clone(),
        device_id: admission
            .expected_device_id
            .clone()
            .unwrap_or_else(|| derive_device_id(&admission.executor_id)),
        display_name: admission.act.target().box_name.clone(),
        project_ids: Vec::new(),
        bootstrapped_at_unix_ms: None,
        legacy_retired_at_unix_ms: None,
        legacy_tunnel_port: None,
        extra_ssh_args: Vec::new(),
    };
    config.validate().map_err(AdmissionRefused::Invalid)?;
    if config.platform.os() != "linux" {
        return Err(AdmissionRefused::Invalid("a box runs Linux".into()));
    }
    Ok(config)
}

fn refuse_taken(
    orch: &dyn ManagementHost,
    fleet: &FleetConfig,
    config: &RemoteExecutorConfig,
    replaces: Option<&str>,
) -> Result<(), AdmissionRefused> {
    let id = &config.executor_id;
    let taken = || AdmissionRefused::ExecutorIdTaken(id.clone());
    let ours = match fleet.remote_executors.get(id) {
        Some(held) if held.setup_id == config.setup_id && held.device_id == config.device_id => {
            true
        }
        Some(_) => return Err(taken()),
        None => false,
    };
    let enrolling = orch
        .fleet()
        .management()
        .operations()
        .all()
        .iter()
        .any(|operation| operation.executor_id == *id);
    if replaces == Some(id.as_str())
        || orch.fleet().has_attached_executor(id)
        || (enrolling && !ours)
    {
        return Err(taken());
    }
    for held in fleet.remote_executors.values() {
        if held.executor_id == *id {
            continue;
        }
        if held.setup_id == config.setup_id {
            return Err(AdmissionRefused::Invalid(format!(
                "this setup already registered {}",
                held.executor_id
            )));
        }
        if held.device_id == config.device_id {
            return Err(AdmissionRefused::Invalid(format!(
                "the device ID {} already belongs to {}",
                held.device_id, held.display_name
            )));
        }
        if replaces != Some(held.executor_id.as_str())
            && executor_names_match(&held.display_name, &config.display_name)
        {
            return Err(AdmissionRefused::NameTaken(config.display_name.clone()));
        }
    }
    match orch.fleet().attached_executor_id(&config.display_name) {
        Some(holder) if replaces != Some(holder.as_str()) => {
            Err(AdmissionRefused::NameTaken(config.display_name.clone()))
        }
        _ => Ok(()),
    }
}

async fn replace(
    orch: &dyn ManagementHost,
    replaced: &str,
    request: &RemovalRequest,
    approval: &BoxSetupApproval,
) -> Result<(), AdmissionRefused> {
    // WHY: derived from the ceremony, so one approval can only ever name one removal and a retry repeats it.
    let operation_id = format!("box-setup:{}", approval.ceremony_id);
    let fleet = read_fleet_strict(orch.config_dir()).map_err(unavailable)?;
    if !fleet.remote_executors.contains_key(replaced)
        && !fleet.drains.removal_receipts().contains_key(&operation_id)
    {
        return Err(AdmissionRefused::RemovalRefused(format!(
            "{replaced} is not an enrolled machine"
        )));
    }
    // WHY: who asked and what approved are separate facts; the requester is never shown as the approver.
    let provenance = serde_json::json!({
        "requestedBy": {
            "principal": request.requested_by,
            "provenance": request.provenance,
        },
        "approvedBy": {
            "ceremony": approval.ceremony_id.as_str(),
            "key": approval.key_id.as_str(),
        },
    })
    .to_string();
    let actor = RemovalActor {
        principal: request.requested_by.clone(),
        provenance,
        operator: true,
    };
    let Err(error) = remove(
        orch,
        replaced,
        request.acknowledged,
        &actor,
        Some(&operation_id),
    )
    .await
    else {
        return Ok(());
    };
    // WHY: a refusal proves nothing changed. Once the credential is revoked the removal must be finished, not undone.
    let live = cairn_core_base::account::executor_enrollment::enrolled_remote_identities(
        &orch.databases().local,
        &orch.runner_device_id(),
    )
    .await
    .map_err(unavailable)?;
    if live.iter().any(|(id, _)| id == replaced) {
        Err(AdmissionRefused::RemovalRefused(error))
    } else {
        Err(unavailable(error))
    }
}

pub async fn admit_box(
    orch: &dyn ManagementHost,
    admission: &BoxAdmission,
) -> Result<AdmittedBox, AdmissionRefused> {
    let _one_at_a_time = ADMISSIONS.lock().await;
    let scope = orch.operator_scope().map_err(unavailable)?;
    let approval = spent_approval(
        &orch.databases().local,
        &scope,
        &admission.act,
        &admission.ceremony_id,
    )
    .await
    .map_err(unavailable)?
    .ok_or(AdmissionRefused::NotApproved)?;
    let approved = admission
        .act
        .approved()
        .ok_or(AdmissionRefused::NotApproved)?;
    let replaces = admission.act.target().replaces.as_deref();
    let replacement = match (replaces, &admission.removal) {
        (Some(replaced), Some(request)) => Some((replaced, request)),
        (None, None) => None,
        _ => return Err(AdmissionRefused::RemovalNotApproved),
    };
    let id = admission.executor_id.as_str();
    if let Some(refusal) = standing(&orch.databases().local, &approved.setup_id, id)
        .await
        .map_err(unavailable)?
    {
        return Err(AdmissionRefused::of(refusal, id));
    }
    let config = box_config(admission, &approved)?;
    let fleet = read_fleet_strict(orch.config_dir()).map_err(unavailable)?;
    refuse_taken(orch, &fleet, &config, replaces)?;
    if let Some((replaced, request)) = replacement {
        replace(orch, replaced, request, &approval).await?;
    }
    orch.fleet()
        .management()
        .lifecycle()
        .map_err(unavailable)?
        .register_box(config.clone())
        .await
        .map_err(unavailable)?;
    // WHY: held through the insert, so a removal either deletes this grant with the entry or finishes first.
    let admission_guard = orch.fleet().enrollment_admission().await;
    if admission_guard.enrollment_mutations_sealed() {
        return Err(unavailable("executor enrollment is sealed"));
    }
    let fleet = read_fleet_strict(orch.config_dir()).map_err(unavailable)?;
    if !fleet.remote_executors.contains_key(id) {
        return Err(unavailable(
            "the box was removed while it was being admitted",
        ));
    }
    let grant = issue(
        &orch.databases().local,
        &SetupGrant {
            approved,
            runner_device_id: orch.runner_device_id(),
            executor_id: id.into(),
            device_id: config.device_id.clone(),
            ttl_seconds: i64::try_from(admission.lifetime.as_secs()).map_err(unavailable)?,
        },
    )
    .await
    .map_err(unavailable)?
    .map_err(|refusal| AdmissionRefused::of(refusal, id))?;
    drop(admission_guard);
    Ok(AdmittedBox {
        grant,
        device_id: config.device_id,
    })
}
