use crate::fleet::Fleet;
use crate::fleet::*;
use cairn_common::authorization::AuthorityPlace;
use cairn_common::standing_grant::SSH_PROVIDER;
use cairn_core_base::account::device_enrollment::remote_client;
use cairn_core_base::account::executor_host::HostFacts;
use std::net::IpAddr;

use crate::orchestrator::Orchestrator;

pub(crate) trait ExecutorHostsFleetInternal {
    fn executor_link_addresses(&self) -> Vec<IpAddr>;
}

impl ExecutorHostsFleetInternal for Fleet {
    fn executor_link_addresses(&self) -> Vec<IpAddr> {
        self.lock_connections()
            .values()
            .filter(|entry| !entry.colocated)
            .filter_map(|entry| entry.link_path.as_ref())
            .map(|path| path.executor.ip().to_canonical())
            .filter(|address| !address.is_loopback())
            .collect()
    }
}

pub async fn executor_hosts(orch: &Orchestrator) -> Result<HostFacts, String> {
    let mut facts = HostFacts::default();
    let config = crate::config::settings::load_fleet(&orch.config_dir);
    for remote in config.remote_executors.values() {
        facts.add_identifier(&remote.host);
        for key in known_host_keys(&remote.host).await {
            facts.add_host_key(&key);
        }
    }
    for identity in config.remote_host_identities.values() {
        facts.add_identifier(identity);
    }
    for binding in config.inference_host_bindings.values() {
        facts.add_identifier(&binding.host_identity);
    }
    for address in orch.fleet.executor_link_addresses() {
        facts.add_address(address);
    }
    for address in cairn_common::net::interface_ipv4_addresses() {
        if !address.is_loopback() {
            facts.add_address(address.into());
        }
    }
    if let Some(name) = hostname::get()
        .ok()
        .and_then(|name| name.into_string().ok())
    {
        facts.add_identifier(&name);
        if let Some((short, _)) = name.split_once('.') {
            facts.add_identifier(short);
        }
    }
    let grants = cairn_db::storage::authority::reach_grants(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
    )
    .await
    .map_err(|error| error.to_string())?;
    for row in grants.iter().filter(|row| row.grant.revoked_at.is_none()) {
        if let AuthorityPlace::ExternalAccount {
            provider,
            account_id,
        } = &row.grant.scope.place
        {
            if provider == SSH_PROVIDER {
                facts.add_identifier(account_id);
            }
        }
    }
    Ok(facts)
}

async fn known_host_keys(host: &str) -> Vec<String> {
    let Some(host) = cairn_core_base::account::executor_host::host_identifier(host) else {
        return Vec::new();
    };
    let mut command = tokio::process::Command::from(cairn_common::spawn::command("ssh-keygen"));
    command
        .args(["-l", "-F", host.as_str()])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    match tokio::time::timeout(std::time::Duration::from_secs(5), command.output()).await {
        Ok(Ok(output)) => cairn_core_base::account::executor_host::known_hosts_fingerprints(
            &String::from_utf8_lossy(&output.stdout),
        ),
        _ => Vec::new(),
    }
}

pub async fn revoke_remote_clients_on_executor_hosts(orch: &Orchestrator, link: Option<IpAddr>) {
    let mut facts = match executor_hosts(orch).await {
        Ok(facts) => facts,
        Err(error) => {
            log::warn!("could not gather executor hosts to check remote GUI devices: {error}");
            return;
        }
    };
    if let Some(address) = link.filter(|address| !address.is_loopback()) {
        facts.add_address(address);
    }
    let runner = orch.anon_device_manager.device_id().to_string();
    match remote_client::revoke_on_executor_hosts(&orch.db.local, &runner, &facts).await {
        Ok(revoked) => {
            for (enrollment_id, evidence) in revoked {
                log::warn!(
                    "revoked remote GUI device {enrollment_id}: its host runs Cairn executor work ({evidence})"
                );
            }
        }
        Err(error) => {
            log::warn!("could not check remote GUI devices against executor hosts: {error}")
        }
    }
}
