use crate::management::ManagementHost;
use cairn_common::authorization::AuthorityPlace;
use cairn_common::standing_grant::SSH_PROVIDER;
use cairn_core_base::account::device_enrollment::remote_client;
use cairn_core_base::account::executor_host::ExecutorHosts;

fn executor_name(executor_id: &str) -> String {
    format!("executor {executor_id}")
}

const RUNNER: &str = "this runner";

pub struct HostCheck {
    pub hosts: ExecutorHosts,
    _turn: tokio::sync::OwnedMutexGuard<()>,
}

pub async fn host_check(orch: &dyn ManagementHost) -> Result<HostCheck, String> {
    let turn = orch.fleet().remote_client_check_turn().await;
    Ok(HostCheck {
        hosts: executor_hosts(orch).await?,
        _turn: turn,
    })
}

pub async fn executor_hosts(orch: &dyn ManagementHost) -> Result<ExecutorHosts, String> {
    let mut hosts = ExecutorHosts::default();
    let config = cairn_config::settings::load_fleet(orch.config_dir());
    for (id, remote) in &config.remote_executors {
        let Some(host) = &remote.host else {
            continue;
        };
        let keys = known_host_keys(host).await;
        let facts = hosts.host(&executor_name(id));
        facts.add_identifier(host);
        for key in keys {
            facts.add_host_key(&key);
        }
    }
    for (id, identity) in &config.remote_host_identities {
        hosts.host(&executor_name(id)).add_identifier(identity);
    }
    for binding in config.inference_host_bindings.values() {
        hosts
            .host(&executor_name(&binding.inference_executor_id))
            .add_identifier(&binding.host_identity);
    }
    for (id, address) in orch.fleet().announced_executor_addresses() {
        hosts.host(&executor_name(&id)).add_address(address);
    }
    let machine = tokio::task::spawn_blocking(cairn_common::machine::machine_id)
        .await
        .ok()
        .flatten();
    let runner = hosts.host(RUNNER);
    if let Some(machine) = machine {
        runner.add_identifier(&machine);
    }
    for address in cairn_common::net::interface_ipv4_addresses() {
        if !address.is_loopback() {
            runner.add_address(address.into());
        }
    }
    if let Some(name) = hostname::get()
        .ok()
        .and_then(|name| name.into_string().ok())
    {
        runner.add_identifier(&name);
        if let Some((short, _)) = name.split_once('.') {
            runner.add_identifier(short);
        }
    }
    let grants = cairn_db::storage::authority::reach_grants(
        &orch.databases().local,
        cairn_core_base::labels::crud::DEFAULT_WORKSPACE_ID,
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
                hosts
                    .host(&format!("the machine standing grant {} reaches", row.label))
                    .add_identifier(account_id);
            }
        }
    }
    Ok(hosts)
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

pub async fn revoke_remote_clients_on_executor_hosts(orch: &dyn ManagementHost) {
    let runner = orch.runner_device_id().to_string();
    let _turn = orch.fleet().remote_client_check_turn().await;
    if remote_client::unrevoked(&orch.databases().local, &runner)
        .await
        .is_ok_and(|clients| clients.is_empty())
    {
        return;
    }
    let hosts = match executor_hosts(orch).await {
        Ok(hosts) => hosts,
        Err(error) => {
            log::warn!("could not gather executor hosts to check remote GUI devices: {error}");
            return;
        }
    };
    match remote_client::revoke_on_executor_hosts(&orch.databases().local, &runner, &hosts).await {
        Ok(revoked) => {
            for (enrollment_id, refusal) in revoked {
                log::warn!("revoked remote GUI device {enrollment_id} because {refusal}");
            }
        }
        Err(error) => {
            log::warn!("could not check remote GUI devices against executor hosts: {error}")
        }
    }
}
