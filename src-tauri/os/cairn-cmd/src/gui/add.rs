use std::time::Duration;

use serde_json::{json, Value};

use crate::invoke_client::InvokeClient;

const POLL: Duration = Duration::from_secs(1);
const MAX_CONSECUTIVE_POLL_FAILURES: u32 = 5;

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct AddArgs {
    /// SSH target in user@host form.
    pub(crate) target: String,
    /// Name shown in Settings > Remote devices. Defaults to the host's first label.
    #[arg(long)]
    pub(crate) name: Option<String>,
    /// Extra argument passed to ssh. Repeat once per argument.
    #[arg(long = "ssh-arg", allow_hyphen_values = true)]
    pub(crate) ssh_args: Vec<String>,
}

#[derive(Debug, PartialEq)]
enum Progress {
    Waiting(String),
    Done(Option<String>),
    Failed(String),
}

fn default_name(target: &str) -> String {
    let host = target.rsplit_once('@').map_or(target, |(_, host)| host);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if host.parse::<std::net::IpAddr>().is_ok() {
        return host.to_owned();
    }
    host.split('.').next().unwrap_or(host).to_owned()
}

fn step_label(step: &str) -> &str {
    match step {
        "stageCli" => "installing the cairn command",
        "stageBootstrap" => "writing the bootstrap file",
        "stageBundle" => "installing the GUI bundle",
        "enroll" => "enrolling the device",
        "verifyManifest" => "verifying the bundle with the runner",
        "stageLauncher" => "installing the launcher",
        "activate" => "activating the install",
        other => other,
    }
}

fn classify(view: &Value) -> Progress {
    let text = |key: &str| view.get(key).and_then(Value::as_str);
    match text("state").unwrap_or_default() {
        "awaitingApproval" => {
            Progress::Waiting("waiting for approval in Settings > Remote devices".into())
        }
        "running" => Progress::Waiting(text("step").map_or("working", step_label).to_owned()),
        "succeeded" => Progress::Done(text("enrollmentId").map(str::to_owned)),
        "failed" => Progress::Failed(format!(
            "failed while {}: {}",
            text("step").map_or("provisioning", step_label),
            text("reason").unwrap_or("no reason given")
        )),
        "cancelled" => Progress::Failed("cancelled".into()),
        "expired" => Progress::Failed("the approval window expired; run the command again".into()),
        other => Progress::Failed(format!("the runner reported an unknown state `{other}`")),
    }
}

fn describe_probe(view: &Value) -> String {
    let text = |key: &str| view.get(key).and_then(Value::as_str).unwrap_or("unknown");
    let keys = view
        .get("hostKeyFingerprints")
        .and_then(Value::as_array)
        .map(|keys| {
            keys.iter()
                .filter_map(Value::as_str)
                .map(|key| format!("  {key}"))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let tpm = if view.get("tpm").and_then(Value::as_bool) == Some(true) {
        " (TPM present)"
    } else {
        ""
    };
    format!(
        "Device {}\n  name: {}\n  arch: {}\n  key backing: {}{tpm}\n  host keys:\n{keys}\n\nApprove this device in Settings > Remote devices on this machine. Nothing is installed until you do.",
        text("target"),
        text("displayName"),
        text("arch"),
        text("keyBacking"),
    )
}

pub(crate) async fn run(args: AddArgs) -> i32 {
    let client = InvokeClient::from_environment().with_operator_credential();
    let name = args
        .name
        .clone()
        .unwrap_or_else(|| default_name(&args.target));
    let started: Value = match client
        .invoke(
            "remote_gui_provision_start",
            json!({"target": args.target, "displayName": name, "sshArgs": args.ssh_args}),
        )
        .await
    {
        Ok(view) => view,
        Err(error) => {
            eprintln!("cairn gui add: {error}");
            return 1;
        }
    };
    let Some(id) = started.get("provisioningId").and_then(Value::as_str) else {
        eprintln!("cairn gui add: the runner answered without a provisioning ID");
        return 1;
    };
    eprintln!("{}", describe_probe(&started));
    follow(&client, id).await
}

async fn follow(client: &InvokeClient, id: &str) -> i32 {
    let mut last = String::new();
    let mut failures = 0;
    let mut tick = tokio::time::interval(POLL);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                let cancelled = client
                    .invoke::<Value>("remote_gui_provision_cancel", json!({"provisioningId": id}))
                    .await;
                match cancelled {
                    Ok(_) => eprintln!("Cancelled."),
                    Err(error) => eprintln!("Could not cancel: {error}"),
                }
                return 1;
            }
            _ = tick.tick() => {}
        }
        let views: Vec<Value> = match client.invoke("remote_gui_provision_list", json!({})).await {
            Ok(views) => {
                failures = 0;
                views
            }
            Err(error) => {
                failures += 1;
                if failures >= MAX_CONSECUTIVE_POLL_FAILURES {
                    eprintln!("cairn gui add: {error}");
                    return 1;
                }
                continue;
            }
        };
        let Some(view) = views
            .iter()
            .find(|view| view.get("provisioningId").and_then(Value::as_str) == Some(id))
        else {
            eprintln!("cairn gui add: the runner stopped reporting this provisioning");
            return 1;
        };
        match classify(view) {
            Progress::Waiting(label) => {
                if label != last {
                    eprintln!("{label}");
                    last = label;
                }
            }
            Progress::Done(enrollment) => {
                println!(
                    "Device enrolled{}.",
                    enrollment.map_or(String::new(), |id| format!(" ({id})"))
                );
                return 0;
            }
            Progress::Failed(reason) => {
                eprintln!("cairn gui add: {reason}");
                return 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_name_is_the_hosts_first_label() {
        assert_eq!(default_name("me@tablet.tail1234.ts.net"), "tablet");
        assert_eq!(default_name("me@10.0.0.5"), "10.0.0.5");
        assert_eq!(default_name("me@[fd7a::1]"), "fd7a::1");
        assert_eq!(default_name("me@box"), "box");
    }

    #[test]
    fn every_provisioning_state_maps_to_one_outcome() {
        let view = |state: &str| json!({"state": state, "step": "enroll", "reason": "nope", "enrollmentId": "e1"});
        assert!(matches!(
            classify(&view("awaitingApproval")),
            Progress::Waiting(_)
        ));
        assert_eq!(
            classify(&view("running")),
            Progress::Waiting("enrolling the device".into())
        );
        assert_eq!(
            classify(&view("succeeded")),
            Progress::Done(Some("e1".into()))
        );
        for state in ["failed", "cancelled", "expired", "something-new"] {
            assert!(
                matches!(classify(&view(state)), Progress::Failed(_)),
                "{state}"
            );
        }
        assert!(
            matches!(classify(&view("failed")), Progress::Failed(reason) if reason.contains("nope"))
        );
    }

    #[test]
    fn the_probe_summary_names_arch_host_keys_and_key_backing() {
        let text = describe_probe(&json!({
            "target": "me@box", "displayName": "box", "arch": "linux-arm64",
            "keyBacking": "os_backed", "tpm": true,
            "hostKeyFingerprints": ["SHA256:abc"],
        }));
        for needle in [
            "linux-arm64",
            "os_backed",
            "TPM present",
            "SHA256:abc",
            "Remote devices",
        ] {
            assert!(text.contains(needle), "{needle} in {text}");
        }
    }
}
