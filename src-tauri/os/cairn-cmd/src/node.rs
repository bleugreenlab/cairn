use std::io::{self, IsTerminal, Write};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::executor;
use crate::invoke_client::InvokeClient;

#[derive(clap::Subcommand, Clone, Debug)]
pub(crate) enum NodeCommand {
    /// Turn a Linux machine into a dedicated Cairn node.
    ///
    /// Enrolls the machine if it is new, or upgrades an enrolled executor in
    /// place, keeping its identity, credential and warm cells. Shows what will
    /// change, then drains the machine, waits for its running work to finish,
    /// applies the profile as root, restarts the executor and checks its new
    /// measurements. Run it from your own terminal.
    Add(NodeAddArgs),
}

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct NodeAddArgs {
    /// An enrolled executor's name, or an SSH target in user@host form.
    pub(crate) target: String,
    /// Account that can act as root there without a password. Needed when the
    /// executor's own account can't use sudo, or the host runs an orchestrator.
    #[arg(long, value_name = "USER@HOST")]
    admin: Option<String>,
    /// Empty device to FORMAT for the build root. Cells then start cold.
    #[arg(long, value_name = "DEV")]
    build_device: Option<String>,
    /// Also create an account for an orchestrator.
    #[arg(long)]
    orch_account: bool,
    /// The orchestrator's port, which agent commands are refused.
    #[arg(long, value_name = "PORT")]
    orch_port: Option<u16>,
    /// Host memory to reserve for GPU workloads on a dedicated co-host.
    #[arg(long, value_name = "GIB")]
    gpu_memory_reserve_gib: Option<u64>,
    /// Package cache that agent commands may reach. Repeat for several.
    #[arg(long, value_name = "IP:PORT")]
    package_cache: Vec<std::net::SocketAddr>,
    /// Enable the bounded package store using the node's root-owned mirror and catalog settings.
    #[arg(long)]
    tool_store: bool,
    /// Show what would change and stop.
    #[arg(long)]
    dry_run: bool,
    /// Apply without asking.
    #[arg(long)]
    yes: bool,
}

impl NodeAddArgs {
    fn request(&self, dry_run: bool) -> Value {
        let mut options = json!({ "orchAccount": self.orch_account });
        let mut set = |key: &str, value: Option<Value>| {
            if let Some(value) = value {
                options[key] = value;
            }
        };
        set("admin", self.admin.clone().map(Value::from));
        set("buildDevice", self.build_device.clone().map(Value::from));
        set("orchPort", self.orch_port.map(Value::from));
        set(
            "gpuMemoryReserveGib",
            self.gpu_memory_reserve_gib.map(Value::from),
        );
        set(
            "packageCache",
            (!self.package_cache.is_empty()).then(|| json!(self.package_cache)),
        );
        set("toolStore", self.tool_store.then_some(Value::Bool(true)));
        json!({ "target": self.target, "options": options, "dryRun": dry_run })
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NodePlan {
    name: String,
    enrolled: bool,
    settled: bool,
    changes: Vec<String>,
    warnings: Vec<String>,
    isolation_summary: Option<String>,
}

impl NodePlan {
    fn describe(&self) -> String {
        let mut lines = Vec::new();
        if !self.enrolled {
            lines.push(format!(
                "{} is not enrolled. It would be enrolled first, and what the profile changes is known only after that.",
                self.name
            ));
        } else if self.settled {
            lines.push(format!(
                "{} is already a dedicated node; there is nothing to change.",
                self.name
            ));
        } else if self.changes.is_empty() {
            lines.push(format!(
                "{} has no pending host changes, but the profile has not been verified since it was applied.",
                self.name
            ));
        } else {
            lines.push(format!("Changes to {}:", self.name));
            lines.extend(self.changes.iter().map(|change| format!("  - {change}")));
        }
        lines.extend(
            self.warnings
                .iter()
                .map(|warning| format!("WARNING: {warning}")),
        );
        lines.extend(self.isolation_summary.iter().cloned());
        lines.join("\n")
    }
}

fn confirm(name: &str) -> Result<bool, String> {
    if !io::stdin().is_terminal() {
        return Err(
            "there is no terminal to confirm on; pass --yes to apply these changes, or --dry-run to only see them"
                .into(),
        );
    }
    eprint!("Drain {name}, apply this as root and restart its executor? [y/N] ");
    io::stderr().flush().map_err(|error| error.to_string())?;
    let mut answer = String::new();
    io::stdin()
        .read_line(&mut answer)
        .map_err(|error| error.to_string())?;
    Ok(matches!(
        answer.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

async fn add(args: &NodeAddArgs) -> Result<String, String> {
    let client = InvokeClient::from_environment().with_operator_credential();
    let plan = || client.invoke::<NodePlan>("provision_node", args.request(true));
    let mut planned = plan().await?;
    if !planned.enrolled && !args.dry_run {
        println!("{}", executor::enroll_target(&client, &args.target).await?);
        planned = plan().await?;
    }
    let description = planned.describe();
    if args.dry_run || planned.settled {
        return Ok(description);
    }
    println!("{description}");
    if !args.yes && !confirm(&planned.name)? {
        return Ok(format!("Nothing was changed on {}.", planned.name));
    }
    let started = client.invoke("provision_node", args.request(false)).await?;
    let finished = executor::follow_operation(&client, &started).await?;
    finished.into_account()
}

pub(crate) async fn run(command: NodeCommand) -> bool {
    let NodeCommand::Add(args) = command;
    match add(&args).await {
        Ok(account) => {
            println!("{account}");
            true
        }
        Err(error) => {
            eprintln!("cairn node add: {error}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        command: NodeCommand,
    }

    fn parse(arguments: &[&str]) -> Result<NodeAddArgs, clap::Error> {
        let NodeCommand::Add(args) =
            Cli::try_parse_from(["node", "add"].iter().chain(arguments))?.command;
        Ok(args)
    }

    #[test]
    fn node_add_sends_every_option_and_leaves_unset_ones_out() {
        let args = parse(&[
            "halo",
            "--admin",
            "root@halo",
            "--build-device",
            "/dev/nvme1n1",
            "--orch-account",
            "--orch-port",
            "3847",
            "--gpu-memory-reserve-gib",
            "16",
            "--package-cache",
            "10.0.0.5:80",
            "--package-cache",
            "[fd00::5]:80",
        ])
        .unwrap();
        assert_eq!(
            args.request(true),
            json!({
                "target": "halo",
                "dryRun": true,
                "options": {
                    "admin": "root@halo",
                    "buildDevice": "/dev/nvme1n1",
                    "orchAccount": true,
                    "orchPort": 3847,
                    "gpuMemoryReserveGib": 16,
                    "packageCache": ["10.0.0.5:80", "[fd00::5]:80"]
                }
            })
        );
        assert_eq!(
            parse(&["halo"]).unwrap().request(false),
            json!({"target": "halo", "dryRun": false, "options": {"orchAccount": false}})
        );
        assert_eq!(
            parse(&["halo", "--tool-store"]).unwrap().request(false)["options"]["toolStore"],
            true
        );
        assert!(parse(&["halo", "--package-cache", "cache:80"]).is_err());
        assert!(parse(&[]).is_err());
    }

    #[test]
    fn node_add_gpu_memory_reserve_accepts_only_nonnegative_integers() {
        let flag = "--gpu-memory-reserve-gib";
        let args = parse(&["halo", flag, "0"]).unwrap();
        assert_eq!(args.request(false)["options"]["gpuMemoryReserveGib"], 0);
        for invalid in ["-1", "1.5", "16GiB"] {
            assert!(parse(&["halo", flag, invalid]).is_err(), "{invalid}");
        }
        assert!(parse(&["halo", flag]).is_err());
    }

    #[test]
    fn a_settled_plan_still_reports_pending_isolation_activation() {
        let plan: NodePlan = serde_json::from_value(json!({
            "name": "halo", "enrolled": true, "settled": true,
            "changes": [], "warnings": [],
            "isolationSummary": "Resource isolation is not active. Reboot to activate it."
        }))
        .unwrap();
        assert!(plan.settled);
        assert!(plan.describe().contains("Reboot to activate it."));
    }

    #[test]
    fn a_plan_shows_each_change_and_names_the_device_it_will_format() {
        let plan: NodePlan = serde_json::from_value(json!({
            "name": "halo", "enrolled": true, "settled": false,
            "changes": ["create account cairn-cmd"],
            "warnings": ["/dev/nvme1n1 on halo will be formatted"]
        }))
        .unwrap();
        let shown = plan.describe();
        assert!(shown.contains("create account cairn-cmd"), "{shown}");
        assert!(shown.contains("/dev/nvme1n1"), "{shown}");
    }
}
