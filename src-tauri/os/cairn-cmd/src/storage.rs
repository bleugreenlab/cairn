use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};

use crate::invoke_client::InvokeClient;

const POLL: Duration = Duration::from_secs(2);

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stream {
    /// The runner database, cairn.db.
    Db,
    /// A project's jj-store and the git objects and refs it rests on.
    Jj,
}

impl Stream {
    fn as_str(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::Jj => "jj",
        }
    }
}

#[derive(clap::Subcommand, Clone, Debug)]
pub(crate) enum StorageCommand {
    /// Back up to the configured destinations: status, snapshots, passes and
    /// verification.
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },
    /// Restore a snapshot into an empty directory and verify it. Nothing live
    /// is changed; the output ends with the steps to swap it in.
    Restore {
        #[arg(long, value_enum)]
        stream: Stream,
        /// The project id or key (the jj stream).
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        snapshot: String,
        /// An empty or new directory, clear of the live data directory.
        #[arg(long)]
        into: PathBuf,
        /// The instance that took the snapshot, when it is not this runner
        /// (recovering a lost database): `cairn storage backup instances`.
        #[arg(long)]
        instance: Option<String>,
        /// The backup destination to restore from; needed when more than one
        /// is configured. A disabled destination restores too.
        #[arg(long)]
        destination: Option<String>,
        /// `quick_check` instead of the full `integrity_check` (db stream).
        #[arg(long)]
        quick: bool,
        /// Give the restored database a new backup instance id, for a copy
        /// that runs beside the original (db stream).
        #[arg(long)]
        fork_instance: bool,
        /// Wait for the restore to finish; exit non-zero if it fails.
        #[arg(long)]
        wait: bool,
    },
}

#[derive(clap::Subcommand, Clone, Debug)]
pub(crate) enum BackupCommand {
    /// What ran, what failed, and what is due next.
    Status,
    /// Every instance with backups in a destination, read from it alone: how
    /// a runner that lost its database finds what to restore.
    Instances {
        /// The backup destination; needed when more than one is configured.
        #[arg(long)]
        destination: Option<String>,
    },
    /// Committed snapshots, newest first.
    List {
        #[arg(long, value_enum)]
        stream: Option<Stream>,
        #[arg(long)]
        project: Option<String>,
        /// Another instance's snapshots (see `instances`).
        #[arg(long)]
        instance: Option<String>,
        /// The backup destination; needed when more than one is configured.
        #[arg(long)]
        destination: Option<String>,
    },
    /// Run a pass now.
    Run {
        #[arg(long, value_enum)]
        stream: Option<Stream>,
        #[arg(long)]
        project: Option<String>,
        /// One destination, even a disabled one; every enabled one without it.
        #[arg(long)]
        destination: Option<String>,
        /// Wait for every pass to finish; exit non-zero if one fails.
        #[arg(long)]
        wait: bool,
    },
    /// Download a snapshot and check every hash, keeping nothing.
    Verify {
        snapshot: String,
        #[arg(long, value_enum)]
        stream: Option<Stream>,
        #[arg(long)]
        project: Option<String>,
        /// Another instance's snapshot (see `instances`).
        #[arg(long)]
        instance: Option<String>,
        /// The backup destination; needed when more than one is configured.
        #[arg(long)]
        destination: Option<String>,
        #[arg(long)]
        wait: bool,
    },
}

fn args(pairs: &[(&str, Option<Value>)]) -> Value {
    let mut out = serde_json::Map::new();
    for (key, value) in pairs {
        if let Some(value) = value {
            out.insert((*key).to_string(), value.clone());
        }
    }
    Value::Object(out)
}

async fn status(client: &InvokeClient, run_ids: &[i64]) -> Result<Value, String> {
    client
        .invoke("storage_backup_status", json!({ "runIds": run_ids }))
        .await
}

async fn wait_for_runs(client: &InvokeClient, ids: &[i64]) -> Result<bool, String> {
    loop {
        let answer = status(client, ids).await?;
        let runs = answer["runs"].as_array().cloned().unwrap_or_default();
        if runs.len() == ids.len()
            && runs
                .iter()
                .all(|run| run["outcome"].as_str() != Some("running"))
        {
            let mut ok = true;
            for run in &runs {
                let outcome = run["outcome"].as_str().unwrap_or("?");
                ok &= matches!(outcome, "ok" | "skipped");
                println!(
                    "{} {}: {outcome}{}{}",
                    run["stream"].as_str().unwrap_or("?"),
                    run["subject"].as_str().unwrap_or("?"),
                    run["snapshotId"]
                        .as_str()
                        .map(|id| format!(" (snapshot {id})"))
                        .unwrap_or_default(),
                    run["detail"]
                        .as_str()
                        .map(|detail| format!(": {detail}"))
                        .unwrap_or_default(),
                );
            }
            return Ok(ok);
        }
        tokio::time::sleep(POLL).await;
    }
}

async fn wait_for_restore(client: &InvokeClient, id: &str) -> Result<bool, String> {
    loop {
        let answer = status(client, &[]).await?;
        let found = answer["summary"]["restores"]
            .as_array()
            .and_then(|restores| restores.iter().find(|r| r["id"].as_str() == Some(id)))
            .cloned();
        let Some(restore) = found else {
            return Err(format!(
                "the runner no longer knows {id}; it may have restarted"
            ));
        };
        match restore["state"].as_str() {
            Some("ok") => {
                println!("{}", restore["report"].as_str().unwrap_or(""));
                return Ok(true);
            }
            Some("failed") => {
                eprintln!("{}", restore["error"].as_str().unwrap_or("failed"));
                return Ok(false);
            }
            _ => tokio::time::sleep(POLL).await,
        }
    }
}

fn absolute(path: PathBuf) -> PathBuf {
    std::path::absolute(&path).unwrap_or(path)
}

async fn execute(command: StorageCommand) -> Result<bool, String> {
    let client = InvokeClient::from_environment().with_operator_credential();
    match command {
        StorageCommand::Backup {
            command: BackupCommand::Status,
        } => {
            let answer = status(&client, &[]).await?;
            println!("{}", answer["rendered"].as_str().unwrap_or(""));
            Ok(true)
        }
        StorageCommand::Backup {
            command: BackupCommand::Instances { destination },
        } => {
            let answer: Value = client
                .invoke(
                    "storage_backup_instances",
                    args(&[("destination", destination.map(Value::from))]),
                )
                .await?;
            let instances = answer["instances"].as_array().cloned().unwrap_or_default();
            if instances.is_empty() {
                println!("No backups in the destination.");
            }
            for instance in instances {
                println!(
                    "{}{}  {} db snapshot(s), newest {}  jj projects: {}",
                    instance["instanceId"].as_str().unwrap_or("?"),
                    if instance["thisRunner"].as_bool() == Some(true) {
                        " (this runner)"
                    } else {
                        ""
                    },
                    instance["dbSnapshots"].as_u64().unwrap_or(0),
                    instance["newestDbSnapshot"].as_str().unwrap_or("-"),
                    instance["jjProjects"]
                        .as_array()
                        .map(|projects| projects
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(", "))
                        .filter(|joined| !joined.is_empty())
                        .unwrap_or_else(|| "-".into()),
                );
            }
            Ok(true)
        }
        StorageCommand::Backup {
            command:
                BackupCommand::List {
                    stream,
                    project,
                    instance,
                    destination,
                },
        } => {
            let answer: Value = client
                .invoke(
                    "storage_backup_list",
                    args(&[
                        ("stream", stream.map(|s| json!(s.as_str()))),
                        ("project", project.map(Value::from)),
                        ("instance", instance.map(Value::from)),
                        ("destination", destination.map(Value::from)),
                    ]),
                )
                .await?;
            for warning in answer["warnings"].as_array().into_iter().flatten() {
                if let Some(warning) = warning.as_str() {
                    eprintln!("Warning: {warning}");
                }
            }
            let snapshots = answer["snapshots"].as_array().cloned().unwrap_or_default();
            if snapshots.is_empty() {
                println!("No committed snapshots.");
            }
            for snapshot in snapshots {
                println!(
                    "{}  {} {}  {}  {} bytes  {}",
                    snapshot["snapshotId"].as_str().unwrap_or("?"),
                    snapshot["stream"].as_str().unwrap_or("?"),
                    snapshot["subject"].as_str().unwrap_or("?"),
                    snapshot["createdAt"].as_str().unwrap_or("?"),
                    snapshot["compressedBytes"].as_u64().unwrap_or(0),
                    snapshot["detail"].as_str().unwrap_or(""),
                );
            }
            Ok(true)
        }
        StorageCommand::Backup {
            command:
                BackupCommand::Run {
                    stream,
                    project,
                    destination,
                    wait,
                },
        } => {
            let answer: Value = client
                .invoke(
                    "storage_backup_run",
                    args(&[
                        ("stream", stream.map(|s| json!(s.as_str()))),
                        ("project", project.map(Value::from)),
                        ("destination", destination.map(Value::from)),
                    ]),
                )
                .await?;
            let ids: Vec<i64> = serde_json::from_value(answer["runIds"].clone())
                .map_err(|error| format!("invalid runner response: {error}"))?;
            if !wait {
                println!(
                    "Started backup pass(es) {ids:?}; `cairn storage backup status` shows them."
                );
                return Ok(true);
            }
            wait_for_runs(&client, &ids).await
        }
        StorageCommand::Backup {
            command:
                BackupCommand::Verify {
                    snapshot,
                    stream,
                    project,
                    instance,
                    destination,
                    wait,
                },
        } => {
            let answer: Value = client
                .invoke(
                    "storage_backup_verify",
                    args(&[
                        ("snapshot", Some(Value::from(snapshot))),
                        ("stream", stream.map(|s| json!(s.as_str()))),
                        ("project", project.map(Value::from)),
                        ("instance", instance.map(Value::from)),
                        ("destination", destination.map(Value::from)),
                    ]),
                )
                .await?;
            let id = answer["id"].as_str().unwrap_or_default().to_string();
            if !wait {
                println!("Started verification {id}; `cairn storage backup status` shows it.");
                return Ok(true);
            }
            wait_for_restore(&client, &id).await
        }
        StorageCommand::Restore {
            stream,
            project,
            snapshot,
            into,
            instance,
            destination,
            quick,
            fork_instance,
            wait,
        } => {
            let answer: Value = client
                .invoke(
                    "storage_restore",
                    args(&[
                        ("stream", Some(json!(stream.as_str()))),
                        ("project", project.map(Value::from)),
                        ("snapshot", Some(Value::from(snapshot))),
                        (
                            "into",
                            Some(Value::from(absolute(into).to_string_lossy().into_owned())),
                        ),
                        ("instance", instance.map(Value::from)),
                        ("destination", destination.map(Value::from)),
                        ("quick", Some(Value::from(quick))),
                        ("forkInstance", Some(Value::from(fork_instance))),
                    ]),
                )
                .await?;
            let id = answer["id"].as_str().unwrap_or_default().to_string();
            if !wait {
                println!("Started restore {id}; `cairn storage backup status` shows it.");
                return Ok(true);
            }
            wait_for_restore(&client, &id).await
        }
    }
}

pub(crate) async fn run(command: StorageCommand) -> i32 {
    match execute(command).await {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(error) => {
            eprintln!("{error}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(clap::Parser)]
    struct Cli {
        #[command(subcommand)]
        command: StorageCommand,
    }

    fn parse(line: &[&str]) -> StorageCommand {
        Cli::try_parse_from(std::iter::once("storage").chain(line.iter().copied()))
            .unwrap()
            .command
    }

    #[test]
    fn every_verb_parses() {
        assert!(matches!(
            parse(&["backup", "instances"]),
            StorageCommand::Backup {
                command: BackupCommand::Instances { destination: None }
            }
        ));
        assert!(matches!(
            parse(&[
                "restore",
                "--stream",
                "jj",
                "--project",
                "p1",
                "--snapshot",
                "s",
                "--into",
                "/r",
                "--instance",
                "abc"
            ]),
            StorageCommand::Restore {
                instance: Some(_),
                ..
            }
        ));
        assert!(matches!(
            parse(&["backup", "status"]),
            StorageCommand::Backup {
                command: BackupCommand::Status
            }
        ));
        assert!(matches!(
            parse(&["backup", "list", "--stream", "jj", "--project", "cairn"]),
            StorageCommand::Backup {
                command: BackupCommand::List {
                    stream: Some(Stream::Jj),
                    ..
                }
            }
        ));
        assert!(matches!(
            parse(&["backup", "run", "--stream", "db", "--wait"]),
            StorageCommand::Backup {
                command: BackupCommand::Run { wait: true, .. }
            }
        ));
        assert!(matches!(
            parse(&[
                "backup",
                "verify",
                "20261211T070509Z-0a1b2c",
                "--stream",
                "db"
            ]),
            StorageCommand::Backup {
                command: BackupCommand::Verify { .. }
            }
        ));
        let restore = parse(&[
            "restore",
            "--stream",
            "db",
            "--snapshot",
            "20261211T070509Z-0a1b2c",
            "--into",
            "/tmp/r",
            "--quick",
            "--fork-instance",
            "--wait",
        ]);
        assert!(matches!(
            restore,
            StorageCommand::Restore {
                stream: Stream::Db,
                quick: true,
                fork_instance: true,
                wait: true,
                ..
            }
        ));
        assert!(Cli::try_parse_from(["storage", "restore", "--stream", "db"]).is_err());
    }
}
