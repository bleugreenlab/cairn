use std::io::Read;
use std::sync::Arc;

use cairn_gui_client::{
    create_key, host_report, verify_dir, Bootstrap, DeviceStore, GuiClient, HostKeys,
    ManifestReply, TailnetTcp,
};
use serde_json::json;

use super::{EnrollArgs, ManifestArgs};

const MAX_GRANT_BYTES: u64 = 4096;

fn read_grant() -> Result<String, String> {
    let mut grant = String::new();
    std::io::stdin()
        .take(MAX_GRANT_BYTES)
        .read_to_string(&mut grant)
        .map_err(|error| format!("could not read the enrollment grant from stdin: {error}"))?;
    let grant = grant.trim().to_owned();
    if grant.is_empty() {
        return Err("the enrollment grant is read from stdin and none was given".into());
    }
    Ok(grant)
}

async fn enroll(args: EnrollArgs) -> Result<String, String> {
    let host = tokio::task::spawn_blocking(host_report)
        .await
        .map_err(|error| error.to_string())??;
    if let Some(found) = host.executor.describe() {
        return Err(format!(
            "this machine cannot be a remote GUI device because {found}"
        ));
    }
    let (Some(bootstrap_path), Some(state), Some(bundle)) =
        (args.bootstrap, args.state, args.bundle)
    else {
        return serde_json::to_string(&host).map_err(|error| error.to_string());
    };
    let grant = read_grant()?;
    let bootstrap = Bootstrap::load(&bootstrap_path)
        .map_err(|error| format!("bootstrap {}: {error}", bootstrap_path.display()))?;
    verify_dir(&bundle, Some(&bootstrap.bundle)).map_err(|error| error.to_string())?;
    let (key, material) = create_key(bootstrap.key_backing).map_err(|error| error.to_string())?;
    let client = GuiClient::enroll(
        Arc::new(TailnetTcp),
        bootstrap.runner(),
        key,
        material,
        DeviceStore::new(&state),
        &grant,
        &host,
    )
    .await
    .map_err(|error| error.to_string())?;
    match client
        .manifest(None)
        .await
        .map_err(|error| error.to_string())?
    {
        ManifestReply::Fresh(manifest) if manifest.bundle == bootstrap.bundle => {}
        ManifestReply::Fresh(manifest) => {
            return Err(format!(
                "the runner serves bundle {}, not the staged bundle {}",
                manifest.bundle, bootstrap.bundle
            ))
        }
        ManifestReply::NotModified => {
            return Err("the runner answered the manifest request without a manifest".into())
        }
    }
    Ok(json!({ "enrollmentId": client.info().await.enrollment_id }).to_string())
}

pub(super) async fn run_enroll(args: EnrollArgs) -> i32 {
    match enroll(args).await {
        Ok(reply) => {
            println!("{reply}");
            0
        }
        Err(error) => {
            eprintln!("cairn gui enroll: {error}");
            1
        }
    }
}

async fn manifest(args: ManifestArgs) -> Result<String, String> {
    let bootstrap = Bootstrap::load(&args.bootstrap)
        .map_err(|error| format!("bootstrap {}: {error}", args.bootstrap.display()))?;
    let client = GuiClient::open(
        Arc::new(TailnetTcp),
        bootstrap.runner(),
        DeviceStore::new(&args.state),
        &HostKeys,
    )
    .await
    .map_err(|error| error.to_string())?;
    match client
        .manifest(None)
        .await
        .map_err(|error| error.to_string())?
    {
        ManifestReply::Fresh(manifest) => {
            serde_json::to_string(&manifest).map_err(|error| error.to_string())
        }
        ManifestReply::NotModified => {
            Err("the runner answered the manifest request without a manifest".into())
        }
    }
}

pub(super) async fn run_manifest(args: ManifestArgs) -> i32 {
    match manifest(args).await {
        Ok(json) => {
            println!("{json}");
            0
        }
        Err(error) => {
            eprintln!("cairn gui manifest: {error}");
            1
        }
    }
}
