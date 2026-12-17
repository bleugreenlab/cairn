use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use cairn_common::protocol::CallbackRequest;
use cairn_mcp_server::CairnMcpServer;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::cli::{
    build_cli_client, cli_callback_url, ensure_callback_reachable, print_unreachable_callback,
};

#[derive(clap::Subcommand, Clone, Debug)]
pub(crate) enum BucketCommand {
    /// List the objects in a bucket or a folder of one.
    Ls {
        /// cairn://p/PROJECT/THREAD/buckets/NAME[/FOLDER]
        uri: String,
        /// List after this path (the `next:` cursor of the page before).
        #[arg(long)]
        after: Option<String>,
        /// Print the listing as JSON ({entries, next}) instead of the table.
        #[arg(long)]
        json: bool,
    },
    /// Fetch one object to DEST, verified against its sha256 and size.
    Get {
        /// cairn://p/PROJECT/THREAD/buckets/NAME/PATH
        uri: String,
        dest: PathBuf,
    },
    /// Upload SRC to a bucket path.
    Put {
        src: PathBuf,
        /// cairn://p/PROJECT/THREAD/buckets/NAME/PATH
        uri: String,
        /// Replace an object already at the path (needs read and write there).
        #[arg(long)]
        overwrite: bool,
        #[arg(long)]
        content_type: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Descriptor {
    pub id: String,
    pub path: String,
    pub sha256: String,
    pub size: u64,
    pub kind: String,
    pub url: Option<String>,
    pub headers: Vec<(String, String)>,
}

pub(crate) fn parse_descriptor(text: &str) -> Result<Descriptor, String> {
    let value = if let Ok(value) = serde_json::from_str::<Value>(text) {
        value
    } else {
        let start = text
            .find('{')
            .ok_or_else(|| format!("no descriptor in the answer:\n{}", text.trim()))?;
        serde_json::Deserializer::from_str(text.get(start..).unwrap_or_default())
            .into_iter::<Value>()
            .next()
            .and_then(Result::ok)
            .ok_or_else(|| format!("no descriptor in the answer:\n{}", text.trim()))?
    };
    descriptor_from(&value).ok_or_else(|| format!("no descriptor in the answer:\n{}", text.trim()))
}

fn descriptor_from(value: &Value) -> Option<Descriptor> {
    let transfer = value.get("transfer")?;
    Some(Descriptor {
        id: value
            .get("downloadId")
            .or_else(|| value.get("uploadId"))?
            .as_str()?
            .to_string(),
        path: value.get("path")?.as_str()?.to_string(),
        sha256: value.get("sha256")?.as_str()?.to_string(),
        size: value.get("size")?.as_u64()?,
        kind: transfer.get("kind")?.as_str()?.to_string(),
        url: transfer
            .get("url")
            .and_then(Value::as_str)
            .map(str::to_string),
        headers: transfer
            .get("headers")
            .and_then(Value::as_object)
            .map(|headers| {
                headers
                    .iter()
                    .filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_string())))
                    .collect()
            })
            .unwrap_or_default(),
    })
}

fn hash_reader(mut reader: impl Read) -> std::io::Result<(String, u64)> {
    let mut digest = Sha256::new();
    let mut size = 0u64;
    let mut buffer = vec![0u8; 1 << 16];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
        size += read as u64;
    }
    Ok((format!("{:x}", digest.finalize()), size))
}

fn already_there(dest: &Path, descriptor: &Descriptor) -> bool {
    match File::open(dest) {
        Ok(file) => {
            file.metadata()
                .is_ok_and(|meta| meta.len() == descriptor.size)
                && hash_reader(file)
                    .is_ok_and(|(sha, size)| sha == descriptor.sha256 && size == descriptor.size)
        }
        Err(_) => false,
    }
}

// WHY: beside `dest`, so the final rename never crosses a filesystem.
fn partial_path(dest: &Path) -> PathBuf {
    let name = dest
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| "object".into());
    dest.with_file_name(format!(
        ".{name}.cairn-partial-{}",
        uuid::Uuid::new_v4().simple()
    ))
}

// WHY: sha256 and size are verified before the rename; any failure removes the
// partial file and leaves `dest` as it was.
pub(crate) fn materialize(
    descriptor: &Descriptor,
    dest: &Path,
    mut source: impl Read,
) -> Result<(), String> {
    let partial = partial_path(dest);
    let outcome = (|| {
        let mut file = File::create(&partial)
            .map_err(|error| format!("cannot write beside {}: {error}", dest.display()))?;
        let mut digest = Sha256::new();
        let mut size = 0u64;
        let mut buffer = vec![0u8; 1 << 16];
        loop {
            let read = source
                .read(&mut buffer)
                .map_err(|error| format!("the download broke off: {error}"))?;
            if read == 0 {
                break;
            }
            size += read as u64;
            if size > descriptor.size {
                return Err(format!(
                    "the download sent more than the {} bytes bound at {}",
                    descriptor.size, descriptor.path
                ));
            }
            digest.update(&buffer[..read]);
            file.write_all(&buffer[..read])
                .map_err(|error| format!("cannot write beside {}: {error}", dest.display()))?;
        }
        file.sync_all()
            .map_err(|error| format!("cannot write beside {}: {error}", dest.display()))?;
        let sha = format!("{:x}", digest.finalize());
        if size != descriptor.size || sha != descriptor.sha256 {
            return Err(format!(
                "the downloaded bytes ({size} bytes, sha256 {sha}) are not the {} bytes hashing to {} bound at {}; nothing was written",
                descriptor.size, descriptor.sha256, descriptor.path
            ));
        }
        std::fs::rename(&partial, dest)
            .map_err(|error| format!("cannot move the download to {}: {error}", dest.display()))
    })();
    if outcome.is_err() {
        let _ = std::fs::remove_file(&partial);
    }
    outcome
}

fn request(
    method: reqwest::Method,
    descriptor: &Descriptor,
) -> Result<reqwest::blocking::RequestBuilder, String> {
    let url = descriptor
        .url
        .as_deref()
        .ok_or("the descriptor names no URL to transfer through")?;
    let mut request = reqwest::blocking::Client::new().request(method, url);
    for (key, value) in &descriptor.headers {
        request = request.header(key, value);
    }
    Ok(request)
}

async fn callback(
    client: &CairnMcpServer,
    tool: &str,
    mut payload: Value,
) -> Result<String, String> {
    if tool == "write" {
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    }
    let outcome = client
        .callback(&CallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: client.cwd().to_string(),
            run_id: client.run_id().map(ToString::to_string),
            tool: tool.to_string(),
            payload,
            tool_use_id: None,
            callback_id: None,
            origin: None,
        })
        .await;
    if !outcome.transport_ok || outcome.refusal.is_some() {
        return Err(outcome.result.trim().to_string());
    }
    Ok(outcome.result)
}

async fn read(client: &CairnMcpServer, uri: &str) -> Result<String, String> {
    callback(client, "read_batch", json!({"paths": [uri]})).await
}

async fn write(
    client: &CairnMcpServer,
    target: &str,
    mode: &str,
    payload: Value,
) -> Result<Value, String> {
    let raw = callback(
        client,
        "write",
        json!({"changes": [{"target": target, "mode": mode, "payload": payload}]}),
    )
    .await?;
    write_data(&raw)
}

pub(crate) fn write_data(raw: &str) -> Result<Value, String> {
    let report: Value = serde_json::from_str(raw).map_err(|_| raw.trim().to_string())?;
    if let Some(applied) = report["applied"]
        .as_array()
        .and_then(|applied| applied.first())
    {
        return Ok(applied["data"].clone());
    }
    Err(report["failures"]
        .as_array()
        .and_then(|failures| failures.first())
        .and_then(|failure| {
            ["error", "message", "reason"]
                .iter()
                .find_map(|key| failure[*key].as_str())
        })
        .map(str::to_string)
        .unwrap_or_else(|| raw.trim().to_string()))
}

fn with_query(uri: &str, query: &str) -> String {
    let separator = if uri.contains('?') { '&' } else { '?' };
    format!("{uri}{separator}{query}")
}

async fn get(client: &CairnMcpServer, uri: &str, dest: PathBuf) -> Result<String, String> {
    let descriptor = parse_descriptor(&read(client, &with_query(uri, "transfer=get")).await?)?;
    if already_there(&dest, &descriptor) {
        return Ok(format!(
            "{} unchanged: it already holds {} ({} bytes)",
            dest.display(),
            descriptor.sha256,
            descriptor.size
        ));
    }
    let summary = format!(
        "{} <- {uri} ({} bytes, sha256 {})",
        dest.display(),
        descriptor.size,
        descriptor.sha256
    );
    tokio::task::spawn_blocking(move || {
        let response = request(reqwest::Method::GET, &descriptor)?
            .send()
            .map_err(|error| format!("the download could not start: {error}"))?;
        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().unwrap_or_default();
            return Err(format!(
                "the download was refused ({status}): {}",
                text.trim()
            ));
        }
        materialize(&descriptor, &dest, response)
    })
    .await
    .map_err(|error| error.to_string())??;
    Ok(summary)
}

async fn put(
    client: &CairnMcpServer,
    src: PathBuf,
    uri: &str,
    overwrite: bool,
    content_type: Option<String>,
) -> Result<String, String> {
    let hashed = src.clone();
    let (sha256, size) = tokio::task::spawn_blocking(move || {
        File::open(&hashed)
            .and_then(hash_reader)
            .map_err(|error| format!("cannot read {}: {error}", hashed.display()))
    })
    .await
    .map_err(|error| error.to_string())??;
    let mut upload = json!({"sha256": sha256, "size": size});
    if let Some(content_type) = content_type {
        upload["contentType"] = json!(content_type);
    }
    let mode = if overwrite { "replace" } else { "create" };
    let leased = write(client, uri, mode, json!({"upload": upload})).await?;
    let descriptor = descriptor_from(&leased)
        .ok_or_else(|| format!("the lease answered no descriptor: {leased}"))?;
    if descriptor.kind != "already_present" {
        let sent = descriptor.clone();
        tokio::task::spawn_blocking(move || {
            let file = File::open(&src)
                .map_err(|error| format!("cannot read {}: {error}", src.display()))?;
            let response = request(reqwest::Method::PUT, &sent)?
                .header("content-length", sent.size)
                .body(reqwest::blocking::Body::sized(file, sent.size))
                .send()
                .map_err(|error| format!("the upload broke off: {error}"))?;
            if response.status().is_success() {
                Ok(())
            } else {
                let status = response.status();
                Err(format!(
                    "the upload was refused ({status}): {}",
                    response.text().unwrap_or_default().trim()
                ))
            }
        })
        .await
        .map_err(|error| error.to_string())??;
    }
    let committed = write(client, uri, "patch", json!({"commit": descriptor.id})).await?;
    Ok(format!(
        "{uri}: {} bytes, sha256 {}",
        committed["size"].as_u64().unwrap_or(size),
        committed["sha256"].as_str().unwrap_or(&sha256)
    ))
}

pub(crate) async fn run(command: BucketCommand) -> i32 {
    let callback_url = cli_callback_url();
    if !ensure_callback_reachable(&callback_url).await {
        print_unreachable_callback(&callback_url);
        return 1;
    }
    let client = build_cli_client(callback_url);
    let outcome = match command {
        BucketCommand::Ls { uri, after, json } => {
            let mut target = uri;
            if let Some(after) = after {
                target = with_query(
                    &target,
                    &format!("after={}", cairn_uri::percent::encode_component(&after)),
                );
            }
            if json {
                target = with_query(&target, "format=json");
            }
            read(&client, &target).await
        }
        BucketCommand::Get { uri, dest } => get(&client, &uri, dest).await,
        BucketCommand::Put {
            src,
            uri,
            overwrite,
            content_type,
        } => put(&client, src, &uri, overwrite, content_type).await,
    };
    match outcome {
        Ok(text) => {
            println!("{}", text.trim_end());
            0
        }
        Err(error) => {
            eprintln!("cairn bucket: {error}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn descriptor(bytes: &[u8]) -> Descriptor {
        Descriptor {
            id: "d-1".into(),
            path: "a.bin".into(),
            sha256: format!("{:x}", Sha256::digest(bytes)),
            size: bytes.len() as u64,
            kind: "local".into(),
            url: Some("http://127.0.0.1:1/api/buckets/transfers/d-1".into()),
            headers: vec![("authorization".into(), "Bearer t".into())],
        }
    }

    fn entries(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_verified_download_lands_by_rename_and_a_bad_one_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.bin");
        let good = b"verified bytes";
        materialize(&descriptor(good), &dest, &good[..]).unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), good);
        assert_eq!(entries(dir.path()), ["out.bin"]);
        assert!(already_there(&dest, &descriptor(good)));

        let other = dir.path().join("other.bin");
        for wrong in [&b"verified bytez"[..], b"short", b"verified bytes and more"] {
            let error = materialize(&descriptor(good), &other, wrong).unwrap_err();
            assert!(
                error.contains("nothing was written") || error.contains("more than"),
                "{error}"
            );
        }
        assert_eq!(
            entries(dir.path()),
            ["out.bin"],
            "no partial or destination is left"
        );

        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("reset"))
            }
        }
        assert!(materialize(&descriptor(good), &other, Broken).is_err());
        assert_eq!(entries(dir.path()), ["out.bin"]);
    }

    #[test]
    fn descriptors_parse_from_a_read_or_a_write() {
        let body = json!({
            "downloadId": "d-1", "path": "a.bin", "sha256": "ab", "size": 3,
            "expiresAt": 1, "transfer": {"kind": "local", "method": "GET", "url": "http://x", "headers": {"authorization": "Bearer t"}}
        });
        let wrapped = format!(
            "=== cairn://p/p/t/buckets/b/a.bin ===\n{}\n\n## affordances\n",
            serde_json::to_string_pretty(&body).unwrap()
        );
        let parsed = parse_descriptor(&wrapped).unwrap();
        assert_eq!(parsed.id, "d-1");
        assert_eq!(
            parsed.headers,
            [("authorization".to_string(), "Bearer t".to_string())]
        );
        assert!(parse_descriptor("Denied: read bucket requires operator approval").is_err());
        let report = json!({"applied": [{"data": {"uploadId": "u-1", "path": "p", "sha256": "ab", "size": 1, "transfer": {"kind": "already_present"}}}]});
        let data = write_data(&report.to_string()).unwrap();
        assert_eq!(descriptor_from(&data).unwrap().kind, "already_present");
        let failed = json!({"applied": [], "failures": [{"error": "path exists"}]});
        assert_eq!(write_data(&failed.to_string()).unwrap_err(), "path exists");
    }
}
