use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use cairn_common::protocol::{CallbackRequest, REDEEM_TRANSFER_TICKET_TOOL};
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

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Descriptor {
    pub id: String,
    pub path: String,
    pub sha256: String,
    pub size: u64,
    pub kind: String,
    pub url: Option<String>,
    pub headers: Vec<(String, String)>,
    pub ticket: Option<String>,
}

impl std::fmt::Debug for Descriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Descriptor")
            .field("kind", &self.kind)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

pub(crate) fn parse_descriptor(text: &str) -> Result<Descriptor, String> {
    let descriptor = match serde_json::from_str::<Value>(text) {
        Ok(value) => descriptor_from(&value).or_else(|| {
            let inner = value.get("text")?.as_str()?;
            embedded_descriptor(inner)
        }),
        Err(_) => embedded_descriptor(text),
    };
    descriptor.ok_or_else(|| format!("no descriptor in the answer:\n{}", text.trim()))
}

fn embedded_descriptor(text: &str) -> Option<Descriptor> {
    let start = text.find('{')?;
    let value = serde_json::Deserializer::from_str(text.get(start..)?)
        .into_iter::<Value>()
        .next()?
        .ok()?;
    descriptor_from(&value)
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
        ticket: transfer
            .get("ticket")
            .and_then(Value::as_str)
            .map(str::to_string),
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
    let client = reqwest::blocking::Client::builder()
        .timeout(None)
        .connect_timeout(std::time::Duration::from_secs(30))
        .tcp_keepalive(std::time::Duration::from_secs(30))
        .build()
        .map_err(transport_error)?;
    let mut request = client.request(method, url);
    for (key, value) in &descriptor.headers {
        request = request.header(key, value);
    }
    Ok(request)
}

fn transport_error(error: reqwest::Error) -> String {
    error.without_url().to_string()
}

struct Body(reqwest::blocking::Response);

impl Read for Body {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buffer).map_err(|error| {
            let kind = error.kind();
            match error
                .into_inner()
                .map(|inner| inner.downcast::<reqwest::Error>())
            {
                Some(Ok(error)) => std::io::Error::new(kind, transport_error(*error)),
                _ => std::io::Error::from(kind),
            }
        })
    }
}

fn s3_code(body: &str) -> Option<&str> {
    let (_, rest) = body.split_once("<Code>")?;
    let (code, _) = rest.split_once("</Code>")?;
    (!code.is_empty() && code.len() <= 64 && code.bytes().all(|b| b.is_ascii_alphanumeric()))
        .then_some(code)
}

// WHY: an S3 error body can carry the request's AWSAccessKeyId and
// StringToSign, so a presigned transfer's refusal keeps only the status and the
// error code; a local transfer's body is the orchestrator's own text.
fn refusal(verb: &str, descriptor: &Descriptor, response: reqwest::blocking::Response) -> String {
    let status = response.status();
    let body = response.text().unwrap_or_default();
    if descriptor.kind == "local" {
        return format!("the {verb} was refused ({status}): {}", body.trim());
    }
    match s3_code(&body) {
        Some(code) => format!("the {verb} was refused ({status}, {code})"),
        None => format!("the {verb} was refused ({status})"),
    }
}

async fn redeem(
    client: &CairnMcpServer,
    descriptor: &mut Descriptor,
    method: &str,
) -> Result<(), String> {
    if descriptor.kind != "presigned" {
        return Ok(());
    }
    let ticket = descriptor
        .ticket
        .clone()
        .ok_or("the presigned descriptor carries no transfer ticket")?;
    let answer = callback(
        client,
        REDEEM_TRANSFER_TICKET_TOOL,
        json!({"ticket": ticket, "grantId": descriptor.id, "method": method}),
    )
    .await
    .map_err(|refusal| format!("the transfer ticket was refused: {refusal}"))?;
    let url = serde_json::from_str::<Value>(&answer)
        .ok()
        .and_then(|value| value.get("url")?.as_str().map(str::to_string))
        .ok_or("the transfer ticket was redeemed for no URL")?;
    descriptor.url = Some(url);
    Ok(())
}

async fn callback(
    client: &CairnMcpServer,
    tool: &str,
    mut payload: Value,
) -> Result<String, String> {
    if tool == "write" || tool == REDEEM_TRANSFER_TICKET_TOOL {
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
    let mut descriptor = parse_descriptor(&read(client, &with_query(uri, "transfer=get")).await?)?;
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
    redeem(client, &mut descriptor, "GET").await?;
    tokio::task::spawn_blocking(move || {
        let response = request(reqwest::Method::GET, &descriptor)?
            .send()
            .map_err(|error| format!("the download could not start: {}", transport_error(error)))?;
        if !response.status().is_success() {
            return Err(refusal("download", &descriptor, response));
        }
        materialize(&descriptor, &dest, Body(response))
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
    let mut descriptor = descriptor_from(&leased).ok_or_else(|| {
        format!(
            "the lease answered no descriptor (upload {})",
            leased["uploadId"].as_str().unwrap_or("-")
        )
    })?;
    if descriptor.kind != "already_present" {
        redeem(client, &mut descriptor, "PUT").await?;
        let sent = descriptor.clone();
        tokio::task::spawn_blocking(move || {
            let file = File::open(&src)
                .map_err(|error| format!("cannot read {}: {error}", src.display()))?;
            let response = request(reqwest::Method::PUT, &sent)?
                .header("content-length", sent.size)
                .body(reqwest::blocking::Body::sized(file, sent.size))
                .send()
                .map_err(|error| format!("the upload broke off: {}", transport_error(error)))?;
            if response.status().is_success() {
                Ok(())
            } else {
                Err(refusal("upload", &sent, response))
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
            ticket: None,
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

    const SIGNATURE: &str = "9d2c4e6f8a0b1c3d5e7f9a1b3c5d7e9f0a2b4c6d8e0f1a3b5c7d9e1f2a4b6c8d";
    const ACCESS_KEY: &str = "AKIDCLITRANSFERTEST";

    struct Scripted {
        answer: Box<dyn Fn(&CallbackRequest) -> String + Send + Sync>,
        seen: std::sync::Mutex<Vec<CallbackRequest>>,
    }

    impl cairn_mcp_server::CallbackSink for Scripted {
        fn call<'a>(
            &'a self,
            request: &'a CallbackRequest,
        ) -> cairn_mcp_server::BoxFuture<'a, cairn_mcp_server::CallbackOutcome> {
            self.seen.lock().unwrap().push(request.clone());
            let result = (self.answer)(request);
            Box::pin(async move {
                cairn_mcp_server::CallbackOutcome {
                    result,
                    transport_ok: true,
                    ..Default::default()
                }
            })
        }

        fn describe(&self) -> &str {
            "scripted"
        }
    }

    fn presigned_url(port: u16) -> String {
        format!(
            "http://127.0.0.1:{port}/cairn/staging/u-1?X-Amz-Credential={ACCESS_KEY}%2F20261217%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature={SIGNATURE}"
        )
    }

    fn client(port: u16, bytes: &'static [u8]) -> (CairnMcpServer, std::sync::Arc<Scripted>) {
        let sha = format!("{:x}", Sha256::digest(bytes));
        let size = bytes.len();
        let sink = std::sync::Arc::new(Scripted {
            answer: Box::new(move |request| match request.tool.as_str() {
                "read_batch" => json!({
                    "downloadId": "d-1", "path": "a.bin", "sha256": sha, "size": size,
                    "transfer": {"kind": "presigned", "method": "GET", "ticket": "ticket-get"}
                })
                .to_string(),
                "write" if request.payload.to_string().contains("\"commit\"") => {
                    json!({"applied": [{"data": {"size": size, "sha256": sha}}]}).to_string()
                }
                "write" => json!({"applied": [{"data": {
                    "uploadId": "u-1", "path": "a.bin", "sha256": sha, "size": size,
                    "transfer": {"kind": "presigned", "method": "PUT", "ticket": "ticket-put"}
                }}]})
                .to_string(),
                _ => json!({"method": request.payload["method"], "url": presigned_url(port)})
                    .to_string(),
            }),
            seen: Default::default(),
        });
        let server = CairnMcpServer::new(
            sink.clone(),
            cairn_mcp_server::Caller::Fixed {
                run_id: Some("run-1".into()),
                cwd: String::new(),
            },
        );
        (server, sink)
    }

    fn stub(
        status: &'static str,
        body: Vec<u8>,
    ) -> (u16, std::sync::mpsc::Receiver<(String, Vec<u8>)>) {
        use std::io::BufRead;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (sent, received) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let mut length = 0;
                loop {
                    let mut header = String::new();
                    if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                }
                let mut uploaded = vec![0; length];
                reader.read_exact(&mut uploaded).unwrap();
                let _ = sent.send((line.trim().to_string(), uploaded));
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                )
                .unwrap();
                stream.write_all(&body).unwrap();
            }
        });
        (port, received)
    }

    fn redemptions(sink: &Scripted) -> Vec<Value> {
        sink.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.tool == REDEEM_TRANSFER_TICKET_TOOL)
            .map(|request| request.payload.clone())
            .collect()
    }

    #[tokio::test]
    async fn streaming_transfers_can_outlast_thirty_seconds() {
        use crate::http_sink::tests::read_loopback_request;
        use std::time::{Duration, Instant};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        const BYTES: &[u8] = b"12345678";
        const PACE: Duration = Duration::from_secs(4);

        struct PacedUpload(usize);
        impl Read for PacedUpload {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                if buffer.is_empty() || self.0 == BYTES.len() {
                    return Ok(0);
                }
                std::thread::sleep(PACE);
                buffer[0] = BYTES[self.0];
                self.0 += 1;
                Ok(1)
            }
        }

        async fn transfer(method: reqwest::Method) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut descriptor = descriptor(BYTES);
            descriptor.url = Some(format!("http://{}", listener.local_addr().unwrap()));
            let put = method == reqwest::Method::PUT;
            let client = tokio::task::spawn_blocking(move || {
                let started = Instant::now();
                let mut req = request(method, &descriptor)?;
                if put {
                    req = req.body(reqwest::blocking::Body::sized(
                        PacedUpload(0),
                        descriptor.size,
                    ));
                }
                let response = req.send().map_err(transport_error)?;
                assert!(response.status().is_success());
                let mut bytes = Vec::new();
                Body(response).read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes, if put { &[] } else { BYTES });
                assert!(started.elapsed() > Duration::from_secs(30));
                Ok::<(), String>(())
            });
            let fixture = tokio::time::timeout(Duration::from_secs(55), async move {
                let (stream, _) = listener.accept().await.unwrap();
                let (mut stream, head, uploaded) = read_loopback_request(stream).await;
                assert!(head.starts_with(if put { "PUT " } else { "GET " }));
                assert_eq!(uploaded, if put { BYTES } else { &[] });
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                            if put { 0 } else { BYTES.len() }
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                if !put {
                    for byte in BYTES {
                        tokio::time::sleep(PACE).await;
                        stream.write_all(&[*byte]).await.unwrap();
                    }
                }
            });
            let (result, served) = tokio::join!(client, fixture);
            result.unwrap().unwrap();
            served.expect("loopback fixture watchdog expired");
        }

        tokio::join!(
            transfer(reqwest::Method::PUT),
            transfer(reqwest::Method::GET)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_presigned_transfer_redeems_its_ticket_then_moves_the_bytes() {
        let bytes: &'static [u8] = b"presigned bytes";
        let (port, requests) = stub("200 OK", bytes.to_vec());
        let (server, sink) = client(port, bytes);
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.bin");
        std::fs::write(&src, bytes).unwrap();

        put(&server, src, "cairn://p/p/t/buckets/b/a.bin", false, None)
            .await
            .unwrap();
        let (line, uploaded) = requests.recv().unwrap();
        assert!(line.starts_with("PUT /cairn/staging/u-1?"), "{line}");
        assert_eq!(uploaded, bytes);

        let dest = dir.path().join("dest.bin");
        get(&server, "cairn://p/p/t/buckets/b/a.bin", dest.clone())
            .await
            .unwrap();
        assert!(requests.recv().unwrap().0.starts_with("GET "));
        assert_eq!(std::fs::read(&dest).unwrap(), bytes);

        let redeemed = redemptions(&sink);
        assert_eq!(redeemed.len(), 2);
        for (payload, (ticket, grant, method)) in redeemed
            .iter()
            .zip([("ticket-put", "u-1", "PUT"), ("ticket-get", "d-1", "GET")])
        {
            assert_eq!(payload["ticket"], ticket);
            assert_eq!(payload["grantId"], grant);
            assert_eq!(payload["method"], method);
            assert_eq!(payload[cairn_common::protocol::CALLBACK_ORIGIN_KEY], "cli");
        }

        get(&server, "cairn://p/p/t/buckets/b/a.bin", dest)
            .await
            .unwrap();
        assert_eq!(
            redemptions(&sink).len(),
            2,
            "a present file spends no ticket"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_presigned_transfer_names_neither_its_url_nor_its_credentials() {
        let s3_error = format!(
            "<Error><Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>{ACCESS_KEY}</AWSAccessKeyId>\
             <StringToSign>AWS4-HMAC-SHA256\n20261217T220000Z</StringToSign>\
             <SignatureProvided>{SIGNATURE}</SignatureProvided></Error>"
        );
        let (forbidden, _requests) = stub("403 Forbidden", s3_error.into_bytes());
        let closed = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.bin");
        std::fs::write(&src, b"bytes").unwrap();
        for port in [forbidden, closed] {
            let (server, _sink) = client(port, b"bytes");
            let errors = [
                put(
                    &server,
                    src.clone(),
                    "cairn://p/p/t/buckets/b/a.bin",
                    false,
                    None,
                )
                .await
                .unwrap_err(),
                get(
                    &server,
                    "cairn://p/p/t/buckets/b/a.bin",
                    dir.path().join("out"),
                )
                .await
                .unwrap_err(),
            ];
            for error in errors {
                for leak in [SIGNATURE, ACCESS_KEY, "StringToSign", "X-Amz", "127.0.0.1"] {
                    assert!(!error.contains(leak), "{leak} in {error}");
                }
                if port == forbidden {
                    assert!(error.contains("403"), "{error}");
                    assert!(error.contains("SignatureDoesNotMatch"), "{error}");
                }
            }
        }

        let mut shown = descriptor(b"x");
        shown.url = Some(presigned_url(1));
        let printed = format!("{shown:?}");
        for leak in [SIGNATURE, "Bearer", "http"] {
            assert!(!printed.contains(leak), "{printed}");
        }
    }

    #[test]
    fn download_descriptors_parse_from_read_callback_envelopes() {
        for (transfer, kind, ticket, url) in [
            (
                json!({"kind": "presigned", "ticket": "test-ticket"}),
                "presigned",
                Some("test-ticket"),
                None,
            ),
            (
                json!({"kind": "local", "method": "GET", "url": "http://x"}),
                "local",
                None,
                Some("http://x"),
            ),
        ] {
            let body = json!({
                "downloadId": "d-1", "path": "a.bin", "sha256": "ab", "size": 3,
                "expiresAt": 1, "transfer": transfer
            });
            let uri = "cairn://p/p/t/buckets/b/a.bin?transfer=get";
            let rendered = format!(
                "=== {uri} ===\n{}\n\n## Bucket path\n",
                serde_json::to_string_pretty(&body).unwrap()
            );
            let envelope = json!({
                "text": rendered,
                "images": [],
                "segments": [],
                "affordances": []
            });
            let parsed = parse_descriptor(&envelope.to_string()).unwrap();
            assert_eq!(
                parsed,
                Descriptor {
                    id: "d-1".into(),
                    path: "a.bin".into(),
                    sha256: "ab".into(),
                    size: 3,
                    kind: kind.into(),
                    url: url.map(str::to_owned),
                    headers: vec![],
                    ticket: ticket.map(str::to_owned),
                }
            );
        }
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
