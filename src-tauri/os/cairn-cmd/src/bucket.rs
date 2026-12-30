use std::fs::File;
use std::io::{Read, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use cairn_common::protocol::{
    BucketCompletedPart, BucketMultipartGeometry, CallbackRequest, BUCKET_MULTIPART_CAPABILITY,
    BUCKET_SINGLE_PUT_MAX, REDEEM_TRANSFER_TICKET_TOOL,
};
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
        /// cairn://p/PROJECT/t/THREAD/buckets/NAME[/FOLDER]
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
        /// cairn://p/PROJECT/t/THREAD/buckets/NAME/PATH
        uri: String,
        dest: PathBuf,
    },
    /// Finish an interrupted multipart commit from the same live run using its resume file.
    Resume { handle: PathBuf },
    /// Upload SRC to a bucket path.
    Put {
        src: PathBuf,
        /// cairn://p/PROJECT/t/THREAD/buckets/NAME/PATH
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
    pub executor_ticket: Option<String>,
    pub executor_stream: bool,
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
        executor_ticket: transfer
            .get("executorTicket")
            .and_then(Value::as_str)
            .map(str::to_string),
        executor_stream: transfer["executorStream"].as_bool().unwrap_or(false),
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

fn materialize_projection(
    descriptor: &Descriptor,
    projection: &Path,
    dest: &Path,
) -> Result<(), String> {
    let partial = partial_path(dest);
    let outcome = (|| {
        if cairn_common::cow::clone_file(projection, &partial).is_err() {
            let file = File::open(projection).map_err(|error| error.to_string())?;
            return materialize(descriptor, dest, file);
        }
        if !already_there(&partial, descriptor) {
            return Err("the executor's download projection did not match its descriptor".into());
        }
        std::fs::rename(&partial, dest)
            .map_err(|error| format!("cannot move the download to {}: {error}", dest.display()))
    })();
    if outcome.is_err() {
        let _ = std::fs::remove_file(&partial);
    }
    outcome
}

// WHY: reqwest's blocking client gives up after 30 seconds unless its timeout is lifted.
const STREAM_TIMEOUT: Option<Duration> = None;

fn streaming_client(
    builder: reqwest::blocking::ClientBuilder,
) -> Result<reqwest::blocking::Client, String> {
    builder
        .timeout(STREAM_TIMEOUT)
        .connect_timeout(Duration::from_secs(30))
        .tcp_keepalive(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(transport_error)
}

fn request(
    method: reqwest::Method,
    descriptor: &Descriptor,
) -> Result<reqwest::blocking::RequestBuilder, String> {
    let client = streaming_client(reqwest::blocking::Client::builder())?;
    request_through(&client, method, descriptor)
}

fn request_through(
    client: &reqwest::blocking::Client,
    method: reqwest::Method,
    descriptor: &Descriptor,
) -> Result<reqwest::blocking::RequestBuilder, String> {
    let url = descriptor
        .url
        .as_deref()
        .ok_or("the descriptor names no URL to transfer through")?;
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

fn executor_request(
    method: reqwest::Method,
    descriptor: &Descriptor,
) -> Result<reqwest::RequestBuilder, String> {
    let ticket = descriptor
        .executor_ticket
        .as_deref()
        .ok_or("missing executor bucket ticket")?;
    let origin = crate::cli::cli_callback_url();
    let mut url = reqwest::Url::parse(&origin).map_err(|_| "invalid local executor relay URL")?;
    if url.scheme() != "http"
        || !url
            .host_str()
            .is_some_and(|host| host == "127.0.0.1" || host == "localhost")
    {
        return Err("bucket tickets may only be presented to the local executor relay".into());
    }
    url.set_path("/api/buckets");
    url.set_query(None);
    url.path_segments_mut()
        .map_err(|_| "invalid local executor relay URL")?
        .push(&descriptor.id);
    let builder = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none());
    #[cfg(unix)]
    let builder = builder.unix_socket(
        crate::http_sink::callback_socket().ok_or("the executor callback socket is unavailable")?,
    );
    let request = builder
        .build()
        .map_err(transport_error)?
        .request(method, url)
        .header("X-Cairn-Bucket-Ticket", ticket);
    #[cfg(not(unix))]
    let request = {
        let credential = std::env::var(cairn_common::auth::CALLBACK_CREDENTIAL_ENV)
            .map_err(|_| "the executor callback credential is unavailable")?;
        request.bearer_auth(credential)
    };
    Ok(request)
}

const REFUSAL_BODY_MAX: usize = 512;
const REFUSAL_BODY_TIMEOUT: Duration = Duration::from_secs(5);

async fn executor_refusal(verb: &str, mut response: reqwest::Response) -> String {
    let refused = format!("the executor refused the {verb} ({})", response.status());
    let mut body = Vec::new();
    let read = tokio::time::timeout(REFUSAL_BODY_TIMEOUT, async {
        while body.len() <= REFUSAL_BODY_MAX {
            let Some(chunk) = response.chunk().await? else {
                break;
            };
            let room = REFUSAL_BODY_MAX + 1 - body.len();
            body.extend_from_slice(&chunk[..chunk.len().min(room)]);
        }
        Ok::<_, reqwest::Error>(())
    })
    .await;
    if !matches!(read, Ok(Ok(()))) {
        return refused;
    }
    let truncated = body.len() > REFUSAL_BODY_MAX;
    body.truncate(REFUSAL_BODY_MAX);
    let text = String::from_utf8_lossy(&body).replace(char::is_control, " ");
    match text.trim() {
        "" => refused,
        detail if truncated => {
            let detail = detail.trim_end_matches(char::REPLACEMENT_CHARACTER);
            format!("{refused}: {detail}…")
        }
        detail => format!("{refused}: {detail}"),
    }
}

async fn download_from_executor(descriptor: Descriptor, dest: PathBuf) -> Result<(), String> {
    use tokio::io::AsyncWriteExt as _;

    let mut response = executor_request(reqwest::Method::GET, &descriptor)?
        .send()
        .await
        .map_err(transport_error)?;
    if !response.status().is_success() {
        return Err(executor_refusal("download", response).await);
    }
    if response.status() == reqwest::StatusCode::CREATED {
        let projection: PathBuf = response.json().await.map_err(transport_error)?;
        return tokio::task::spawn_blocking(move || {
            materialize_projection(&descriptor, &projection, &dest)
        })
        .await
        .map_err(|error| error.to_string())?;
    }
    let partial = partial_path(&dest);
    let outcome = async {
        let mut file = tokio::fs::File::create_new(&partial)
            .await
            .map_err(|error| error.to_string())?;
        let mut size = 0u64;
        let mut hash = Sha256::new();
        while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
            size = size.saturating_add(chunk.len() as u64);
            if size > descriptor.size {
                return Err("the executor sent more bytes than the descriptor".into());
            }
            hash.update(&chunk);
            file.write_all(&chunk)
                .await
                .map_err(|error| error.to_string())?;
        }
        if size != descriptor.size || format!("{:x}", hash.finalize()) != descriptor.sha256 {
            return Err("the executor sent bytes that did not match the descriptor".into());
        }
        file.sync_all().await.map_err(|error| error.to_string())?;
        drop(file);
        tokio::fs::rename(&partial, &dest)
            .await
            .map_err(|error| error.to_string())
    }
    .await;
    if outcome.is_err() {
        let _ = tokio::fs::remove_file(&partial).await;
    }
    outcome
}

async fn upload_through_executor(descriptor: &Descriptor, src: &Path) -> Result<(), String> {
    use tokio::io::AsyncReadExt as _;

    let file = tokio::fs::File::open(src)
        .await
        .map_err(|error| error.to_string())?;
    let stream = futures::stream::try_unfold(file, |mut file| async move {
        let mut bytes = vec![0; 64 * 1024];
        let count = file.read(&mut bytes).await?;
        bytes.truncate(count);
        Ok::<_, std::io::Error>((count != 0).then_some((bytes, file)))
    });
    let response = executor_request(reqwest::Method::PUT, descriptor)?
        .header("content-length", descriptor.size)
        .body(reqwest::Body::wrap_stream(stream))
        .send()
        .await
        .map_err(transport_error)?;
    if !response.status().is_success() {
        return Err(executor_refusal("upload", response).await);
    }
    Ok(())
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
    if descriptor.executor_ticket.is_some() {
        download_from_executor(descriptor, dest).await?;
        return Ok(summary);
    }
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

enum PartPutError {
    Retry,
    Unreachable,
    Failed(&'static str),
}

enum UploadFailure {
    Unreachable,
    Refused(String),
}

impl From<String> for UploadFailure {
    fn from(message: String) -> Self {
        Self::Refused(message)
    }
}

impl From<&str> for UploadFailure {
    fn from(message: &str) -> Self {
        Self::Refused(message.to_string())
    }
}

impl UploadFailure {
    fn diagnostic(self) -> String {
        match self {
            Self::Unreachable => "the executor cannot reach the presigned upload source".into(),
            Self::Refused(message) => message,
        }
    }
}

async fn put_part(
    src: &Path,
    url: &str,
    start: u64,
    length: u64,
    idle: Duration,
) -> Result<String, PartPutError> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};

    let mut file = tokio::fs::File::open(src)
        .await
        .map_err(|_| PartPutError::Failed("cannot open upload source"))?;
    file.seek(SeekFrom::Start(start))
        .await
        .map_err(|_| PartPutError::Failed("cannot seek upload source"))?;
    let (progress, mut observed) = tokio::sync::watch::channel(());
    let body = futures::stream::unfold(
        (file.take(length), Some(progress)),
        |(mut file, progress)| async move {
            let progress = progress?;
            let mut chunk = vec![0; 64 * 1024];
            match file.read(&mut chunk).await {
                Ok(0) if file.limit() == 0 => None,
                Ok(0) => Some((
                    Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)),
                    (file, None),
                )),
                Ok(n) => {
                    chunk.truncate(n);
                    progress.send_replace(());
                    Some((Ok(chunk), (file, Some(progress))))
                }
                Err(error) => Some((Err(error), (file, None))),
            }
        },
    );
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .tcp_keepalive(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| PartPutError::Failed("could not build upload client"))?;
    let send = client
        .put(url)
        .header(reqwest::header::CONTENT_LENGTH, length)
        .body(reqwest::Body::wrap_stream(body))
        .send();
    tokio::pin!(send);
    let mut body_open = true;
    let mut response = loop {
        tokio::select! {
            response = &mut send => break response.map_err(|error| {
                if error.is_builder() {
                    PartPutError::Failed("invalid upload part grant")
                } else if error.is_body() {
                    PartPutError::Failed("could not read the upload part")
                } else if error.is_connect() {
                    PartPutError::Unreachable
                } else {
                    PartPutError::Retry
                }
            })?,
            changed = observed.changed(), if body_open => body_open = changed.is_ok(),
            () = tokio::time::sleep(idle) => return Err(PartPutError::Retry),
        }
    };
    let status = response.status();
    if status.is_success() {
        return response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|etag| etag.to_str().ok())
            .filter(|etag| !etag.is_empty() && etag.len() <= 1024)
            .map(str::to_owned)
            .ok_or(PartPutError::Failed("S3 did not return a part ETag"));
    }
    if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
        return Err(PartPutError::Retry);
    }
    if matches!(status.as_u16(), 400 | 403) {
        let mut body = Vec::new();
        while body.len() < 8192 {
            let Ok(Ok(Some(chunk))) = tokio::time::timeout(idle, response.chunk()).await else {
                break;
            };
            body.extend_from_slice(&chunk[..chunk.len().min(8192 - body.len())]);
        }
        if matches!(
            std::str::from_utf8(&body).ok().and_then(s3_code),
            Some("ExpiredToken" | "RequestExpired")
        ) {
            return Err(PartPutError::Retry);
        }
    }
    Err(PartPutError::Failed("S3 refused the upload part"))
}

async fn upload_parts(
    client: &CairnMcpServer,
    src: &Path,
    descriptor: &Descriptor,
    geometry: BucketMultipartGeometry,
) -> Result<Vec<BucketCompletedPart>, UploadFailure> {
    if descriptor.url.is_some()
        || !descriptor.headers.is_empty()
        || !(5 * 1024 * 1024..=BUCKET_SINGLE_PUT_MAX).contains(&geometry.part_size)
        || !(1..=10_000).contains(&geometry.part_count)
        || !(1..=5 * 1024 * 1024 * 1024 * 1024).contains(&descriptor.size)
        || descriptor.size.div_ceil(geometry.part_size) != u64::from(geometry.part_count)
    {
        return Err("invalid multipart descriptor".into());
    }
    let mut ticket = descriptor
        .ticket
        .clone()
        .ok_or("multipart descriptor has no ticket")?;
    let mut manifest = Vec::with_capacity(geometry.part_count as usize);
    for number in 1..=geometry.part_count {
        let start = u64::from(number - 1) * geometry.part_size;
        let length = (descriptor.size - start).min(geometry.part_size);
        for attempt in 1..=4 {
            let answer = callback(client, REDEEM_TRANSFER_TICKET_TOOL, json!({
                "ticket": ticket, "grantId": descriptor.id, "method": "PUT", "partNumber": number,
            })).await.map_err(|_| format!("could not redeem the grant for upload part {number}"))?;
            let grant: Value =
                serde_json::from_str(&answer).map_err(|_| "invalid upload part grant")?;
            ticket = grant["nextTicket"]
                .as_str()
                .ok_or("upload part grant has no successor")?
                .to_string();
            if grant["status"] == "retry" {
                if attempt == 4 {
                    return Err(format!("upload part {number} exhausted its grant retries").into());
                }
                tokio::time::sleep(Duration::from_millis(250 << (attempt - 1))).await;
                continue;
            }
            let url = grant["url"]
                .as_str()
                .ok_or("upload part grant has no URL")?
                .to_string();
            let result = put_part(src, &url, start, length, Duration::from_secs(120)).await;
            match result {
                Ok(etag) => {
                    manifest.push(BucketCompletedPart {
                        part_number: number,
                        etag,
                    });
                    break;
                }
                Err(PartPutError::Unreachable) if descriptor.executor_stream => {
                    return Err(UploadFailure::Unreachable);
                }
                Err(PartPutError::Retry | PartPutError::Unreachable) if attempt < 4 => {
                    tokio::time::sleep(Duration::from_millis(250 << (attempt - 1))).await;
                }
                Err(PartPutError::Retry | PartPutError::Unreachable) => {
                    return Err(format!("upload part {number} exhausted its retries").into());
                }
                Err(PartPutError::Failed(error)) => {
                    return Err(format!("upload part {number}: {error}").into());
                }
            }
        }
    }
    Ok(manifest)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CommitResume {
    uri: String,
    upload_id: String,
    parts: Vec<BucketCompletedPart>,
}

fn save_commit_resume(directory: &Path, resume: &CommitResume) -> Result<PathBuf, String> {
    let handle = directory.join(format!("cairn-bucket-{}.json", uuid::Uuid::new_v4()));
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .open(&handle)
        .map_err(|_| "could not create the multipart commit resume file")?;
    serde_json::to_writer(&mut file, resume)
        .map_err(|_| "could not write the multipart commit resume file")?;
    file.sync_all()
        .map_err(|_| "could not save the multipart commit resume file")?;
    Ok(handle)
}

async fn resume_commit(client: &CairnMcpServer, handle: PathBuf) -> Result<String, String> {
    let resume: CommitResume = {
        let file =
            File::open(&handle).map_err(|_| "could not open the multipart commit resume file")?;
        serde_json::from_reader(file.take(16 * 1024 * 1024))
            .map_err(|_| "invalid multipart commit resume file")?
    };
    let result = commit_with_retry(client, &resume, Some(&handle), Duration::from_secs(1)).await;
    if result.is_ok() {
        let _ = std::fs::remove_file(handle);
    }
    result
}

async fn commit_with_retry(
    client: &CairnMcpServer,
    resume: &CommitResume,
    handle: Option<&Path>,
    initial_backoff: Duration,
) -> Result<String, String> {
    if resume.parts.is_empty() || resume.parts.len() > 10_000 {
        return Err("invalid multipart commit resume manifest".into());
    }
    let payload = json!({"commit": resume.upload_id, "parts": resume.parts});
    let stop = tokio::time::Instant::now() + Duration::from_secs(24 * 60 * 60);
    let mut consecutive_lost = 0;
    let mut backoff = initial_backoff;
    loop {
        let answer = callback(
            client,
            "write",
            json!({
                "changes": [{"target": resume.uri, "mode": "patch", "payload": payload}]
            }),
        )
        .await;
        let mut pending = false;
        if let Ok(raw) = answer {
            let report = serde_json::from_str::<Value>(&raw).ok();
            pending = report
                .as_ref()
                .is_some_and(|report| report.get("deadline").is_some());
            if !pending {
                match write_data(&raw) {
                    Ok(result)
                        if result["objectId"].as_str().is_some()
                            && result["size"].as_u64().is_some()
                            && result["sha256"].as_str().is_some() =>
                    {
                        return Ok(format!(
                            "{}: {} bytes, sha256 {}",
                            resume.uri,
                            result["size"].as_u64().unwrap_or_default(),
                            result["sha256"].as_str().unwrap_or_default()
                        ));
                    }
                    Ok(result) => pending = result["status"] == "pending",
                    Err(error)
                        if report.is_some_and(|report| {
                            report["failures"]
                                .as_array()
                                .is_some_and(|rows| !rows.is_empty())
                        }) =>
                    {
                        return Err(error)
                    }
                    Err(_) => {}
                }
            }
        }
        consecutive_lost = if pending { 0 } else { consecutive_lost + 1 };
        if consecutive_lost >= 4 || tokio::time::Instant::now() >= stop {
            break;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
    let detail = match handle {
        Some(handle) => format!(
            "run cairn bucket resume with {} from the original live run",
            handle.display()
        ),
        None => "the local resume file could not be saved".into(),
    };
    Err(format!(
        "commit is not confirmed for lease {}; {detail}; do not upload again",
        resume.upload_id
    ))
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
    let mut upload =
        json!({"sha256": sha256, "size": size, "capability": BUCKET_MULTIPART_CAPABILITY});
    if let Some(content_type) = content_type {
        upload["contentType"] = json!(content_type);
    }
    let mode = if overwrite { "replace" } else { "create" };
    let leased = write(client, uri, mode, json!({"upload": upload.clone()})).await?;
    let mut descriptor = descriptor_from(&leased).ok_or_else(|| {
        format!(
            "the lease answered no descriptor (upload {})",
            leased["uploadId"].as_str().unwrap_or("-")
        )
    })?;
    if descriptor.size != size || descriptor.sha256 != sha256 {
        return Err("the upload descriptor does not match the source".into());
    }
    if descriptor.kind == "multipart" {
        let geometry = serde_json::from_value(leased["transfer"]["geometry"].clone())
            .map_err(|_| "invalid multipart geometry")?;
        match upload_parts(client, &src, &descriptor, geometry).await {
            Ok(parts) => return finish_multipart_upload(client, uri, descriptor.id, parts).await,
            Err(UploadFailure::Unreachable) => {
                upload["executorStream"] = json!(true);
                let leased = write(client, uri, mode, json!({"upload": upload})).await?;
                descriptor = descriptor_from(&leased)
                    .ok_or("the runner did not issue an executor upload descriptor")?;
                if descriptor.size != size || descriptor.sha256 != sha256 {
                    return Err("the executor upload descriptor does not match the source".into());
                }
                if descriptor.kind != "already_present"
                    && (descriptor.kind != "local" || descriptor.executor_ticket.is_none())
                {
                    return Err("the runner did not grant an executor-streamed upload".into());
                }
            }
            Err(error) => return Err(error.diagnostic()),
        }
    }
    let commit = json!({"commit": descriptor.id});
    if descriptor.kind == "local" && descriptor.executor_ticket.is_some() {
        upload_through_executor(&descriptor, &src).await?;
    } else if matches!(descriptor.kind.as_str(), "local" | "presigned") {
        if descriptor.kind == "presigned" && size > BUCKET_SINGLE_PUT_MAX {
            return Err("this orchestrator offered a single PUT for an object that requires multipart; upgrade the orchestrator".into());
        }
        redeem(client, &mut descriptor, "PUT").await?;
        let sent = descriptor.clone();
        let direct_src = src.clone();
        let direct = tokio::task::spawn_blocking(move || {
            let file = File::open(&direct_src)
                .map_err(|error| format!("cannot read {}: {error}", direct_src.display()))?;
            let response = request(reqwest::Method::PUT, &sent)?
                .header("content-length", sent.size)
                .body(reqwest::blocking::Body::sized(file, sent.size))
                .send()
                .map_err(|error| {
                    if sent.kind == "presigned" && error.is_connect() {
                        UploadFailure::Unreachable
                    } else {
                        UploadFailure::Refused(format!(
                            "the upload broke off: {}",
                            transport_error(error)
                        ))
                    }
                })?;
            if response.status().is_success() {
                Ok(())
            } else {
                Err(UploadFailure::Refused(refusal("upload", &sent, response)))
            }
        })
        .await
        .map_err(|error| error.to_string())?;
        match direct {
            Ok(()) => {}
            Err(UploadFailure::Unreachable) if descriptor.executor_ticket.is_some() => {
                upload_through_executor(&descriptor, &src).await?;
            }
            Err(error) => return Err(error.diagnostic()),
        }
    } else if descriptor.kind != "already_present" {
        return Err("the orchestrator offered an unknown upload transfer kind".into());
    }
    let committed = write(client, uri, "patch", commit).await?;
    Ok(format!(
        "{uri}: {} bytes, sha256 {}",
        committed["size"].as_u64().unwrap_or(size),
        committed["sha256"].as_str().unwrap_or(&sha256)
    ))
}

async fn finish_multipart_upload(
    client: &CairnMcpServer,
    uri: &str,
    upload_id: String,
    parts: Vec<BucketCompletedPart>,
) -> Result<String, String> {
    let resume = CommitResume {
        uri: uri.to_owned(),
        upload_id,
        parts,
    };
    let handle = save_commit_resume(&std::env::temp_dir(), &resume).ok();
    if let Some(handle) = &handle {
        eprintln!(
            "cairn bucket: multipart commit resume file: {}",
            handle.display()
        );
    }
    let result =
        commit_with_retry(client, &resume, handle.as_deref(), Duration::from_secs(1)).await;
    if result.is_ok() {
        if let Some(handle) = &handle {
            let _ = std::fs::remove_file(handle);
        }
    }
    result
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
        BucketCommand::Resume { handle } => resume_commit(&client, handle).await,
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
            executor_ticket: None,
            executor_stream: false,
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
    fn a_bucket_projection_yields_an_independent_verified_destination() {
        let fixture = tempfile::tempdir().unwrap();
        let granted = descriptor(b"original");
        let projection = fixture.path().join("projection");
        let dest = fixture.path().join("download");
        std::fs::write(&projection, b"original").unwrap();
        materialize_projection(&granted, &projection, &dest).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        std::fs::write(&dest, b"updated").unwrap();
        assert_eq!(std::fs::read(&projection).unwrap(), b"original");

        std::fs::write(&projection, b"bad data").unwrap();
        assert!(materialize_projection(&granted, &projection, &dest).is_err());
        assert_eq!(std::fs::read(&dest).unwrap(), b"updated");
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

    #[tokio::test]
    async fn multipart_resume_replays_only_commit_after_deadline_and_lost_answer() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let resume = CommitResume {
            uri: "cairn://p/project/t/thread/buckets/data/a.bin".into(),
            upload_id: "u-1".into(),
            parts: vec![BucketCompletedPart {
                part_number: 1,
                etag: "etag".into(),
            }],
        };
        let handle = save_commit_resume(dir.path(), &resume).unwrap();
        let attempts = AtomicUsize::new(0);
        let sink = std::sync::Arc::new(Scripted {
            answer: Box::new(move |_| {
                match attempts.fetch_add(1, Ordering::Relaxed) {
                0 => json!({"deadline": {"notice": true}, "applied": [], "failures": [{"error":"unconfirmed at answer bound"}]}).to_string(),
                1 => String::new(),
                2..=8 => json!({"applied":[{"data":{"status":"pending"}}]}).to_string(),
                _ => json!({"applied":[{"data":{"objectId":"o-1","size":1,"sha256":"hash"}}]}).to_string(),
            }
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
        assert!(
            commit_with_retry(&server, &resume, Some(&handle), Duration::ZERO)
                .await
                .unwrap()
                .contains("sha256 hash")
        );
        let seen = sink.seen.lock().unwrap();
        assert_eq!(seen.len(), 10);
        for request in seen.iter() {
            assert_eq!(request.tool, "write");
            assert_eq!(request.payload["changes"][0]["mode"], "patch");
            assert_eq!(request.payload["changes"][0]["payload"]["commit"], "u-1");
            assert_eq!(
                request.payload["changes"][0]["payload"]["parts"][0]["partNumber"],
                1
            );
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

    #[tokio::test]
    async fn an_executor_refusal_carries_a_bounded_printable_diagnostic() {
        let refusal = |verb: &'static str, body: Vec<u8>| async move {
            let (port, _requests) = stub("503 Service Unavailable", body);
            let response = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(format!("http://127.0.0.1:{port}/"))
                .send()
                .await
                .unwrap();
            executor_refusal(verb, response).await
        };
        assert_eq!(
            refusal("download", b" runner connection closed\n".to_vec()).await,
            "the executor refused the download (503 Service Unavailable): runner connection closed"
        );
        for empty in [&b""[..], b" \r\n"] {
            assert_eq!(
                refusal("upload", empty.to_vec()).await,
                "the executor refused the upload (503 Service Unavailable)"
            );
        }
        assert_eq!(
            refusal("upload", b"first\nsecond\x1b[31m".to_vec()).await,
            "the executor refused the upload (503 Service Unavailable): first second [31m"
        );
        let mut oversized = vec![b'a'; REFUSAL_BODY_MAX - 1];
        oversized.extend_from_slice("é and more".as_bytes());
        assert_eq!(
            refusal("download", oversized).await,
            format!(
                "the executor refused the download (503 Service Unavailable): {}…",
                "a".repeat(REFUSAL_BODY_MAX - 1)
            )
        );
    }

    #[tokio::test]
    async fn an_interrupted_refusal_body_is_not_shown_as_the_reason() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for stalls in [false, true] {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let port = listener.local_addr().unwrap().port();
            let (_hold, held) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut seen = Vec::new();
                while !seen.ends_with(b"\r\n\r\n") {
                    seen.push(stream.read_u8().await.unwrap());
                }
                stream
                    .write_all(
                        b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 64\r\n\r\nrunner conn",
                    )
                    .await
                    .unwrap();
                if stalls {
                    let _ = held.await;
                }
            });
            let response = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(format!("http://127.0.0.1:{port}/"))
                .send()
                .await
                .unwrap();
            assert_eq!(
                executor_refusal("download", response).await,
                "the executor refused the download (503 Service Unavailable)",
                "stalls: {stalls}"
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn a_part_put_sends_only_the_selected_window_and_keeps_the_etag() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("source");
        std::fs::write(&file, b"beforepartafter").unwrap();
        let (port, requests) = stub("200 OK\r\netag: part-etag", Vec::new());
        let outcome = put_part(&file, &presigned_url(port), 6, 4, Duration::from_secs(5)).await;
        assert!(matches!(outcome, Ok(tag) if tag == "part-etag"));
        let (_, sent) = requests.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(sent, b"part");
    }

    #[tokio::test]
    async fn a_part_put_stall_is_retryable_while_the_peer_stays_connected() {
        use tokio::io::AsyncReadExt;

        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("source");
        let length = 8 * 1024 * 1024;
        File::create(&file).unwrap().set_len(length).unwrap();
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let (connected, accepted) = tokio::sync::oneshot::channel();
        let (release, hold) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut byte = [0];
            socket.read_exact(&mut byte).await.unwrap();
            let _ = connected.send(());
            let _ = hold.await;
        });
        let url = presigned_url(port);
        let put = put_part(&file, &url, 0, length, Duration::from_millis(150));
        let (result, accepted) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(put, accepted)
        })
        .await
        .unwrap();
        assert!(accepted.is_ok());
        assert!(matches!(result, Err(PartPutError::Retry)));
        let _ = release.send(());
        peer.await.unwrap();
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
    async fn streaming_transfers_outlast_the_clients_default_timeout() {
        use crate::http_sink::tests::read_loopback_request;
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        const BYTES: &[u8] = b"12345678";
        const DEFAULT_TIMEOUT: Duration = Duration::from_millis(150);
        const UPLOAD_PACE: Duration = Duration::from_millis(40);
        const DOWNLOAD_GAP: Duration = Duration::from_millis(320);
        const WATCHDOG: Duration = Duration::from_secs(10);

        struct PacedUpload(usize);
        impl Read for PacedUpload {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                if buffer.is_empty() || self.0 == BYTES.len() {
                    return Ok(0);
                }
                std::thread::sleep(UPLOAD_PACE);
                buffer[0] = BYTES[self.0];
                self.0 += 1;
                Ok(1)
            }
        }

        async fn transfer(
            method: reqwest::Method,
            client: fn(
                reqwest::blocking::ClientBuilder,
            ) -> Result<reqwest::blocking::Client, String>,
        ) -> Result<(), String> {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut descriptor = descriptor(BYTES);
            descriptor.url = Some(format!("http://{}", listener.local_addr().unwrap()));
            let put = method == reqwest::Method::PUT;
            // WHY: the client has no timeout of its own, so only the peer closing its socket ends a stalled transfer.
            let fixture = tokio::spawn(tokio::time::timeout(WATCHDOG, async move {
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
                    let (first, rest) = BYTES.split_at(1);
                    stream.write_all(first).await.unwrap();
                    tokio::time::sleep(DOWNLOAD_GAP).await;
                    stream.write_all(rest).await.unwrap();
                }
            }));
            tokio::task::spawn_blocking(move || {
                let client = client(reqwest::blocking::Client::builder().timeout(DEFAULT_TIMEOUT))?;
                let mut req = request_through(&client, method, &descriptor)?;
                if put {
                    req = req.body(reqwest::blocking::Body::sized(
                        PacedUpload(0),
                        descriptor.size,
                    ));
                }
                let mut response = req
                    .send()
                    .map_err(|error| format!("send timed out: {}", error.is_timeout()))?;
                assert!(response.status().is_success());
                let mut bytes = Vec::new();
                response.read_to_end(&mut bytes).map_err(|error| {
                    let timed_out = error
                        .get_ref()
                        .and_then(|inner| inner.downcast_ref::<reqwest::Error>())
                        .is_some_and(reqwest::Error::is_timeout);
                    format!("body timed out: {timed_out}")
                })?;
                assert_eq!(bytes, if put { &[] } else { BYTES });
                Ok::<(), String>(())
            })
            .await
            .unwrap()?;
            fixture
                .await
                .unwrap()
                .expect("loopback fixture watchdog expired");
            Ok(())
        }

        fn unlifted(
            builder: reqwest::blocking::ClientBuilder,
        ) -> Result<reqwest::blocking::Client, String> {
            builder.build().map_err(transport_error)
        }

        assert_eq!(STREAM_TIMEOUT, None);
        let (put, get, cut_put, cut_get) = tokio::join!(
            transfer(reqwest::Method::PUT, streaming_client),
            transfer(reqwest::Method::GET, streaming_client),
            transfer(reqwest::Method::PUT, unlifted),
            transfer(reqwest::Method::GET, unlifted),
        );
        put.unwrap();
        get.unwrap();
        assert_eq!(cut_put.unwrap_err(), "send timed out: true");
        assert_eq!(cut_get.unwrap_err(), "body timed out: true");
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
                    executor_ticket: None,
                    executor_stream: false,
                }
            );
        }
    }

    #[test]
    fn multipart_can_advertise_executor_streaming_without_a_stream_ticket() {
        let mut wire = json!({
            "uploadId": "multipart-grant",
            "path": "object",
            "sha256": "digest",
            "size": 5,
            "transfer": {"kind": "multipart", "ticket": "part-ticket"}
        });
        assert!(!descriptor_from(&wire).unwrap().executor_stream);
        wire["transfer"]["executorStream"] = json!(true);
        let parsed = descriptor_from(&wire).unwrap();
        assert!(parsed.executor_stream);
        assert!(parsed.executor_ticket.is_none());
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
