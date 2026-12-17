use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;

use super::wire::{classify_error, decode_sse_data, SpeechUsage, SseEvent, StreamFormat};
use crate::SpeechWireError;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const SETUP: Duration = Duration::from_secs(10);
const CANCEL_POLL: Duration = Duration::from_millis(20);
const READ_CHUNK: usize = 16 * 1024;
const ERROR_BODY_LIMIT: u64 = 64 * 1024;

#[derive(Clone)]
pub struct OpenAiSpeechEndpoint {
    pub provider_name: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

impl std::fmt::Debug for OpenAiSpeechEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenAiSpeechEndpoint")
            .field("provider_name", &self.provider_name)
            .field("url", &self.url)
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| format!("{name}: <redacted>"))
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl OpenAiSpeechEndpoint {
    fn header_map(&self) -> Result<HeaderMap, SpeechWireError> {
        let mut map = HeaderMap::new();
        for (name, value) in &self.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                SpeechWireError::InvalidRequest(format!(
                    "invalid {} header name: {error}",
                    self.provider_name
                ))
            })?;
            let value = HeaderValue::from_str(value).map_err(|error| {
                SpeechWireError::InvalidRequest(format!(
                    "invalid {} header value: {error}",
                    self.provider_name
                ))
            })?;
            map.insert(name, value);
        }
        Ok(map)
    }
}

pub(super) enum Piece {
    Sent,
    Audio(Vec<u8>),
    Usage(Option<SpeechUsage>),
    End,
    Failed(SpeechWireError),
}

pub struct ClipStream {
    pieces: Receiver<Piece>,
    gone: Arc<AtomicBool>,
    cancel: Arc<AtomicBool>,
    stall: Duration,
    setup: Duration,
    send_by: Instant,
    sent: bool,
    usage: Option<SpeechUsage>,
    finished: bool,
    provider: String,
}

impl ClipStream {
    pub(super) fn new(
        pieces: Receiver<Piece>,
        gone: Arc<AtomicBool>,
        cancel: Arc<AtomicBool>,
        stall: Duration,
        setup: Duration,
        provider: String,
    ) -> Self {
        Self {
            pieces,
            gone,
            cancel,
            stall,
            setup,
            send_by: Instant::now() + setup,
            sent: false,
            usage: None,
            finished: false,
            provider,
        }
    }

    pub fn usage(&self) -> Option<SpeechUsage> {
        self.usage
    }

    fn end(&mut self) {
        self.finished = true;
        self.gone.store(true, Ordering::SeqCst);
    }
}

impl Iterator for ClipStream {
    type Item = Result<Vec<u8>, SpeechWireError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let mut deadline = if self.sent {
            Instant::now() + self.stall
        } else {
            self.send_by
        };
        loop {
            if self.cancel.load(Ordering::SeqCst) {
                self.end();
                return None;
            }
            match self.pieces.recv_timeout(CANCEL_POLL) {
                Ok(Piece::Sent) => {
                    self.sent = true;
                    deadline = Instant::now() + self.stall;
                }
                Ok(Piece::Audio(audio)) => return Some(Ok(audio)),
                Ok(Piece::Usage(usage)) => self.usage = usage,
                Ok(Piece::End) => {
                    self.end();
                    return None;
                }
                Ok(Piece::Failed(error)) => {
                    self.end();
                    return Some(Err(error));
                }
                Err(RecvTimeoutError::Timeout) => {
                    if Instant::now() >= deadline {
                        self.end();
                        let message = if self.sent {
                            format!(
                                "{} speech stalled: no audio for {:?}",
                                self.provider, self.stall
                            )
                        } else {
                            format!(
                                "{} speech request was not sent within {:?}",
                                self.provider, self.setup
                            )
                        };
                        return Some(Err(SpeechWireError::Transport(message)));
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    self.end();
                    return Some(Err(SpeechWireError::Transport(format!(
                        "{} speech stream ended without finishing",
                        self.provider
                    ))));
                }
            }
        }
    }
}

impl Drop for ClipStream {
    fn drop(&mut self) {
        self.gone.store(true, Ordering::SeqCst);
    }
}

fn client(stall: Duration) -> Result<reqwest::blocking::Client, SpeechWireError> {
    static CLIENTS: OnceLock<Mutex<HashMap<Duration, reqwest::blocking::Client>>> = OnceLock::new();
    let mut clients = CLIENTS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    if let Some(client) = clients.get(&stall) {
        return Ok(client.clone());
    }
    let client = cairn_tls::blocking_client_builder()
        .connect_timeout(CONNECT_TIMEOUT.min(stall))
        .timeout(stall)
        .build()
        .map_err(|error| SpeechWireError::Transport(error.to_string()))?;
    clients.insert(stall, client.clone());
    Ok(client)
}

pub fn post_clip(
    endpoint: &OpenAiSpeechEndpoint,
    body: &Value,
    stream_format: StreamFormat,
    cancel: Arc<AtomicBool>,
    stall: Duration,
) -> Result<ClipStream, SpeechWireError> {
    let provider = endpoint.provider_name.clone();
    let invalid = |error: &dyn std::fmt::Display| {
        SpeechWireError::InvalidRequest(format!("{provider} speech request: {error}"))
    };
    let url = reqwest::Url::parse(&endpoint.url).map_err(|error| invalid(&error))?;
    let payload = serde_json::to_vec(body).map_err(|error| invalid(&error))?;
    let mut request = reqwest::blocking::Request::new(reqwest::Method::POST, url);
    *request.headers_mut() = endpoint.header_map()?;
    request
        .headers_mut()
        .entry(reqwest::header::CONTENT_TYPE)
        .or_insert(HeaderValue::from_static("application/json"));
    *request.body_mut() = Some(payload.into());
    let gone = Arc::new(AtomicBool::new(false));
    let (sender, pieces) = mpsc::sync_channel(8);
    let worker = Worker {
        stall,
        provider: provider.clone(),
        gone: gone.clone(),
        sender,
    };
    std::thread::Builder::new()
        .name("speech-clip".into())
        .spawn(move || worker.run(request, stream_format))
        .map_err(|error| SpeechWireError::Transport(error.to_string()))?;
    Ok(ClipStream::new(
        pieces, gone, cancel, stall, SETUP, provider,
    ))
}

fn with_causes(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    message
}

struct Worker {
    stall: Duration,
    provider: String,
    gone: Arc<AtomicBool>,
    sender: SyncSender<Piece>,
}

impl Worker {
    fn stalled(&self) -> SpeechWireError {
        SpeechWireError::Transport(format!(
            "{} speech stalled: the server sent nothing within the stall bound",
            self.provider
        ))
    }

    fn read_failed(&self, error: &std::io::Error) -> SpeechWireError {
        if error.kind() == std::io::ErrorKind::TimedOut {
            return self.stalled();
        }
        SpeechWireError::Transport(format!(
            "reading {} speech audio failed: {}",
            self.provider,
            with_causes(error)
        ))
    }

    fn deliver(&self, piece: Piece) -> bool {
        !self.gone.load(Ordering::SeqCst) && self.sender.send(piece).is_ok()
    }

    fn run(self, request: reqwest::blocking::Request, stream_format: StreamFormat) {
        let provider = self.provider.clone();
        let client = match client(self.stall) {
            Ok(client) => client,
            Err(error) => {
                self.deliver(Piece::Failed(error));
                return;
            }
        };
        if !self.deliver(Piece::Sent) {
            return;
        }
        let response = match client.execute(request) {
            Ok(response) => response,
            Err(error) if error.is_timeout() => {
                self.deliver(Piece::Failed(self.stalled()));
                return;
            }
            Err(error) => {
                self.deliver(Piece::Failed(SpeechWireError::Transport(format!(
                    "{provider} speech request failed: {}",
                    with_causes(&error)
                ))));
                return;
            }
        };
        let status = response.status();
        if !status.is_success() {
            let mut text = String::new();
            let _ = response.take(ERROR_BODY_LIMIT).read_to_string(&mut text);
            self.deliver(Piece::Failed(classify_error(
                &provider,
                status.as_u16(),
                &text,
            )));
            return;
        }
        match stream_format {
            StreamFormat::Audio => self.read_audio(response),
            StreamFormat::Sse => self.read_sse(response),
        }
    }

    fn read_audio(&self, mut body: impl Read) {
        let mut buffer = vec![0u8; READ_CHUNK];
        loop {
            match body.read(&mut buffer) {
                Ok(0) => {
                    self.deliver(Piece::End);
                    return;
                }
                Ok(read) => {
                    if !self.deliver(Piece::Audio(buffer[..read].to_vec())) {
                        return;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => {
                    self.deliver(Piece::Failed(self.read_failed(&error)));
                    return;
                }
            }
        }
    }

    fn read_sse(&self, body: impl Read) {
        let mut done = false;
        for line in BufReader::new(body).lines() {
            let line = match line {
                Ok(line) => line,
                Err(error) => {
                    self.deliver(Piece::Failed(self.read_failed(&error)));
                    return;
                }
            };
            if self.gone.load(Ordering::SeqCst) {
                return;
            }
            let Some(data) = line.strip_prefix("data:") else {
                continue;
            };
            let piece = match decode_sse_data(&self.provider, data) {
                Ok(None) => continue,
                Ok(Some(SseEvent::Audio(audio))) => Piece::Audio(audio),
                Ok(Some(SseEvent::Done(usage))) => {
                    done = true;
                    Piece::Usage(usage)
                }
                Err(error) => Piece::Failed(error),
            };
            let failed = matches!(piece, Piece::Failed(_));
            if !self.deliver(piece) || failed {
                return;
            }
        }
        if done {
            self.deliver(Piece::End);
        } else {
            self.deliver(Piece::Failed(SpeechWireError::InvalidResponse(format!(
                "{} speech events ended without speech.audio.done",
                self.provider
            ))));
        }
    }
}
