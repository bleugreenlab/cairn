use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use reqwest::header::HeaderMap;
use reqwest::StatusCode;
use tokio::sync::{mpsc, oneshot, Notify};

const WITHDRAWN: &str = "the deployment is being stopped, so the call was cut off";

const BUFFERED_CHUNKS: usize = 16;

#[derive(Default)]
struct Signal {
    set: AtomicBool,
    notify: Notify,
}

impl Signal {
    fn set(&self) {
        if !self.set.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn is_set(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_set() {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Default)]
struct Inner {
    withdrawn: Signal,
    in_flight: AtomicUsize,
}

#[derive(Clone, Default)]
pub struct Withdrawal(Arc<Inner>);

impl Withdrawal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn withdraw(&self) {
        self.0.withdrawn.set();
    }

    pub fn is_withdrawn(&self) -> bool {
        self.0.withdrawn.is_set()
    }

    pub fn in_flight(&self) -> usize {
        self.0.in_flight.load(Ordering::SeqCst)
    }
}

impl PartialEq for Withdrawal {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Withdrawal {}

impl std::fmt::Debug for Withdrawal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Withdrawal")
            .field("withdrawn", &self.is_withdrawn())
            .field("in_flight", &self.in_flight())
            .finish()
    }
}

struct InFlight(Withdrawal);

impl InFlight {
    fn new(withdrawal: Withdrawal) -> Self {
        withdrawal.0.in_flight.fetch_add(1, Ordering::SeqCst);
        Self(withdrawal)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0 .0.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("cairn-wire-http")
            .enable_all()
            .build()
            .expect("the wire's HTTP runtime starts")
    })
}

#[derive(Debug)]
pub enum SendError {
    Withdrawn,
    Request(reqwest::Error),
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Withdrawn => f.write_str(WITHDRAWN),
            Self::Request(error) => error.fmt(f),
        }
    }
}

pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    chunks: mpsc::Receiver<io::Result<Vec<u8>>>,
    chunk: Vec<u8>,
    read: usize,
    closed: Arc<Signal>,
}

impl Response {
    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub fn text(mut self) -> io::Result<String> {
        let mut bytes = Vec::new();
        self.read_to_end(&mut bytes)?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }
}

impl Read for Response {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.read == self.chunk.len() {
            match self.chunks.blocking_recv() {
                Some(Ok(chunk)) => {
                    self.chunk = chunk;
                    self.read = 0;
                }
                Some(Err(error)) => return Err(error),
                None => return Ok(0),
            }
        }
        let count = buf.len().min(self.chunk.len() - self.read);
        buf[..count].copy_from_slice(&self.chunk[self.read..self.read + count]);
        self.read += count;
        Ok(count)
    }
}

impl Drop for Response {
    fn drop(&mut self) {
        self.closed.set();
    }
}

fn io_error(error: reqwest::Error) -> io::Error {
    let kind = if error.is_timeout() {
        io::ErrorKind::TimedOut
    } else {
        io::ErrorKind::Other
    };
    io::Error::new(kind, error)
}

pub fn send(
    request: reqwest::RequestBuilder,
    withdrawal: Option<&Withdrawal>,
) -> Result<Response, SendError> {
    let withdrawal = withdrawal.cloned().unwrap_or_default();
    if withdrawal.is_withdrawn() {
        return Err(SendError::Withdrawn);
    }
    let closed = Arc::new(Signal::default());
    let (head_sender, head) = oneshot::channel();
    let (chunk_sender, chunks) = mpsc::channel(BUFFERED_CHUNKS);
    let held = InFlight::new(withdrawal.clone());
    let task_closed = Arc::clone(&closed);
    runtime().spawn(async move {
        let withdrawn = &withdrawal.0.withdrawn;
        let sent = tokio::select! {
            sent = request.send() => sent,
            () = withdrawn.wait() => {
                drop(held);
                let _ = head_sender.send(Err(SendError::Withdrawn));
                return;
            }
        };
        let mut response = match sent {
            Ok(response) => response,
            Err(error) => {
                drop(held);
                let _ = head_sender.send(Err(SendError::Request(error)));
                return;
            }
        };
        let head = (response.status(), response.headers().clone());
        if head_sender.send(Ok(head)).is_err() {
            return;
        }
        loop {
            let chunk = tokio::select! {
                chunk = response.chunk() => chunk,
                () = withdrawn.wait() => break,
                () = task_closed.wait() => return,
            };
            let item = match chunk {
                Ok(Some(chunk)) => Ok(chunk.to_vec()),
                Ok(None) => return,
                Err(error) => Err(io_error(error)),
            };
            let failed = item.is_err();
            tokio::select! {
                delivered = chunk_sender.send(item) => {
                    if delivered.is_err() || failed {
                        return;
                    }
                }
                () = withdrawn.wait() => break,
                () = task_closed.wait() => return,
            }
        }
        drop(response);
        drop(held);
        let _ = chunk_sender
            .send(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                WITHDRAWN,
            )))
            .await;
    });
    let (status, headers) = match head.blocking_recv() {
        Ok(head) => head?,
        Err(_) => return Err(SendError::Withdrawn),
    };
    Ok(Response {
        status,
        headers,
        chunks,
        chunk: Vec::new(),
        read: 0,
        closed,
    })
}
