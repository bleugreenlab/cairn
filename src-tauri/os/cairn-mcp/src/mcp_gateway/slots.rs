use std::sync::{Arc, Mutex};
use std::time::Duration;

use rmcp::service::{Peer, RunningServiceCancellationToken};
use rmcp::RoleClient;
use tokio::sync::Mutex as AsyncMutex;

use cairn_core::internal::gateway::{McpConnectionState, McpConnectionStatus, McpProcessExit};

use super::handshake::Conn;
use super::stdio_process::{now_ms, scrubbed_for_log, ProcessWatch};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum PoolKey {
    Session { session: String, server: String },
    Placed(String),
}

#[derive(Default)]
pub(super) struct SlotCell {
    pub(super) conn: Arc<AsyncMutex<Option<Conn>>>,
    view: Mutex<SlotView>,
}

pub(super) type Slot = Arc<SlotCell>;

#[derive(Default)]
struct SlotView {
    live: Option<LiveConn>,
    last_closed: Option<ClosedConn>,
}

struct LiveConn {
    peer: Peer<RoleClient>,
    cancel: RunningServiceCancellationToken,
    process: Option<Arc<ProcessWatch>>,
}

struct ClosedConn {
    cause: CloseCause,
    at_ms: u64,
    process: Option<Arc<ProcessWatch>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CloseCause {
    FoundClosed,
    Restarted,
}

pub(super) const EXIT_SETTLE: Duration = Duration::from_secs(1);

pub(super) const STDERR_SUMMARY_LINES: usize = 5;

impl ClosedConn {
    fn report(&self) -> McpProcessExit {
        let (status, at_ms) = match &self.process {
            Some(process) => match process.exit() {
                Some(exit) => (format!("the server process {}", exit.status), exit.at_ms),
                None => (
                    format!(
                        "the server process was still running{} with its connection closed",
                        process
                            .pid()
                            .map(|pid| format!(" (pid {pid})"))
                            .unwrap_or_default()
                    ),
                    self.at_ms,
                ),
            },
            None => ("the remote connection closed".to_string(), self.at_ms),
        };
        let status = match self.cause {
            CloseCause::FoundClosed => status,
            CloseCause::Restarted => format!("restarted on request; {status}"),
        };
        McpProcessExit {
            status,
            at_ms: Some(at_ms),
            stderr_tail: self
                .process
                .as_ref()
                .map(|process| process.stderr_tail())
                .unwrap_or_default(),
        }
    }
}

impl SlotCell {
    fn install(&self, opened: &Opened) {
        self.view.lock().unwrap().live = Some(LiveConn {
            peer: opened.conn.peer().clone(),
            cancel: opened.conn.cancellation_token(),
            process: opened.process.clone(),
        });
    }

    pub(super) async fn process_end(&self) -> Option<String> {
        let process = self.view.lock().unwrap().live.as_ref()?.process.clone()?;
        let exit = process.settle(EXIT_SETTLE).await?;
        Some(format!(" (the server process {})", exit.status))
    }

    async fn record_closed(&self, server: &str) -> Option<McpProcessExit> {
        let live = self.view.lock().unwrap().live.take();
        let Some(live) = live else {
            return self
                .view
                .lock()
                .unwrap()
                .last_closed
                .as_ref()
                .map(ClosedConn::report);
        };
        if let Some(process) = &live.process {
            process.settle(EXIT_SETTLE).await;
        }
        let closed = ClosedConn {
            cause: CloseCause::FoundClosed,
            at_ms: now_ms(),
            process: live.process,
        };
        let report = closed.report();
        log::warn!(
            "MCP server '{server}' connection was found closed and is being replaced: {}",
            scrubbed_for_log(report.summary(STDERR_SUMMARY_LINES))
        );
        self.view.lock().unwrap().last_closed = Some(closed);
        Some(report)
    }

    pub(super) fn restart(&self) -> bool {
        let mut view = self.view.lock().unwrap();
        let Some(live) = view.live.take() else {
            return false;
        };
        live.cancel.cancel();
        view.last_closed = Some(ClosedConn {
            cause: CloseCause::Restarted,
            at_ms: now_ms(),
            process: live.process,
        });
        true
    }

    pub(super) async fn discard(&self, conn: &mut Option<Conn>) {
        self.view.lock().unwrap().live = None;
        if let Some(conn) = conn.take() {
            let _ = conn.cancel().await;
        }
    }

    pub(super) fn status(&self) -> McpConnectionStatus {
        let view = self.view.lock().unwrap();
        let last_recorded = || view.last_closed.as_ref().map(ClosedConn::report);
        let (state, last_exit) = match &view.live {
            None => (McpConnectionState::NotConnected, last_recorded()),
            Some(live) if live.peer.is_transport_closed() => (
                McpConnectionState::Closed,
                Some(
                    ClosedConn {
                        cause: CloseCause::FoundClosed,
                        at_ms: now_ms(),
                        process: live.process.clone(),
                    }
                    .report(),
                ),
            ),
            Some(_) => (McpConnectionState::Connected, last_recorded()),
        };
        let process = match &view.live {
            Some(live) => live.process.as_ref(),
            None => view
                .last_closed
                .as_ref()
                .and_then(|closed| closed.process.as_ref()),
        };
        McpConnectionStatus {
            state,
            last_exit,
            machine: process
                .and_then(|process| process.machine())
                .map(str::to_string),
        }
    }
}

pub(super) struct Opened {
    pub(super) conn: Conn,
    pub(super) process: Option<Arc<ProcessWatch>>,
}

impl Opened {
    pub(super) fn remote(conn: Conn) -> Self {
        Self {
            conn,
            process: None,
        }
    }
}

pub(super) async fn lock_connected<F>(
    slot: &Slot,
    server: &str,
    connect: F,
) -> Result<tokio::sync::OwnedMutexGuard<Option<Conn>>, String>
where
    F: std::future::Future<Output = Result<Opened, String>>,
{
    let mut guard = slot.conn.clone().lock_owned().await;
    let mut previous = None;
    // WHY: a restart cancels the service before its transport finishes closing, so
    // `is_transport_closed` alone misses it.
    if guard
        .as_ref()
        .is_some_and(|conn| conn.is_closed() || conn.is_transport_closed())
    {
        if let Some(conn) = guard.take() {
            let _ = conn.cancel().await;
        }
        previous = slot.record_closed(server).await;
    }
    if guard.is_none() {
        let opened = connect.await.map_err(|error| match &previous {
            Some(previous) => format!(
                "{error} (its previous connection had closed: {})",
                previous.summary(STDERR_SUMMARY_LINES)
            ),
            None => error,
        })?;
        slot.install(&opened);
        *guard = Some(opened.conn);
    }
    Ok(guard)
}
