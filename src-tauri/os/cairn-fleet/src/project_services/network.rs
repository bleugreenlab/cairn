use super::{
    boot::{ensure_serving, ServiceBootHost, ServiceRestartHost},
    declaration::StartPolicy,
    host::{holds_service_of_thread, names_relay_only, OWNER_RECLAIM},
    state::{Cell, Incarnation},
    types::{CallError, ServiceState},
};
use cairn_common::executor_protocol::ResidencyHolder;
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

pub(super) const NETWORK_LIMITED: &str =
    "stopped because its thread is now relay-only and this process was started with open network";

pub(super) async fn held_to_relay(
    host: &impl ServiceBootHost,
    cell: &Cell,
) -> Result<bool, CallError> {
    let Some(thread_id) = cell.owner.thread_id() else {
        return Ok(false);
    };
    host.thread_is_relay_only(thread_id).await.map_err(|error| {
        CallError::new(
            "start_failed",
            format!("the network its thread allows could not be read: {error}"),
        )
    })
}

// WHY: every open process is killed, whether it serves, drains or is starting: draining would let it
// finish work over a network its thread no longer has. Its calls fail with a code that is never
// replayed, since they may have run.
async fn stop_open_network(host: &impl ServiceRestartHost, cell: &Arc<Cell>) {
    // WHY: marked under the lock `Cell::install` takes, so a process ended just as it finishes starting
    // is never installed as the one serving.
    let (served, ended) = {
        let mut state = cell.state.lock().unwrap();
        let ended: Vec<_> = cell
            .open_network()
            .into_iter()
            .map(|process| {
                let first = !process.network_ended.swap(true, Ordering::AcqRel);
                (process, first)
            })
            .collect();
        let open = state.current.as_ref().is_some_and(|it| !it.relay_only);
        if open {
            state.status = ServiceState::Stopped;
            state.last_error = Some(NETWORK_LIMITED.to_string());
            state.current = None;
        }
        (open, ended)
    };
    let mut restart = false;
    for (open, first) in ended {
        let wanted = !open.retiring.swap(true, Ordering::AcqRel);
        restart |= wanted && open.declaration.start == StartPolicy::Launch;
        open.fail_pending(&CallError::new("network_limited", NETWORK_LIMITED));
        open.input.kill().await;
        if first {
            host.log_boot(cell, open.generation, NETWORK_LIMITED, "runner")
                .await;
        }
    }
    if served {
        host.announce_service_state(cell);
    }
    if restart {
        cairn_common::task::spawn(serve_again(host.clone(), cell.clone()));
    }
}

// WHY: Boxed because serving again can stop another open process.
fn serve_again(
    host: impl ServiceRestartHost,
    cell: Arc<Cell>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        let _ = ensure_serving(&host, &cell, "runner (network limited)").await;
    })
}

pub async fn hold_to_thread_network(host: &impl ServiceRestartHost, thread_id: &str) {
    let cells: Vec<_> = host
        .service_supervisor()
        .cells
        .lock()
        .unwrap()
        .values()
        .filter(|cell| cell.owner.thread_id() == Some(thread_id))
        .cloned()
        .collect();
    if cells.is_empty() && thread_holders(host, thread_id).is_empty() {
        return;
    }
    match host.thread_is_relay_only(thread_id).await {
        Ok(true) => {}
        Ok(false) => return,
        // WHY: a failed read is no evidence that the thread was tightened, and every call to the
        // service is refused until the read succeeds.
        Err(error) => {
            tracing::warn!(%error, thread_id, "could not judge the network of a thread's services");
            return;
        }
    }
    for cell in cells {
        drop(cell.launching.lock().await);
        stop_open_network(host, &cell).await;
    }
    if !end_open_survivors(host, thread_id).await {
        cairn_common::task::spawn(end_survivors_as_machines_return(
            host.clone(),
            thread_id.to_string(),
        ));
    }
}

fn thread_holders(host: &impl ServiceBootHost, thread_id: &str) -> Vec<ResidencyHolder> {
    host.residency()
        .service_holders()
        .into_iter()
        .filter(|holder| holds_service_of_thread(holder, thread_id))
        .collect()
}

// WHY: a process can outlive the orchestrator that started it, and then no cell tracks it. Returns
// whether every machine recorded as holding one of the thread's services has answered.
async fn end_open_survivors(host: &impl ServiceBootHost, thread_id: &str) -> bool {
    let residency = host.residency();
    let mut settled = true;
    for holder in thread_holders(host, thread_id) {
        let Some((fence, keys)) = residency.live_processes(&holder) else {
            settled = false;
            continue;
        };
        for key in keys.iter().filter(|key| !names_relay_only(key)) {
            if let Err(error) = residency.stop(&fence, key).await {
                tracing::warn!(%error, %holder, key, "could not stop a service process with open network");
                settled = false;
            }
        }
    }
    settled
}

const SURVIVOR_RETRY: Duration = Duration::from_secs(1);

// WHY: a machine that has not reconnected cannot be told to stop anything. Once the owner-death
// policy has run out it has ended the process itself, so there is nothing left to retry for.
async fn end_survivors_as_machines_return(host: impl ServiceBootHost, thread_id: String) {
    let reclaimed = tokio::time::Instant::now() + OWNER_RECLAIM * 2;
    while tokio::time::Instant::now() < reclaimed {
        tokio::time::sleep(SURVIVOR_RETRY).await;
        match host.thread_is_relay_only(&thread_id).await {
            Ok(false) => return,
            Ok(true) if end_open_survivors(&host, &thread_id).await => return,
            Ok(true) | Err(_) => {}
        }
    }
    tracing::warn!(
        thread_id,
        "a machine recorded as holding a relay-only thread's service never answered"
    );
}

pub(super) async fn permitted(
    host: &impl ServiceRestartHost,
    cell: &Arc<Cell>,
) -> Result<Option<Arc<Incarnation>>, CallError> {
    if !cell.open_network().is_empty() && held_to_relay(host, cell).await? {
        stop_open_network(host, cell).await;
    }
    Ok(cell.serving())
}
