use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::thread;

use crossbeam_channel::{unbounded, Receiver, Sender};
use serde_json::Value;

use crate::codex::app_server::AppServerClient;

const DECLINED: i32 = -32601;

const HELD_DELTAS_PER_THREAD: usize = 2048;

const HELD_BYTES: usize = 8 * 1024 * 1024;

const HELD_MESSAGE_OVERHEAD: usize = 128;

const HELD_THREADS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scoped {
    Answered,
    Passed,
}

type ScopedHandler = Box<dyn Fn(&AppServerClient, &Value) -> Scoped + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RouteOwner(u64);

impl RouteOwner {
    pub fn generation(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteTaken {
    pub thread_id: String,
}

impl std::fmt::Display for RouteTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Codex thread {} is already routed to a live owner on this server",
            self.thread_id
        )
    }
}

impl std::error::Error for RouteTaken {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteRefused {
    Taken(RouteTaken),
    HoldOverflowed { thread_id: String },
}

impl std::fmt::Display for RouteRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Taken(taken) => taken.fmt(f),
            Self::HoldOverflowed { thread_id } => write!(
                f,
                "Codex thread {thread_id} sent more than Cairn could hold while it was opening, so the start of its turn was lost"
            ),
        }
    }
}

impl std::error::Error for RouteRefused {}

struct Route {
    owner: RouteOwner,
    sender: Sender<Value>,
}

#[derive(Default)]
struct Routes {
    senders: HashMap<String, Route>,
    owner: Option<Sender<Value>>,
    closed: bool,
    issued: u64,
    dispatched: bool,
    opened: u64,
    openings: BTreeSet<u64>,
    held: Held,
}

#[derive(Default)]
struct Held {
    threads: HashMap<String, HeldThread>,
    bytes: usize,
    unheld_at: Option<u64>,
}

#[derive(Default)]
struct HeldThread {
    messages: Vec<HeldMessage>,
    bytes: usize,
    deltas: usize,
    dropped_deltas: usize,
    overflowed_at: Option<u64>,
}

struct HeldMessage {
    opened: u64,
    bytes: usize,
    message: Value,
}

impl Held {
    // WHY: a lost turn start, end or server request strands the turn, so a thread that loses one is
    // remembered and refused its route. The largest thread is the one given up, so a busy unrelated
    // thread does not cost another launch its messages.
    #[must_use = "requests given up here still need an answer"]
    fn hold(&mut self, thread_id: &str, opened: u64, message: Value) -> Vec<Value> {
        // WHY: a thread turned away once must not start again as if it were whole when a slot frees,
        // and which threads were turned away is not kept, so none is added until the hold ends.
        if !self.threads.contains_key(thread_id)
            && (self.unheld_at.is_some() || self.threads.len() == HELD_THREADS)
        {
            if self.unheld_at.replace(opened).is_none() {
                log::error!("codex router: already holding {HELD_THREADS} threads; messages for others are lost");
            }
            return vec![message];
        }
        let thread = self.threads.entry(thread_id.to_string()).or_default();
        if thread.overflowed_at.is_some() {
            thread.overflowed_at = Some(opened);
            return vec![message];
        }
        let bytes = HELD_MESSAGE_OVERHEAD + serialized_len(&message);
        if is_delta(&message) {
            if thread.deltas == HELD_DELTAS_PER_THREAD || self.bytes + bytes > HELD_BYTES {
                thread.dropped_deltas += 1;
                return Vec::new();
            }
            thread.deltas += 1;
        }
        thread.bytes += bytes;
        self.bytes += bytes;
        thread.messages.push(HeldMessage {
            opened,
            bytes,
            message,
        });
        let mut given_up = Vec::new();
        while self.bytes > HELD_BYTES {
            let Some((largest_id, largest)) = self
                .threads
                .iter_mut()
                .max_by_key(|(_, thread)| thread.bytes)
            else {
                break;
            };
            log::error!(
                "codex router: the hold for opening threads is full; giving up {} message(s), {} bytes, of thread {largest_id}",
                largest.messages.len(),
                largest.bytes
            );
            self.bytes -= largest.bytes;
            let lost = std::mem::replace(
                largest,
                HeldThread {
                    overflowed_at: Some(opened),
                    ..HeldThread::default()
                },
            );
            given_up.extend(lost.messages.into_iter().map(|held| held.message));
        }
        given_up
    }

    fn lost_messages_of(&self, thread_id: &str) -> bool {
        match self.threads.get(thread_id) {
            Some(thread) => thread.overflowed_at.is_some(),
            None => self.unheld_at.is_some(),
        }
    }

    fn take(&mut self, thread_id: &str) -> Option<HeldThread> {
        let thread = self.threads.remove(thread_id)?;
        self.bytes -= thread.bytes;
        Some(thread)
    }

    fn end_before(&mut self, oldest: u64) -> Vec<Value> {
        let mut ended = Vec::new();
        self.unheld_at = self.unheld_at.filter(|at| *at >= oldest);
        self.threads.retain(|_, thread| {
            let (stale, kept) = std::mem::take(&mut thread.messages)
                .into_iter()
                .partition::<Vec<_>, _>(|held| held.opened < oldest);
            thread.messages = kept;
            thread.bytes = thread.messages.iter().map(|held| held.bytes).sum();
            thread.deltas = thread
                .messages
                .iter()
                .filter(|held| is_delta(&held.message))
                .count();
            thread.overflowed_at = thread.overflowed_at.filter(|at| *at >= oldest);
            ended.extend(stale.into_iter().map(|held| held.message));
            !thread.messages.is_empty() || thread.overflowed_at.is_some()
        });
        self.bytes = self.threads.values().map(|thread| thread.bytes).sum();
        ended
    }
}

fn serialized_len(message: &Value) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, written: &[u8]) -> std::io::Result<usize> {
            self.0 += written.len();
            Ok(written.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    let _ = serde_json::to_writer(&mut count, message);
    count.0
}

fn is_delta(message: &Value) -> bool {
    message
        .get("method")
        .and_then(Value::as_str)
        .is_some_and(|method| method.to_ascii_lowercase().ends_with("delta"))
}

fn expects_response(message: &Value) -> bool {
    message.get("id").is_some()
        && message.get("result").is_none()
        && message.get("error").is_none()
        && message.get("method").and_then(Value::as_str).is_some()
}

pub struct ThreadRouter {
    client: Arc<AppServerClient>,
    routes: Mutex<Routes>,
    scoped: ScopedHandler,
}

impl ThreadRouter {
    pub fn start(
        client: Arc<AppServerClient>,
        scoped: impl Fn(&AppServerClient, &Value) -> Scoped + Send + Sync + 'static,
        closed: impl FnOnce() + Send + 'static,
    ) -> Arc<Self> {
        let router = Self::new(client, scoped);
        router.dispatch(closed);
        router
    }

    pub fn start_owned(
        client: Arc<AppServerClient>,
        scoped: impl Fn(&AppServerClient, &Value) -> Scoped + Send + Sync + 'static,
    ) -> (Arc<Self>, Receiver<Value>) {
        let (owner, events) = unbounded();
        let router = Self::new(client, scoped);
        router.routes.lock().unwrap().owner = Some(owner);
        router.dispatch(|| {});
        (router, events)
    }

    pub fn dispatch(self: &Arc<Self>, closed: impl FnOnce() + Send + 'static) {
        {
            let mut routes = self.routes.lock().unwrap();
            assert!(
                !routes.dispatched,
                "a Codex thread router has exactly one dispatcher"
            );
            routes.dispatched = true;
        }
        let notifications = self.client.notifications();
        let dispatcher = self.clone();
        thread::spawn(move || {
            for message in notifications.iter() {
                dispatcher.deliver(message);
            }
            dispatcher.close();
            closed();
        });
    }

    pub fn new(
        client: Arc<AppServerClient>,
        scoped: impl Fn(&AppServerClient, &Value) -> Scoped + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            client,
            routes: Mutex::new(Routes::default()),
            scoped: Box::new(scoped),
        })
    }

    pub fn client(&self) -> Arc<AppServerClient> {
        self.client.clone()
    }

    pub fn register(
        self: &Arc<Self>,
        thread_id: &str,
    ) -> Result<(Receiver<Value>, ThreadRoute), RouteRefused> {
        let (receiver, owner) = self.route(thread_id)?;
        let route = ThreadRoute {
            router: self.clone(),
            thread_id: thread_id.to_string(),
            owner,
        };
        Ok((receiver, route))
    }

    pub fn route(&self, thread_id: &str) -> Result<(Receiver<Value>, RouteOwner), RouteRefused> {
        let (sender, receiver) = unbounded();
        let mut routes = self.routes.lock().unwrap();
        if routes.senders.contains_key(thread_id) {
            return Err(RouteRefused::Taken(RouteTaken {
                thread_id: thread_id.to_string(),
            }));
        }
        if !routes.closed && routes.held.lost_messages_of(thread_id) {
            return Err(RouteRefused::HoldOverflowed {
                thread_id: thread_id.to_string(),
            });
        }
        routes.issued += 1;
        let owner = RouteOwner(routes.issued);
        if !routes.closed {
            let progress = self.client.thread_progress();
            progress.touch(thread_id);
            if let Some(held) = routes.held.take(thread_id) {
                if held.dropped_deltas > 0 {
                    log::warn!(
                        "codex router: thread {thread_id} opened with {} held delta(s) shed",
                        held.dropped_deltas
                    );
                }
                for HeldMessage { message, .. } in held.messages {
                    progress.note(thread_id, &message);
                    let _ = sender.send(message);
                }
            }
            routes
                .senders
                .insert(thread_id.to_string(), Route { owner, sender });
        }
        Ok((receiver, owner))
    }

    // WHY: an active goal starts a turn as soon as its thread is started or resumed, before
    // the caller can know the thread's id and route it.
    pub fn hold_unrouted(self: &Arc<Self>, known_thread: Option<&str>) -> UnroutedHold {
        let (opening, earlier) = {
            let mut routes = self.routes.lock().unwrap();
            routes.opened += 1;
            let opening = routes.opened;
            routes.openings.insert(opening);
            let earlier = known_thread.and_then(|thread| routes.held.take(thread));
            (opening, earlier)
        };
        if let Some(earlier) = earlier {
            self.discard(earlier.messages.into_iter().map(|held| held.message));
        }
        UnroutedHold {
            router: self.clone(),
            opening,
        }
    }

    fn end_hold(&self, opening: u64) {
        let ended = {
            let mut routes = self.routes.lock().unwrap();
            routes.openings.remove(&opening);
            let oldest = routes.openings.first().copied().unwrap_or(u64::MAX);
            routes.held.end_before(oldest)
        };
        self.discard(ended);
    }

    fn discard(&self, messages: impl IntoIterator<Item = Value>) {
        for message in messages {
            if expects_response(&message) {
                self.decline(&message, "pooled call thread no longer active");
            }
        }
    }

    pub fn deregister(&self, thread_id: &str, owner: RouteOwner) -> bool {
        let mut routes = self.routes.lock().unwrap();
        if routes
            .senders
            .get(thread_id)
            .is_some_and(|route| route.owner == owner)
        {
            routes.senders.remove(thread_id);
            self.client.thread_progress().forget(thread_id);
            return true;
        }
        false
    }

    pub fn owner_of(&self, thread_id: &str) -> Option<RouteOwner> {
        self.routes
            .lock()
            .unwrap()
            .senders
            .get(thread_id)
            .map(|route| route.owner)
    }

    pub fn routed_count(&self) -> usize {
        self.routes.lock().unwrap().senders.len()
    }

    pub fn is_routed(&self, thread_id: &str) -> bool {
        self.routes.lock().unwrap().senders.contains_key(thread_id)
    }

    pub fn is_closed(&self) -> bool {
        self.routes.lock().unwrap().closed
    }

    pub fn close_if_idle(&self) -> bool {
        let mut routes = self.routes.lock().unwrap();
        if routes.closed || !routes.senders.is_empty() || routes.owner.is_some() {
            return false;
        }
        routes.closed = true;
        true
    }

    pub fn close(&self) {
        let mut routes = self.routes.lock().unwrap();
        routes.closed = true;
        routes.senders.clear();
        routes.held = Held::default();
        routes.owner = None;
    }

    pub fn deliver(&self, message: Value) {
        let expects_response = expects_response(&message);
        let Some(thread_id) = message
            .pointer("/params/threadId")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            if (self.scoped)(&self.client, &message) == Scoped::Passed {
                if let Some(message) = self.to_owner(message) {
                    if expects_response {
                        self.decline(&message, "unsupported pool-scoped request");
                    }
                }
            }
            return;
        };
        {
            let mut routes = self.routes.lock().unwrap();
            if routes.owner.is_some() || routes.senders.contains_key(&thread_id) {
                self.client.thread_progress().note(&thread_id, &message);
            }
            if let Some(route) = routes.senders.get(&thread_id) {
                let _ = route.sender.send(message);
                return;
            }
            if routes.owner.is_none() && !routes.closed && !routes.openings.is_empty() {
                let opened = routes.opened;
                let given_up = routes.held.hold(&thread_id, opened, message);
                drop(routes);
                self.discard(given_up);
                return;
            }
        }
        let Some(message) = self.to_owner(message) else {
            return;
        };
        if expects_response {
            self.decline(&message, "pooled call thread no longer active");
        }
        log::debug!("codex router: dropping a message for unknown thread {thread_id}");
    }

    fn to_owner(&self, message: Value) -> Option<Value> {
        let owner = self.routes.lock().unwrap().owner.clone();
        match owner {
            Some(owner) => {
                let _ = owner.send(message);
                None
            }
            None => Some(message),
        }
    }

    fn decline(&self, request: &Value, reason: &str) {
        if let Some(id) = request.get("id") {
            if let Err(error) = self.client.respond_error(id, DECLINED, reason) {
                log::debug!("codex router: could not decline a request: {error}");
            }
        }
    }
}

#[must_use = "messages for a thread being opened are held only while this lives"]
pub struct UnroutedHold {
    router: Arc<ThreadRouter>,
    opening: u64,
}

impl Drop for UnroutedHold {
    fn drop(&mut self) {
        self.router.end_hold(self.opening);
    }
}

pub struct ThreadRoute {
    router: Arc<ThreadRouter>,
    thread_id: String,
    owner: RouteOwner,
}

impl ThreadRoute {
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    pub fn owner(&self) -> RouteOwner {
        self.owner
    }
}

impl Drop for ThreadRoute {
    fn drop(&mut self) {
        self.router.deregister(&self.thread_id, self.owner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Duration;

    use serde_json::json;

    fn scripted() -> (Arc<AppServerClient>, Arc<Mutex<Vec<Value>>>) {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let client = AppServerClient::for_test_scripted(Vec::new(), sent.clone());
        (Arc::new(client), sent)
    }

    fn passing(_: &AppServerClient, _: &Value) -> Scoped {
        Scoped::Passed
    }

    fn notification(thread_id: &str, method: &str) -> Value {
        json!({ "method": method, "params": { "threadId": thread_id } })
    }

    fn errors(sent: &Mutex<Vec<Value>>) -> Vec<(Value, String)> {
        sent.lock()
            .unwrap()
            .iter()
            .filter_map(|message| {
                let message_text = message.pointer("/error/message")?.as_str()?;
                Some((message["id"].clone(), message_text.to_string()))
            })
            .collect()
    }

    #[test]
    fn each_thread_receives_only_its_own_messages() {
        let (client, _) = scripted();
        let router = ThreadRouter::new(client, passing);
        let (rx_a, _a) = router.register("thread-a").unwrap();
        let (rx_b, _b) = router.register("thread-b").unwrap();

        router.deliver(notification("thread-a", "item/agentMessage/delta"));
        router.deliver(notification("thread-b", "turn/completed"));
        router.deliver(notification("thread-a", "turn/completed"));

        let methods = |rx: &Receiver<Value>| -> Vec<String> {
            rx.try_iter()
                .map(|message| message["method"].as_str().unwrap().to_string())
                .collect()
        };
        assert_eq!(
            methods(&rx_a),
            ["item/agentMessage/delta", "turn/completed"]
        );
        assert_eq!(methods(&rx_b), ["turn/completed"]);
    }

    #[test]
    fn a_message_for_an_unknown_thread_is_dropped_and_a_request_declined() {
        let (client, sent) = scripted();
        let router = ThreadRouter::new(client, passing);
        let (rx, _route) = router.register("thread-live").unwrap();

        router.deliver(notification("thread-gone", "turn/completed"));
        router.deliver(json!({
            "id": 4,
            "method": "item/commandExecution/requestApproval",
            "params": { "threadId": "thread-gone" },
        }));

        assert!(rx.try_recv().is_err(), "a live thread sees none of it");
        assert_eq!(
            errors(&sent),
            [(json!(4), "pooled call thread no longer active".to_string())]
        );
    }

    fn methods(rx: &Receiver<Value>) -> Vec<String> {
        rx.try_iter()
            .map(|message| message["method"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn a_thread_being_opened_receives_what_arrived_before_its_route() {
        let (client, sent) = scripted();
        let router = ThreadRouter::new(client, passing);
        router.deliver(notification("thread-a", "turn/before"));
        let hold = router.hold_unrouted(None);
        router.deliver(notification("thread-a", "turn/started"));
        router.deliver(json!({
            "id": 7, "method": "mcpServer/elicitation/request", "params": {"threadId": "thread-a"},
        }));
        let (rx, _route) = router.register("thread-a").unwrap();
        router.deliver(notification("thread-a", "turn/completed"));
        drop(hold);

        assert_eq!(
            methods(&rx),
            [
                "turn/started",
                "mcpServer/elicitation/request",
                "turn/completed"
            ]
        );
        assert!(errors(&sent).is_empty(), "a held request is not declined");
    }

    #[test]
    fn a_hold_ends_with_its_opening_and_never_replays_an_earlier_attachments_tail() {
        let (client, sent) = scripted();
        let router = ThreadRouter::new(client, passing);
        let other = router.hold_unrouted(None);
        router.deliver(notification("thread-a", "turn/aborted"));
        router.deliver(json!({
            "id": 8, "method": "mcpServer/elicitation/request", "params": {"threadId": "thread-a"},
        }));
        let reopened = router.hold_unrouted(Some("thread-a"));
        assert_eq!(errors(&sent).len(), 1, "the earlier request is declined");
        router.deliver(notification("thread-b", "turn/started"));
        drop(other);
        let (a, _a) = router.register("thread-a").unwrap();
        assert!(methods(&a).is_empty());
        let (b, _b) = router.register("thread-b").unwrap();
        assert_eq!(
            methods(&b),
            ["turn/started"],
            "a later opening still holds it"
        );

        router.deliver(notification("thread-c", "turn/started"));
        drop(reopened);
        router.deliver(notification("thread-c", "turn/completed"));
        let (c, _c) = router.register("thread-c").unwrap();
        assert!(methods(&c).is_empty());
    }

    #[test]
    fn a_full_hold_sheds_only_deltas() {
        let (client, _) = scripted();
        let router = ThreadRouter::new(client, passing);
        let _hold = router.hold_unrouted(None);
        router.deliver(notification("thread-a", "turn/started"));
        for _ in 0..HELD_DELTAS_PER_THREAD + 5 {
            router.deliver(notification("thread-a", "item/agentMessage/delta"));
        }
        router.deliver(notification("thread-a", "item/completed"));
        router.deliver(notification("thread-a", "turn/completed"));
        let (rx, _route) = router.register("thread-a").unwrap();
        let received = methods(&rx);
        assert_eq!(received.len(), HELD_DELTAS_PER_THREAD + 3);
        assert_eq!(received[0], "turn/started");
        assert_eq!(
            received[received.len() - 2..],
            ["item/completed", "turn/completed"]
        );
    }

    fn overflowed(router: &Arc<ThreadRouter>, thread_id: &str) -> bool {
        matches!(
            router.register(thread_id).err(),
            Some(RouteRefused::HoldOverflowed { thread_id: lost }) if lost == thread_id
        )
    }

    #[test]
    fn a_full_hold_gives_up_the_largest_thread_and_refuses_only_its_route() {
        let (client, sent) = scripted();
        let router = ThreadRouter::new(client, passing);
        let hold = router.hold_unrouted(None);
        let big = || {
            json!({"method": "item/completed", "params": {
                "threadId": "thread-busy", "item": {"text": "x".repeat(HELD_BYTES / 2)}
            }})
        };
        router.deliver(notification("thread-a", "turn/started"));
        router.deliver(json!({
            "id": 9, "method": "mcpServer/elicitation/request", "params": {"threadId": "thread-busy"},
        }));
        router.deliver(big());
        assert!(errors(&sent).is_empty());
        router.deliver(big());
        assert_eq!(errors(&sent).len(), 1, "a request given up is declined");
        for _ in 0..4 {
            router.deliver(big());
        }
        assert!(router.routes.lock().unwrap().held.bytes < HELD_BYTES / 2);
        router.deliver(notification("thread-a", "turn/completed"));

        assert!(overflowed(&router, "thread-busy"));
        let (a, _a) = router.register("thread-a").unwrap();
        assert_eq!(methods(&a), ["turn/started", "turn/completed"]);
        drop(hold);
        assert_eq!(router.routes.lock().unwrap().held.bytes, 0);
        assert!(router.register("thread-busy").is_ok());
    }

    #[test]
    fn threads_past_the_limit_are_refused_until_the_hold_ends() {
        let (client, _) = scripted();
        let router = ThreadRouter::new(client, passing);
        let hold = router.hold_unrouted(None);
        for n in 0..=HELD_THREADS {
            router.deliver(notification(&format!("thread-{n}"), "turn/started"));
        }
        assert_eq!(
            router.routes.lock().unwrap().held.threads.len(),
            HELD_THREADS
        );
        assert!(overflowed(&router, &format!("thread-{HELD_THREADS}")));
        let (first, _first) = router.register("thread-0").unwrap();
        assert_eq!(methods(&first), ["turn/started"]);
        router.deliver(notification(
            &format!("thread-{HELD_THREADS}"),
            "turn/completed",
        ));
        assert!(
            overflowed(&router, &format!("thread-{HELD_THREADS}")),
            "a freed slot does not hide what was lost"
        );
        drop(hold);
        assert!(router.register(&format!("thread-{HELD_THREADS}")).is_ok());
    }

    #[test]
    fn closing_disconnects_every_receiver_and_later_registrations() {
        let (client, _) = scripted();
        let router = ThreadRouter::new(client, passing);
        let (rx_a, a) = router.register("thread-a").unwrap();
        let (rx_b, _b) = router.register("thread-b").unwrap();

        router.close();

        assert!(matches!(rx_a.recv(), Err(crossbeam_channel::RecvError)));
        assert!(matches!(rx_b.recv(), Err(crossbeam_channel::RecvError)));
        let (late, _late) = router.register("thread-late").unwrap();
        assert!(
            matches!(late.recv(), Err(crossbeam_channel::RecvError)),
            "a thread registered on a dead server never waits on it"
        );
        assert!(
            !router.deregister("thread-a", a.owner()),
            "the death already removed it"
        );
    }

    #[test]
    fn a_live_route_is_never_replaced_and_only_its_owner_removes_it() {
        let (client, _) = scripted();
        let router = ThreadRouter::new(client, passing);
        let (_old_rx, old) = router.register("thread-a").unwrap();
        assert_eq!(
            router.register("thread-a").err(),
            Some(RouteRefused::Taken(RouteTaken {
                thread_id: "thread-a".to_string()
            })),
            "a live owner keeps its route"
        );
        let old_owner = old.owner();
        drop(old);

        let (new_rx, new) = router.register("thread-a").unwrap();
        assert_ne!(new.owner(), old_owner, "each route has its own generation");
        assert!(
            !router.deregister("thread-a", old_owner),
            "the stale owner cannot remove its successor"
        );
        router.deliver(notification("thread-a", "turn/started"));
        assert_eq!(
            new_rx.try_recv().unwrap()["method"],
            "turn/started",
            "the new owner still receives the thread"
        );
        assert_eq!(router.owner_of("thread-a"), Some(new.owner()));
    }

    #[test]
    fn dropping_a_route_deregisters_its_thread() {
        let (client, _) = scripted();
        let router = ThreadRouter::new(client, passing);
        let (rx, route) = router.register("thread-a").unwrap();
        assert!(router.is_routed("thread-a"));
        assert_eq!(route.thread_id(), "thread-a");

        drop(route);

        assert!(!router.is_routed("thread-a"));
        assert!(matches!(rx.recv(), Err(crossbeam_channel::RecvError)));
    }

    #[test]
    fn a_scoped_request_is_answered_by_the_owner_or_declined() {
        let (client, sent) = scripted();
        let router = ThreadRouter::new(client, |client, message| {
            if message["method"] == "account/chatgptAuthTokens/refresh" {
                let _ = client.respond(&message["id"], json!({"ok": true}));
                Scoped::Answered
            } else {
                Scoped::Passed
            }
        });

        router
            .deliver(json!({"id": 1, "method": "account/chatgptAuthTokens/refresh", "params": {}}));
        router.deliver(json!({"id": 2, "method": "account/somethingElse", "params": {}}));
        router.deliver(json!({"method": "account/rateLimits/updated", "params": {}}));

        let sent = sent.lock().unwrap();
        assert_eq!(
            sent.len(),
            2,
            "one answer, one decline, nothing for the notification"
        );
        assert_eq!(sent[0]["id"], 1);
        assert_eq!(sent[0]["result"], json!({"ok": true}));
        assert_eq!(sent[1]["id"], 2);
        assert_eq!(
            sent[1]["error"]["message"],
            "unsupported pool-scoped request"
        );
    }

    #[test]
    fn an_owned_router_hands_its_owner_everything_its_handler_leaves() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let (client, server) = AppServerClient::for_test_with_notifications(
            |_| Err("no requests".to_string()),
            sent.clone(),
        );
        let (router, events) = ThreadRouter::start_owned(Arc::new(client), |client, message| {
            if message["method"] == "account/chatgptAuthTokens/refresh" {
                let _ = client.respond(&message["id"], json!({"ok": true}));
                Scoped::Answered
            } else {
                Scoped::Passed
            }
        });

        server
            .send(json!({"method": "thread/started", "params": {"threadId": "thread-a"}}))
            .unwrap();
        server
            .send(json!({"id": 0, "method": "account/chatgptAuthTokens/refresh", "params": {}}))
            .unwrap();
        server
            .send(json!({"method": "account/rateLimits/updated", "params": {}}))
            .unwrap();
        server
            .send(json!({"id": 1, "method": "account/somethingElse", "params": {}}))
            .unwrap();
        server
            .send(
                json!({"id": 2, "method": "item/commandExecution/requestApproval",
                "params": {"threadId": "thread-a"}}),
            )
            .unwrap();

        let methods: Vec<Value> = (0..4)
            .map(|_| events.recv_timeout(Duration::from_secs(5)).unwrap()["method"].clone())
            .collect();
        assert_eq!(
            methods,
            [
                "thread/started",
                "account/rateLimits/updated",
                "account/somethingElse",
                "item/commandExecution/requestApproval"
            ]
        );
        let sent = sent.lock().unwrap().clone();
        assert_eq!(
            sent.len(),
            1,
            "the owner's requests are not declined: {sent:?}"
        );
        assert_eq!(sent[0]["id"], 0);
        assert!(!router.close_if_idle(), "an owned router is never idle");

        drop(server);
        assert!(matches!(
            events.recv_timeout(Duration::from_secs(5)),
            Err(crossbeam_channel::RecvTimeoutError::Disconnected)
        ));
        assert!(router.is_closed());
    }

    #[test]
    fn the_dispatcher_routes_then_closes_routes_before_telling_the_owner() {
        let (client, server) = AppServerClient::for_test_with_notifications(
            |_| Err("no requests".to_string()),
            Arc::new(Mutex::new(Vec::new())),
        );
        let (told_tx, told_rx) = unbounded();
        let router = ThreadRouter::start(Arc::new(client), passing, move || {
            told_tx.send(()).unwrap();
        });
        let (rx, _route) = router.register("thread-a").unwrap();

        server
            .send(notification("thread-a", "turn/completed"))
            .unwrap();
        let routed = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(routed["method"], "turn/completed");

        drop(server);
        told_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            matches!(
                rx.try_recv(),
                Err(crossbeam_channel::TryRecvError::Disconnected)
            ),
            "every route is closed by the time the owner hears"
        );
    }
}
