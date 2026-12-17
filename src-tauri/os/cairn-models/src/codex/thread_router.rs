use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread;

use crossbeam_channel::{unbounded, Receiver, Sender};
use serde_json::Value;

use crate::codex::app_server::AppServerClient;

const DECLINED: i32 = -32601;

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
    ) -> Result<(Receiver<Value>, ThreadRoute), RouteTaken> {
        let (receiver, owner) = self.route(thread_id)?;
        let route = ThreadRoute {
            router: self.clone(),
            thread_id: thread_id.to_string(),
            owner,
        };
        Ok((receiver, route))
    }

    pub fn route(&self, thread_id: &str) -> Result<(Receiver<Value>, RouteOwner), RouteTaken> {
        let (sender, receiver) = unbounded();
        let mut routes = self.routes.lock().unwrap();
        if routes.senders.contains_key(thread_id) {
            return Err(RouteTaken {
                thread_id: thread_id.to_string(),
            });
        }
        routes.issued += 1;
        let owner = RouteOwner(routes.issued);
        if !routes.closed {
            routes
                .senders
                .insert(thread_id.to_string(), Route { owner, sender });
        }
        Ok((receiver, owner))
    }

    pub fn deregister(&self, thread_id: &str, owner: RouteOwner) -> bool {
        let mut routes = self.routes.lock().unwrap();
        if routes
            .senders
            .get(thread_id)
            .is_some_and(|route| route.owner == owner)
        {
            routes.senders.remove(thread_id);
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
        routes.owner = None;
    }

    pub fn deliver(&self, message: Value) {
        let expects_response = message.get("id").is_some()
            && message.get("result").is_none()
            && message.get("error").is_none()
            && message.get("method").and_then(Value::as_str).is_some();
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
        let sender = self
            .routes
            .lock()
            .unwrap()
            .senders
            .get(&thread_id)
            .map(|route| route.sender.clone());
        match sender {
            Some(sender) => {
                let _ = sender.send(message);
            }
            None => {
                let Some(message) = self.to_owner(message) else {
                    return;
                };
                if expects_response {
                    self.decline(&message, "pooled call thread no longer active");
                }
                log::debug!("codex router: dropping a message for unknown thread {thread_id}");
            }
        }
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
            Some(RouteTaken {
                thread_id: "thread-a".to_string()
            }),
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
