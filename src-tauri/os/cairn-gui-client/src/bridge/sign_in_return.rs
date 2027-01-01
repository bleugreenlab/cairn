use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use cairn_common::remote_gui::SIGN_IN_RETURN;
use serde::Deserialize;
use serde_json::json;

use super::{json_response, refusal, same, Inner};

const MAX_RETURN: usize = 16 * 1024;
pub(super) const MAX_RETURNS: usize = 8;
const RETURN_TTL: Duration = Duration::from_secs(5 * 60);

pub(super) type Returns = Mutex<VecDeque<SignInReturn>>;

pub(super) struct SignInReturn {
    state: String,
    address: String,
    until: Instant,
}

impl Inner {
    // WHY: any page in the browser can send something here, so little is kept and each is released only
    // for the `state` the window's own sign-in chose.
    fn keep_return(&self, query: &str) {
        let state = url::form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == "state")
            .map(|(_, value)| value.into_owned());
        let Some(state) = state.filter(|_| query.len() <= MAX_RETURN) else {
            return;
        };
        let mut returns = self.returns.lock().unwrap();
        returns.retain(|kept| kept.state != state && kept.until > Instant::now());
        if returns.len() >= MAX_RETURNS {
            returns.pop_front();
        }
        returns.push_back(SignInReturn {
            address: format!("{}{SIGN_IN_RETURN}?{query}", self.origin),
            state,
            until: Instant::now() + RETURN_TTL,
        });
    }

    fn take_return(&self, state: &str) -> Option<String> {
        let mut returns = self.returns.lock().unwrap();
        returns.retain(|kept| kept.until > Instant::now());
        let at = returns.iter().position(|kept| same(&kept.state, state))?;
        returns.remove(at).map(|kept| kept.address)
    }
}

// WHY: a browser arrives here with a sign-in's code in its address and no session. The code is kept for
// the window that is waiting for it, and the browser is sent on at once to the same page without it. The
// page reads, runs and loads nothing.
pub(super) async fn arrive(State(inner): State<Arc<Inner>>, uri: Uri) -> Response {
    if let Some(query) = uri.query() {
        inner.keep_return(query);
        return (
            StatusCode::SEE_OTHER,
            [
                ("location", SIGN_IN_RETURN),
                ("cache-control", "no-store"),
                ("referrer-policy", "no-referrer"),
            ],
        )
            .into_response();
    }
    (
        [
            ("content-type", "text/html; charset=utf-8"),
            (
                "content-security-policy",
                "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'",
            ),
            ("cache-control", "no-store"),
            ("referrer-policy", "no-referrer"),
        ],
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>Cairn sign-in</title>\
         <style>body{font:16px system-ui;margin:20vh auto;max-width:32rem;padding:0 1rem;color-scheme:light dark}</style>\
         </head><body><h1>Back to Cairn</h1>\
         <p>Cairn is finishing the sign-in. You can close this page.</p></body></html>",
    )
        .into_response()
}

pub(super) async fn take(State(inner): State<Arc<Inner>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    if let Err(refused) = inner.page_call(&parts.headers) {
        return refused;
    }
    #[derive(Deserialize)]
    struct Wanted {
        state: String,
    }
    let wanted = axum::body::to_bytes(body, MAX_RETURN)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Wanted>(&bytes).ok());
    let Some(wanted) = wanted else {
        return refusal(StatusCode::BAD_REQUEST, "expected {state}");
    };
    json_response(
        StatusCode::OK,
        json!({ "address": inner.take_return(&wanted.state) }),
    )
}
