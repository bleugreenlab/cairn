//! The cairn:// URI grammar as the frontend calls it (tenet 1435).
//!
//! String-based functions cross the boundary, so the module
//! needs no JS-object bindings and never deserializes a resource:
//!
//! - [`parse`]: what the URI addresses, after thread delegation, as JSON
//!   `{"kind": <ResourceKind slug>, ...fields}`, the `serde` form of
//!   `cairn_uri::CairnResource`.
//! - [`label`]: its condensed label, `CairnResource::label`.
//! - [`surface`]: the view it opens, as JSON `{"surface": <name>, ...fields}`,
//!   the `serde` form of `cairn_uri::Surface`.
//! - [`canonical`]: the one spelling of what it addresses, `to_uri()` of the
//!   resolved resource, so two spellings of one address compare equal.
//!
//! `parseQuery(query, keys_json)` separately parses ordered query parameters,
//! returning JSON or throwing for malformed key JSON or query escapes.
//!
//! The address functions return `undefined` for an address that names nothing. The frontend
//! builds most URIs from typed fields itself, so there is no JSON-to-URI export
//! for a resource: deserializing one was most of the module's size. `canonical`
//! takes a URI string, not a resource, and `to_uri` is already linked for
//! `Surface::Read`, so it costs the module almost nothing. The one builder is
//! [`thread_uri`]: a child thread's segment sits in its parent's path, and
//! that placement is the grammar's to spell, not the frontend's.

use cairn_uri::ThreadHome;

use cairn_uri::{delegate_thread_descendant, parse_uri, CairnResource, LabelContext};
use wasm_bindgen::prelude::*;

/// What `uri` addresses, after thread delegation. `None` when it names
/// nothing: unparseable, or a thread sub-path the resolver refuses (a retired
/// surface, or a branch-shaped segment under a thread).
pub fn resolve(uri: &str) -> Option<CairnResource> {
    delegate_thread_descendant(parse_uri(uri)?).ok()
}

/// [`resolve`] as JSON, or `undefined` in JS.
#[wasm_bindgen]
pub fn parse(uri: &str) -> Option<String> {
    resolve(uri)
        .map(|resource| serde_json::to_string(&resource).expect("a resource always serializes"))
}

/// [`label`] without the JS error type, so native callers (the fixture, the
/// tests) run exactly what the module runs. `Err` names a malformed context.
pub fn label_with(uri: &str, ctx_json: Option<&str>) -> Result<Option<String>, String> {
    let ctx: LabelContext = match ctx_json {
        Some(json) => serde_json::from_str(json).map_err(|error| error.to_string())?,
        None => LabelContext::default(),
    };
    Ok(resolve(uri).map(|resource| resource.label(&ctx)))
}

/// The condensed label of `uri`, or `undefined` when it names nothing.
/// `ctx_json` is `{"nodeLabel"?: string, "taskLabel"?: string}`, display
/// names for the job a node-family address names; malformed JSON throws.
#[wasm_bindgen]
pub fn label(uri: &str, ctx_json: Option<String>) -> Result<Option<String>, JsError> {
    label_with(uri, ctx_json.as_deref()).map_err(|error| JsError::new(&error))
}

/// The view `uri` opens, as JSON, or `undefined` when it names nothing.
#[wasm_bindgen]
pub fn surface(uri: &str) -> Option<String> {
    resolve(uri).map(|resource| {
        serde_json::to_string(&resource.surface()).expect("a surface always serializes")
    })
}

/// The canonical URI of what `uri` addresses, or `undefined` when it names
/// nothing. Lowercases the project and drops any query.
#[wasm_bindgen]
pub fn canonical(uri: &str) -> Option<String> {
    resolve(uri).map(|resource| resource.to_uri())
}

/// The thread `uri` belongs to (the thread, or anything its session or tasks
/// own) as JSON `{"name", "child"}`, or `undefined`. The frontend asks this
/// rather than reading a session's node coordinate, which only the grammar
/// interprets.
#[wasm_bindgen(js_name = threadHome)]
pub fn thread_home(uri: &str) -> Option<String> {
    let home = cairn_uri::owning_thread_home(&resolve(uri)?)?;
    Some(serde_json::to_string(&home).expect("a home always serializes"))
}

/// The agent home `uri` belongs to (its node, sub-agent task or thread) as a
/// canonical address, or `undefined` when no agent owns it: what `cairn:~`
/// names in text written there.
#[wasm_bindgen]
pub fn home(uri: &str) -> Option<String> {
    cairn_uri::owning_home(uri)
}

/// The canonical address of the thread at `home_json` in `project`, the
/// inverse of [`thread_home`]. `home_json` is `{"name", "child"}`; throws for
/// a malformed home or a name no thread could take.
#[wasm_bindgen(js_name = threadUri)]
pub fn thread_uri(project: &str, home_json: &str) -> Result<String, JsError> {
    thread_uri_with(project, home_json).map_err(|error| JsError::new(&error))
}

/// Native entry point for [`thread_uri`], without JavaScript error objects.
pub fn thread_uri_with(project: &str, home_json: &str) -> Result<String, String> {
    let home: ThreadHome = serde_json::from_str(home_json).map_err(|error| error.to_string())?;
    let home = match home.parts() {
        (name, None) => {
            cairn_uri::thread_name::validate_thread_name(name)?;
            home
        }
        (parent, Some(child)) => ThreadHome::parse_child(parent, child)?,
    };
    Ok(cairn_uri::build_thread_uri(project, &home))
}

/// Parse ordered query parameters with the caller's split vocabulary.
#[wasm_bindgen(js_name = parseQuery)]
pub fn parse_query(query: &str, keys_json: &str) -> Result<String, JsError> {
    parse_query_with(query, keys_json).map_err(|error| JsError::new(&error))
}

/// Native entry point for the same boundary, without JavaScript error objects.
pub fn parse_query_with(query: &str, keys_json: &str) -> Result<String, String> {
    let keys: Vec<String> = serde_json::from_str(keys_json).map_err(|error| error.to_string())?;
    let params =
        cairn_uri::query::parse_query_params(query, |key| keys.iter().any(|known| known == key))?;
    serde_json::to_string(&params).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests;
