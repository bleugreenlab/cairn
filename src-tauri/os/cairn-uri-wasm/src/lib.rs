use cairn_uri::ThreadHome;

use cairn_uri::{delegate_thread_descendant, parse_uri, CairnResource, LabelContext};
use wasm_bindgen::prelude::*;

pub fn resolve(uri: &str) -> Option<CairnResource> {
    delegate_thread_descendant(parse_uri(uri)?).ok()
}

#[wasm_bindgen]
pub fn parse(uri: &str) -> Option<String> {
    resolve(uri)
        .map(|resource| serde_json::to_string(&resource).expect("a resource always serializes"))
}

pub fn label_with(uri: &str, ctx_json: Option<&str>) -> Result<Option<String>, String> {
    let ctx: LabelContext = match ctx_json {
        Some(json) => serde_json::from_str(json).map_err(|error| error.to_string())?,
        None => LabelContext::default(),
    };
    Ok(resolve(uri).map(|resource| resource.label(&ctx)))
}

#[wasm_bindgen]
pub fn label(uri: &str, ctx_json: Option<String>) -> Result<Option<String>, JsError> {
    label_with(uri, ctx_json.as_deref()).map_err(|error| JsError::new(&error))
}

#[wasm_bindgen]
pub fn surface(uri: &str) -> Option<String> {
    resolve(uri).map(|resource| {
        serde_json::to_string(&resource.surface()).expect("a surface always serializes")
    })
}

#[wasm_bindgen]
pub fn canonical(uri: &str) -> Option<String> {
    resolve(uri).map(|resource| resource.to_uri())
}

#[wasm_bindgen(js_name = threadHome)]
pub fn thread_home(uri: &str) -> Option<String> {
    let home = cairn_uri::owning_thread_home(&resolve(uri)?)?;
    Some(serde_json::to_string(&home).expect("a home always serializes"))
}

#[wasm_bindgen]
pub fn home(uri: &str) -> Option<String> {
    cairn_uri::owning_home(uri)
}

#[wasm_bindgen(js_name = threadUri)]
pub fn thread_uri(project: &str, home_json: &str) -> Result<String, JsError> {
    thread_uri_with(project, home_json).map_err(|error| JsError::new(&error))
}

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

#[wasm_bindgen(js_name = parseQuery)]
pub fn parse_query(query: &str, keys_json: &str) -> Result<String, JsError> {
    parse_query_with(query, keys_json).map_err(|error| JsError::new(&error))
}

pub fn parse_query_with(query: &str, keys_json: &str) -> Result<String, String> {
    let keys: Vec<String> = serde_json::from_str(keys_json).map_err(|error| error.to_string())?;
    let params =
        cairn_uri::query::parse_query_params(query, |key| keys.iter().any(|known| known == key))?;
    serde_json::to_string(&params).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests;
