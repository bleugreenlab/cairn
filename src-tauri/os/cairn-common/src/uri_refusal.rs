//! What a refused `cairn://` address answers with: the sentence a reader sees
//! and the typed data a script branches on.
//!
//! The classification is `cairn_uri::classify_uri`'s. This module adds the one
//! fact the grammar crate cannot know, which build is answering, because an
//! address this build does not have is most often version skew: a newer
//! client talking to an older runner. Naming the runner's version and build
//! there turns a diagnosis round into one sentence.

use std::sync::OnceLock;

use cairn_uri::{UnknownSegment, UriRefusal};

/// `Cairn <version>, build <content id>` for the running executable, computed
/// once per process.
pub fn runner_identity() -> &'static str {
    static IDENTITY: OnceLock<String> = OnceLock::new();
    IDENTITY.get_or_init(|| {
        let build = crate::build_identity::current_executable_build_id()
            .unwrap_or_else(|_| "unknown".to_string());
        format!("Cairn {}, build {build}", env!("CARGO_PKG_VERSION"))
    })
}

/// The refusal text for `uri`, which the grammar refused for `refusal`.
pub fn refusal_message(uri: &str, refusal: &UriRefusal) -> String {
    cairn_uri::task_home_refusal(uri).unwrap_or_else(|| message_as(uri, refusal, runner_identity()))
}

fn message_as(uri: &str, refusal: &UriRefusal, runner: &str) -> String {
    match refusal {
        UriRefusal::Malformed(fault) => format!("Malformed cairn address `{uri}`: {fault}."),
        UriRefusal::Unknown(unknown) => unknown_message(unknown, runner),
    }
}

fn unknown_message(unknown: &UnknownSegment, runner: &str) -> String {
    let mut text = format!(
        "This runner ({runner}) has no `{}` resource.",
        unknown.address()
    );
    if let Some(nearest) = &unknown.nearest {
        text.push_str(&format!(" Did you mean `{}`?", unknown.address_of(nearest)));
    }
    text.push_str(
        " If the address came from a newer client, this runner may be older than the client; \
         rebuild or update it.",
    );
    if unknown.known.is_empty() {
        text.push_str(&format!(
            " Nothing is addressable beneath `{}`.",
            unknown.parent
        ));
    } else if unknown.is_family() {
        text.push_str(&format!(" Known families: {}.", unknown.known.join(", ")));
    } else {
        text.push_str(&format!(
            " Known under `{}`: {}.",
            unknown.parent,
            unknown.known.join(", ")
        ));
    }
    text
}

/// The refusal as typed data, for a transport that carries structure beside
/// the text (an MCP error's `data`). `refusal` is `malformed` or
/// `unknown_resource`, so a caller can tell skew from a garbled address
/// without reading the sentence.
pub fn refusal_data(refusal: &UriRefusal) -> serde_json::Value {
    match refusal {
        UriRefusal::Malformed(fault) => serde_json::json!({
            "refusal": "malformed",
            "fault": fault.to_string(),
        }),
        UriRefusal::Unknown(unknown) => serde_json::json!({
            "refusal": "unknown_resource",
            "parent": unknown.parent,
            "segment": unknown.segment,
            "known": unknown.known,
            "nearest": unknown.nearest,
            "runner": runner_identity(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_uri::classify_uri;

    #[test]
    fn a_task_owned_tool_address_points_to_the_node_catalog() {
        let uri = "cairn://p/cairn/42/1/builder/task/probe/tools/check";
        let refusal = classify_uri(uri).unwrap_err();
        assert!(refusal_message(uri, &refusal).contains("cairn://p/cairn/42/1/builder/tools/check"));
    }

    #[test]
    fn the_typed_data_tells_skew_from_a_garbled_address() {
        let unknown = refusal_data(&classify_uri("cairn://modles").unwrap_err());
        assert_eq!(unknown["refusal"], "unknown_resource");
        assert_eq!(unknown["segment"], "modles");
        assert_eq!(unknown["nearest"], "models");

        let malformed = refusal_data(&classify_uri("cairn://posts//1").unwrap_err());
        assert_eq!(malformed["refusal"], "malformed");
    }
}
