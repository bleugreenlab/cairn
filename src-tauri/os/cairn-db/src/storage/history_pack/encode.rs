use base64::Engine;
use serde_json::{json, Map, Value as Json};
use turso::Value;

use crate::models::Event;
use crate::storage::events::Reconstruction;

pub const RECONSTRUCTED_COLUMNS: [&str; 2] = ["data", "data_blob"];

pub fn json_value(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Integer(n) => Json::from(*n),
        Value::Real(n) => serde_json::Number::from_f64(*n)
            .map(Json::Number)
            .unwrap_or(Json::Null),
        Value::Text(text) => Json::String(text.clone()),
        Value::Blob(bytes) => Json::String(base64::engine::general_purpose::STANDARD.encode(bytes)),
    }
}

pub fn stored_value(value: &Json, decl_type: &str) -> Value {
    match value {
        Json::Null => Value::Null,
        Json::Bool(flag) => Value::Integer(i64::from(*flag)),
        Json::Number(number) => match number.as_i64() {
            Some(integer) => Value::Integer(integer),
            None => Value::Real(number.as_f64().unwrap_or_default()),
        },
        Json::String(text) if decl_type.eq_ignore_ascii_case("BLOB") => {
            match base64::engine::general_purpose::STANDARD.decode(text) {
                Ok(bytes) => Value::Blob(bytes),
                Err(_) => Value::Text(text.clone()),
            }
        }
        Json::String(text) => Value::Text(text.clone()),
        other => Value::Text(other.to_string()),
    }
}

pub fn event_columns_object(columns: &[String], values: &[Value]) -> Map<String, Json> {
    let mut object = Map::with_capacity(columns.len() + 4);
    for (name, value) in columns.iter().zip(values) {
        if !RECONSTRUCTED_COLUMNS.contains(&name.as_str()) {
            object.insert(name.clone(), json_value(value));
        }
    }
    object
}

pub fn finish_event_object(
    object: &mut Map<String, Json>,
    stored: &Event,
    reconstructed_data: String,
    outcome: Reconstruction,
) {
    object.insert("data".to_string(), Json::String(reconstructed_data));
    object.insert("data_blob".to_string(), Json::Null);
    object.insert(
        "reconstruction".to_string(),
        Json::String(outcome_label(outcome).to_string()),
    );
    if let Some(verification) = verification_label(outcome) {
        object.insert(
            "verification".to_string(),
            Json::String(verification.to_string()),
        );
    }
    if outcome.is_unresolved() {
        object.insert("unresolved".to_string(), Json::Bool(true));
        object.insert("stored".to_string(), stored_form(stored));
    }
}

// WHY: every restored read shares `restored`: a decoder refuses a label it
// does not know, so a new label would make this build's packs unreadable to
// the build before it.
pub fn outcome_label(outcome: Reconstruction) -> &'static str {
    match outcome {
        Reconstruction::Stored => "stored_plain",
        Reconstruction::Restored | Reconstruction::RestoredLegacy | Reconstruction::Unverified => {
            "restored"
        }
        Reconstruction::Degraded => "degraded",
        Reconstruction::Undecodable => "undecodable",
        Reconstruction::Withheld => "withheld",
    }
}

pub fn verification_label(outcome: Reconstruction) -> Option<&'static str> {
    match outcome {
        Reconstruction::RestoredLegacy => Some("restored_legacy"),
        Reconstruction::Unverified => Some("unverified"),
        _ => None,
    }
}

pub fn outcome_from_labels(label: &str, verification: Option<&str>) -> Option<Reconstruction> {
    Some(match (label, verification) {
        ("stored_plain", _) => Reconstruction::Stored,
        ("restored", None) => Reconstruction::Restored,
        ("restored", Some("restored_legacy")) => Reconstruction::RestoredLegacy,
        ("restored", Some("unverified")) => Reconstruction::Unverified,
        ("restored", Some(other)) => {
            log::debug!(
                "history pack row names an unknown verification {other:?}; read as restored"
            );
            Reconstruction::Restored
        }
        ("degraded", _) => Reconstruction::Degraded,
        ("undecodable", _) => Reconstruction::Undecodable,
        ("withheld", _) => Reconstruction::Withheld,
        _ => return None,
    })
}

pub fn stored_form(event: &Event) -> Json {
    json!({
        "storage_mode": event.storage_mode,
        "content_commit": event.content_commit,
        "content_render_sha": event.content_render_sha,
        "codec": event.codec,
        "data": event.data,
        "data_blob": event
            .data_blob
            .as_ref()
            .map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_value_type_round_trips_through_its_declared_type() {
        let cases = [
            (Value::Null, "TEXT"),
            (Value::Integer(i64::MAX), "INTEGER"),
            (Value::Real(3.0), "REAL"),
            (Value::Text("héllo\n\"q\"".to_string()), "TEXT"),
        ];
        for (value, decl) in cases {
            let encoded = json_value(&value);
            let reparsed: Json = serde_json::from_str(&encoded.to_string()).unwrap();
            assert_eq!(stored_value(&reparsed, decl), value, "{decl} {encoded}");
        }
    }

    #[test]
    fn a_non_finite_real_encodes_as_null() {
        assert_eq!(json_value(&Value::Real(f64::NAN)), Json::Null);
    }

    #[test]
    fn text_in_a_blob_column_that_is_not_base64_stays_text() {
        assert_eq!(
            stored_value(&Json::String("not base64!".into()), "BLOB"),
            Value::Text("not base64!".into())
        );
    }

    #[test]
    fn every_label_names_its_outcome() {
        for outcome in [
            Reconstruction::Stored,
            Reconstruction::Restored,
            Reconstruction::RestoredLegacy,
            Reconstruction::Unverified,
            Reconstruction::Degraded,
            Reconstruction::Undecodable,
            Reconstruction::Withheld,
        ] {
            assert_eq!(
                outcome_from_labels(outcome_label(outcome), verification_label(outcome)),
                Some(outcome)
            );
        }
    }

    #[test]
    fn new_outcomes_stay_readable_to_older_and_newer_decoders() {
        assert_eq!(outcome_label(Reconstruction::RestoredLegacy), "restored");
        assert_eq!(outcome_label(Reconstruction::Unverified), "restored");
        assert_eq!(
            outcome_from_labels("restored", Some("from_the_future")),
            Some(Reconstruction::Restored)
        );
        assert_eq!(outcome_from_labels("no_such_label", None), None);
    }
}
