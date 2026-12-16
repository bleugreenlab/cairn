//! Wire grammar common to JavaScript calls of read and run.

use serde_json::Value;

use crate::protocol::CALLBACK_ORIGIN_KEY;

pub const MAX_SOURCE_BYTES: usize = 128 * 1024;

/// Classify the JavaScript form before ordinary read/run normalization can move
/// or drop options. The tool summary and stamped callback origin are metadata,
/// not script inputs. Ordinary forms keep their own grammar.
pub fn source(input: &Value) -> Result<Option<&str>, &'static str> {
    let Some(call) = input.as_object() else {
        return Ok(None);
    };
    let Some(source) = call.get("js") else {
        return Ok(None);
    };
    if call
        .keys()
        .any(|key| !matches!(key.as_str(), "js" | "toolSummary" | CALLBACK_ORIGIN_KEY))
    {
        return Err("A JavaScript call accepts only `js`. Pass paths, commands, replay, and other options to a nested call instead.");
    }
    let source = source
        .as_str()
        .filter(|source| !source.trim().is_empty())
        .ok_or("`js` must be a non-empty JavaScript or TypeScript body.")?;
    if source.len() > MAX_SOURCE_BYTES {
        return Err("JavaScript source exceeds 128 KiB.");
    }
    Ok(Some(source))
}

/// A cell can fail after producing output or admitting a child effect. Keep its
/// failure distinct from a refused invocation and from ordinary batch statuses.
#[derive(Debug, Default, serde::Deserialize, serde::Serialize)]
pub struct CellEnvelope {
    pub text: String,
    pub images: Vec<crate::read::ImageBlock>,
    pub js_failed: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn javascript_form_is_exclusive_and_nonempty() {
        for other in [
            "commands",
            "paths",
            "from",
            "executor",
            "commit_msg",
            "patch",
            "branch",
        ] {
            let mut input = json!({"js": "return 1;"});
            input[other] = Value::Null;
            assert!(source(&input).is_err(), "{other}");
        }
        for bad in [
            Value::Null,
            json!(true),
            json!("   "),
            json!("é".repeat(MAX_SOURCE_BYTES / 2 + 1)),
        ] {
            assert!(source(&json!({"js": bad})).is_err());
        }
        let input = json!({"js": "return 1;", "toolSummary": "Compute a value"});
        assert_eq!(source(&input), Ok(Some("return 1;")));
        assert_eq!(
            source(&json!({"commands": [{"code": "return 1;"}]})),
            Ok(None)
        );
        assert_eq!(source(&json!({"from": "cairn:~/batches/2"})), Ok(None));
    }
}
