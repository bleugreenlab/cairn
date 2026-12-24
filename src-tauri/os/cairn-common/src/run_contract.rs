use std::time::Duration;

use cairn_uri::{parse_uri, CairnResource};

pub const RUN_GRACE_WINDOW_MS: u64 = 120_000;

// WHY: deliberately the only bound on an item without a timeout: a smaller
// default cap kills a full test suite in a way the agent cannot tell from a
// real failure.
pub const RUN_BATCH_CEILING_MS: u32 = 6 * 60 * 60 * 1_000;

pub const RUN_BATCH_CEILING_HOURS: u32 = RUN_BATCH_CEILING_MS / (60 * 60 * 1_000);

pub const TOOL_PARAMS_ENV: &str = "CAIRN_TOOL_PARAMS";
pub const TOOL_PARAM_ENV_PREFIX: &str = "CAIRN_PARAM_";

pub fn is_tool_parameter_env(key: &str) -> bool {
    key.eq_ignore_ascii_case(TOOL_PARAMS_ENV)
        || key
            .get(..TOOL_PARAM_ENV_PREFIX.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(TOOL_PARAM_ENV_PREFIX))
}

pub fn canonical_inline_interpreter(name: &str) -> Option<&'static str> {
    match name.trim().to_ascii_lowercase().as_str() {
        "typescript" | "ts" => Some("typescript"),
        "javascript" | "js" => Some("javascript"),
        "python" | "py" => Some("python"),
        "matlab" => Some("matlab"),
        _ => None,
    }
}

pub fn run_item_stream_id(tool_use_id: &str, index: usize) -> String {
    format!("{tool_use_id}:{index}")
}

pub fn run_item_index(stream_id: &str) -> Option<usize> {
    stream_id.rsplit_once(':')?.1.parse().ok()
}
pub fn clamp_run_item_timeout_ms(requested: Option<u32>) -> u32 {
    requested
        .unwrap_or(RUN_BATCH_CEILING_MS)
        .min(RUN_BATCH_CEILING_MS)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredItem {
    pub timeout_ms: Option<u64>,
    pub host_clamped: bool,
}

pub fn declared_need(
    items: impl IntoIterator<Item = DeclaredItem>,
    sequential: bool,
) -> Option<Duration> {
    let ceiling = u64::from(RUN_BATCH_CEILING_MS);
    let mut any = false;
    let mut total: u64 = 0;
    for item in items {
        any = true;
        let mut ms = item.timeout_ms?.min(ceiling);
        if item.host_clamped {
            ms = ms.min(RUN_GRACE_WINDOW_MS);
        }
        total = if sequential {
            total.saturating_add(ms)
        } else {
            total.max(ms)
        };
    }
    any.then(|| Duration::from_millis(total.min(ceiling)))
}

// WHY: judged from the raw payload because a procedure invocation expands on the
// host into a stored batch the client never sees.
pub fn declared_need_of_payload(payload: &serde_json::Value) -> Option<Duration> {
    let normalized;
    let payload = if payload.get("timeout").is_some()
        || !payload
            .get("commands")
            .is_some_and(serde_json::Value::is_array)
    {
        normalized = crate::run_grammar::normalize_run_input(payload).ok()?.0;
        &normalized
    } else {
        payload
    };
    let commands = payload.get("commands")?.as_array()?;
    let sequential = payload
        .get("sequential")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let items: Option<Vec<DeclaredItem>> = commands
        .iter()
        .map(|item| {
            let timeout_ms = match item.get("timeout") {
                None => None,
                Some(value) => crate::duration::timeout_ms::<u32>(value)
                    .ok()?
                    .map(u64::from),
            };
            Some(DeclaredItem {
                timeout_ms,
                host_clamped: is_host_clamped_item(
                    item.get("repl").is_some_and(|repl| !repl.is_null()),
                    item.get("target").and_then(serde_json::Value::as_str),
                ),
            })
        })
        .collect();
    declared_need(items?, sequential)
}

pub fn batch_line(handle: &str, rerun: Option<(&str, usize)>) -> String {
    match rerun {
        None => format!("Batch {handle}."),
        Some((source, 0)) => format!("Batch {handle} (re-run of {source})."),
        Some((source, 1)) => format!("Batch {handle} (re-run of {source}, 1 patch applied)."),
        Some((source, patches)) => {
            format!("Batch {handle} (re-run of {source}, {patches} patches applied).")
        }
    }
}

pub fn without_batch_line(text: &str) -> &str {
    let (first, rest) = text.split_once('\n').unwrap_or((text, ""));
    let is_batch_line = first
        .strip_prefix("Batch ")
        .is_some_and(|tail| tail.starts_with("cairn:") && tail.ends_with('.'));
    if is_batch_line {
        rest
    } else {
        text
    }
}

const CALL_LINE_OPENING: &str = "\n\nCall cairn:~/calls/";

pub fn without_call_line(text: &str) -> std::borrow::Cow<'_, str> {
    let reminder = crate::delivery::REMINDER_OPEN.trim();
    text.rmatch_indices(CALL_LINE_OPENING)
        .find_map(|(start, opening)| {
            let rest = &text[start + opening.len()..];
            let digits = rest
                .find(|c: char| !c.is_ascii_digit())
                .filter(|digits| *digits > 0)?;
            let mut tail = rest[digits..].strip_prefix('.')?;
            while let Some(note) = tail.strip_prefix("\nAdjusted: ") {
                tail = note.find('\n').map_or("", |end| &note[end..]);
            }
            let after = tail.trim_start();
            if after.is_empty() {
                Some(text[..start].into())
            } else {
                after
                    .starts_with(reminder)
                    .then(|| format!("{}{tail}", &text[..start]).into())
            }
        })
        .unwrap_or(text.into())
}

pub fn is_control_flow_batch(payload: &serde_json::Value) -> bool {
    let Some(commands) = payload
        .get("commands")
        .and_then(serde_json::Value::as_array)
    else {
        return false;
    };
    commands.iter().any(|item| {
        item.get("waitFor").is_some_and(|wait| !wait.is_null())
            || matches!(
                item_target(item),
                Some(CairnResource::Workflow { .. } | CairnResource::ProjectWorkflow { .. })
            )
    })
}

fn item_target(item: &serde_json::Value) -> Option<CairnResource> {
    item.get("target")
        .and_then(serde_json::Value::as_str)
        .and_then(parse_uri)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelDoor {
    Decide,
    Embed,
    Complete,
    Image,
    Speak,
}

impl ModelDoor {
    pub fn for_resource(resource: &CairnResource) -> Option<Self> {
        match resource {
            CairnResource::ModelsDecide => Some(Self::Decide),
            CairnResource::ModelsEmbed => Some(Self::Embed),
            CairnResource::ModelsComplete => Some(Self::Complete),
            CairnResource::ModelsImage => Some(Self::Image),
            CairnResource::ModelsSpeak => Some(Self::Speak),
            _ => None,
        }
    }

    pub fn uri(self) -> &'static str {
        match self {
            Self::Decide => "cairn://models/decide",
            Self::Embed => "cairn://models/embed",
            Self::Complete => "cairn://models/complete",
            Self::Image => "cairn://models/image",
            Self::Speak => "cairn://models/speak",
        }
    }

    pub fn outlives_grace(self) -> bool {
        match self {
            Self::Decide | Self::Embed => false,
            // WHY: a reasoning model's answer can take minutes, the facet allows an
            // image 180 s, and a long clip speaks for as long as it takes.
            Self::Complete => true,
            Self::Image | Self::Speak => true,
        }
    }

    pub fn exempt_from_text_cap(self) -> bool {
        match self {
            Self::Decide | Self::Embed | Self::Complete | Self::Image | Self::Speak => true,
        }
    }
}

pub fn validate_run_pins(
    pins: Option<&[String]>,
    wait: bool,
    repl: bool,
    process: bool,
    target: Option<&str>,
) -> Result<Option<Vec<String>>, String> {
    let Some(pins) = pins else {
        return Ok(None);
    };
    if wait {
        return Err("waitFor does not report batch progress".into());
    }
    if repl {
        return Err("REPL items do not report batch progress".into());
    }
    let skill_script = is_skill_script(target);
    let scoped_tool = target.is_some_and(crate::run_admission::is_scoped_tool_target);
    if !(skill_script || scoped_tool || process && target.is_none()) {
        return Err(
            "only shell commands, inline processes, skill scripts and scoped tools report batch progress"
                .into(),
        );
    }
    crate::batch_progress::validate_pinned_metrics(pins).map(Some)
}

pub fn is_skill_script(target: Option<&str>) -> bool {
    match target.and_then(parse_uri) {
        Some(CairnResource::Skill { path, .. } | CairnResource::ProjectSkill { path, .. }) => {
            path.len() >= 2 && path[0] == "scripts"
        }
        _ => false,
    }
}

pub fn is_host_clamped_item(repl: bool, target: Option<&str>) -> bool {
    repl || target
        .and_then(parse_uri)
        .and_then(|resource| ModelDoor::for_resource(&resource))
        .is_some_and(|door| !door.outlives_grace())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn duration_spelling_preserves_the_declared_window_and_caps() {
        for (written, ms) in [
            ("15m", 900_000),
            ("90s", 90_000),
            ("900ms", 900),
            ("1d", 86_400_000),
        ] {
            assert_eq!(
                need(json!({"commands":[{"command":"true","timeout":written}]})),
                need(json!({"commands":[{"command":"true","timeout":ms}]}))
            );
        }
        assert_eq!(
            need(json!({"commands":[{"command":"true"}],"timeout":"15m"})),
            Some(Duration::from_secs(900))
        );
        assert_eq!(
            need(
                json!({"sequential":true,"commands":[{"command":"true","timeout":"900ms"},{"target":"cairn://models/embed","timeout":"15m"}]})
            ),
            Some(Duration::from_millis(120_900))
        );
        for value in [
            json!("900"),
            json!("1.5s"),
            json!(1.5),
            json!(true),
            json!(-1),
            json!("18446744073709551615d"),
            json!("50d"),
        ] {
            assert!(need(json!({"commands":[{"command":"true","timeout":value}]})).is_none());
        }
    }

    fn need(payload: serde_json::Value) -> Option<Duration> {
        declared_need_of_payload(&payload)
    }

    #[test]
    fn parallel_items_are_worth_the_longest_and_sequential_the_sum() {
        let items = json!([
            {"command": "a", "timeout": 1000},
            {"command": "b", "timeout": 4000}
        ]);
        assert_eq!(
            need(json!({"commands": items})),
            Some(Duration::from_millis(4000))
        );
        assert_eq!(
            need(json!({"commands": items, "sequential": true})),
            Some(Duration::from_millis(5000))
        );
    }

    #[test]
    fn one_undeclared_item_makes_the_batch_undeclared() {
        assert_eq!(
            need(json!({"commands": [
                {"command": "a", "timeout": 1000},
                {"command": "b"}
            ]})),
            None
        );
        assert_eq!(need(json!({"commands": []})), None);
        assert_eq!(need(json!({})), None);
        assert_eq!(
            need(json!({"commands": [{"command": "a", "timeout": "soon"}]})),
            None
        );
    }

    #[test]
    fn the_need_is_capped_at_the_batch_ceiling() {
        let ceiling = Duration::from_millis(u64::from(RUN_BATCH_CEILING_MS));
        assert_eq!(
            need(json!({"commands": [{"command": "a", "timeout": 99_000_000u64}]})),
            Some(ceiling)
        );
        assert_eq!(
            need(json!({"sequential": true, "commands": [
                {"command": "a", "timeout": RUN_BATCH_CEILING_MS},
                {"command": "b", "timeout": RUN_BATCH_CEILING_MS}
            ]})),
            Some(ceiling)
        );
    }

    #[test]
    fn host_items_contribute_at_most_the_grace_window() {
        let grace = Duration::from_millis(RUN_GRACE_WINDOW_MS);
        for item in [
            json!({"code": "1", "interpreter": "python", "repl": "s", "timeout": 600_000}),
            json!({"target": "cairn://models/decide", "timeout": 600_000}),
        ] {
            assert_eq!(
                need(json!({"commands": [item.clone()]})),
                Some(grace),
                "{item}"
            );
        }
    }

    #[test]
    fn every_model_door_is_addressed_by_its_own_uri_and_only_complete_suspends() {
        for door in [ModelDoor::Decide, ModelDoor::Embed, ModelDoor::Complete] {
            let resource = parse_uri(door.uri()).expect("a door's URI parses");
            assert_eq!(ModelDoor::for_resource(&resource), Some(door));
            assert_eq!(
                is_host_clamped_item(false, Some(door.uri())),
                !door.outlives_grace(),
                "{door:?}"
            );
        }
        assert!(!is_host_clamped_item(false, Some("cairn://models/catalog")));
    }

    #[test]
    fn only_the_reply_s_own_call_line_is_removed() {
        let reminder = "\n\n<system-reminder>\nnote\n</system-reminder>";
        for (reply, body) in [
            ("{}\n\nCall cairn:~/calls/12.", "{}".to_string()),
            (
                "{}\n\nCall cairn:~/calls/12.\nAdjusted: `patch` a \u{2192} b (c).\nAdjusted: `only` d \u{2192} e (f).",
                "{}".to_string(),
            ),
            (
                &format!("{{}}\n\nCall cairn:~/calls/12.{reminder}"),
                format!("{{}}{reminder}"),
            ),
            (
                "quoted\n\nCall cairn:~/calls/3.\n\nCall cairn:~/calls/12.",
                "quoted\n\nCall cairn:~/calls/3.".to_string(),
            ),
        ] {
            assert_eq!(without_call_line(reply), body, "{reply}");
        }
        for kept in [
            "plain",
            "quoted\n\nCall cairn:~/calls/3.\nmore output",
            "\n\nCall cairn:~/calls/.",
            "\n\nCall cairn:~/calls/12",
        ] {
            assert_eq!(without_call_line(kept), kept);
        }
    }

    #[test]
    fn waits_and_workflows_are_control_flow() {
        assert!(is_control_flow_batch(
            &json!({"commands": [{"waitFor": {"duration": "3m"}}]})
        ));
        assert!(is_control_flow_batch(
            &json!({"commands": [{"target": "cairn://workflows/review", "timeout": 900_000}]})
        ));
        assert!(!is_control_flow_batch(
            &json!({"commands": [{"command": "x", "timeout": 900_000}]})
        ));
    }
}
