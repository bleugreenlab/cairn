//! A placement selector written as a string at the agent-facing ingress.
//!
//! Agents write `executor:"linux"` or `executor:"bginf-studio"` where a
//! selector object is expected. This module reads such a string as the one
//! `ExecutorSelector` object it
//! means, or refuses it. It is a base module: it uses only the shared
//! vocabulary, so the run grammar can call it without naming the executor wire,
//! and only the object it produces is ever placed or persisted.

use crate::wire_vocabulary::EXECUTOR_PLATFORMS;

/// What a public executor name is, in one sentence, for every message that has
/// to reject one.
pub const EXECUTOR_NAME_RULE: &str = "an executor name is hostname-like: lowercase ASCII letters, digits, and hyphens, beginning and ending with a letter or digit";

/// Whether two labels address the same machine.
pub fn executor_names_match(left: &str, right: &str) -> bool {
    match (
        cairn_uri::normalize_executor_name(left),
        cairn_uri::normalize_executor_name(right),
    ) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

/// Why a string placement selector was rewritten, in the words every
/// `Adjusted:` line for one uses.
pub const EXECUTOR_SHORTHAND_REASON: &str =
    "a string names one platform or one machine; the object is the selector it means";

/// The public names placement answers to, as one fleet knew them at one
/// moment: the runner's own executor, every attached machine and every
/// enrolled one, attached or not.
///
/// Keyed by machine identity, because one machine may answer to more than one
/// label (its enrolled name and the name it now advertises) while two machines
/// that share a label are still two machines. Whether a named machine could
/// take work right now is placement's question, never this one's.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutorNameSnapshot {
    machines: std::collections::BTreeMap<String, Vec<String>>,
}

impl ExecutorNameSnapshot {
    /// A snapshot of `(identity, label)` pairs; a label repeated for one
    /// identity is the same machine.
    pub fn new(machines: impl IntoIterator<Item = (String, String)>) -> Self {
        let mut snapshot = Self::default();
        for (identity, label) in machines {
            let labels = snapshot.machines.entry(identity).or_default();
            if !labels.contains(&label) {
                labels.push(label);
            }
        }
        snapshot
    }

    /// The public name of each distinct machine that answers to `wanted`.
    fn machines_named(&self, wanted: &str) -> Vec<String> {
        self.machines
            .values()
            .filter_map(|labels| {
                labels
                    .iter()
                    .find(|label| executor_names_match(wanted, label))
                    .and_then(|label| cairn_uri::normalize_executor_name(label))
            })
            .collect()
    }

    /// Every public name in the snapshot, sorted and once each.
    fn names(&self) -> Vec<String> {
        self.machines
            .values()
            .flatten()
            .filter_map(|label| cairn_uri::normalize_executor_name(label))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }
}

/// What a string placement selector is checked against.
#[derive(Debug, Clone, Copy)]
pub enum ShorthandScope<'a> {
    /// No fleet is in reach: the MCP preflight and the views that compare two
    /// spellings of one call. A platform token means that platform and any
    /// other addressable string is read as a machine name, unconfirmed. This
    /// view never places work; the host confirms it against its fleet and may
    /// refuse it, but never reads the string as something else.
    Provisional,
    /// The host's fleet, which decides what the string names.
    Fleet(&'a ExecutorNameSnapshot),
}

/// Read a raw `executor` value written as a string (`"linux"`,
/// `"bginf-studio"`) as the selector object it means. `Ok(None)` leaves every
/// other value (an object, `null`) for the surface's own typed parser;
/// `Ok(Some)` carries the canonical object and the adjustment that reports it.
///
/// A string is accepted only when it names exactly one thing: a platform from
/// [`EXECUTOR_PLATFORMS`] (case-insensitively, surrounding whitespace
/// ignored) or one machine by its public name under [`executor_names_match`].
/// A string that names both, or names several machines, is refused with the
/// object forms that say which; so are blank, unaddressable and unknown ones.
/// `location` names the value in the request (`executor`,
/// `commands[0].executor`, `payload.executor`).
pub fn normalize_executor_shorthand(
    location: &str,
    value: &serde_json::Value,
    scope: ShorthandScope<'_>,
) -> Result<Option<(serde_json::Value, crate::adjustment::Adjustment)>, String> {
    let serde_json::Value::String(raw) = value else {
        return Ok(None);
    };
    let platforms = EXECUTOR_PLATFORMS.join(", ");
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!(
            "`{location}` is a blank string: omit it to let Cairn place the batch, or name one platform ({platforms}) or write {{os:\"...\"}}; {{name:\"...\"}} pins one machine for host-specific work"
        ));
    }
    let platform = EXECUTOR_PLATFORMS
        .iter()
        .find(|platform| platform.eq_ignore_ascii_case(trimmed));
    let Some(name) = cairn_uri::normalize_executor_name(trimmed) else {
        return Err(format!(
            "`{location}` {raw:?} names neither a platform ({platforms}) nor a machine: {EXECUTOR_NAME_RULE}. Omit `{location}` to let Cairn place the batch, or state {{os:\"...\"}} when the work needs a platform"
        ));
    };
    let canonical = match (scope, platform) {
        (ShorthandScope::Provisional, Some(os)) => serde_json::json!({ "os": os }),
        (ShorthandScope::Provisional, None) => serde_json::json!({ "name": name }),
        (ShorthandScope::Fleet(fleet), platform) => {
            let machines = fleet.machines_named(trimmed);
            match (platform, machines.as_slice()) {
                (Some(os), []) => serde_json::json!({ "os": os }),
                (Some(os), [machine]) => {
                    return Err(format!(
                        "`{location}` {raw:?} names both the {os} platform and the machine {machine}; say which with an object: {{os:\"{os}\"}} for any {os} machine, or {{name:\"{machine}\"}} for that machine"
                    ))
                }
                (Some(os), several) => {
                    return Err(format!(
                        "`{location}` {raw:?} names the {os} platform, and {} machines also answer to the name {name}. {{os:\"{os}\"}} selects any {os} machine; no selector pins one of those machines until its name is unique, so rename one (read cairn://executors)",
                        several.len()
                    ))
                }
                (None, [_]) => serde_json::json!({ "name": name }),
                (None, []) => {
                    return Err(format!(
                        "`{location}` {raw:?} is neither a platform ({platforms}) nor a machine this fleet knows (known: {}). Omit `{location}` to let Cairn place the batch, or state {{os:\"...\"}} when the work needs a platform",
                        fleet.names().join(", ")
                    ))
                }
                (None, several) => {
                    return Err(format!(
                        "`{location}` {raw:?} matches {} machines that answer to the name {name}, so it names no one machine; read cairn://executors and rename one, or place by platform with {{os:\"...\"}} ({platforms})",
                        several.len()
                    ))
                }
            }
        }
    };
    let adjustment = crate::adjustment::Adjustment::new(
        location,
        value.to_string(),
        canonical.to_string(),
        EXECUTOR_SHORTHAND_REASON,
    );
    Ok(Some((canonical, adjustment)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A string selector is read as the one platform or one machine it names,
    /// and refused whenever it names none or more than one.
    #[test]
    fn a_string_selector_names_one_platform_or_one_machine() {
        use serde_json::json;
        let fleet = ExecutorNameSnapshot::new([
            ("colocated".to_string(), "local".to_string()),
            ("id-studio".to_string(), "BGInf Studio".to_string()),
            // Enrolled under one label, attached under another: one machine.
            ("id-studio".to_string(), "bginf-studio".to_string()),
            ("id-detached".to_string(), "fedora".to_string()),
            ("id-linux".to_string(), "Linux".to_string()),
            ("id-twin-a".to_string(), "twin".to_string()),
            ("id-twin-b".to_string(), "Twin".to_string()),
        ]);
        let fleet = ShorthandScope::Fleet(&fleet);
        let accept = |raw: &str, scope| {
            normalize_executor_shorthand("executor", &json!(raw), scope)
                .unwrap()
                .unwrap()
        };
        for (raw, expected) in [
            ("macos", json!({"os": "macos"})),
            ("  Windows ", json!({"os": "windows"})),
            ("bginf-studio", json!({"name": "bginf-studio"})),
            ("BGInf Studio", json!({"name": "bginf-studio"})),
            ("fedora", json!({"name": "fedora"})),
            ("local", json!({"name": "local"})),
        ] {
            let (canonical, adjustment) = accept(raw, fleet);
            assert_eq!(canonical, expected, "{raw:?}");
            assert_eq!(adjustment.location, "executor");
            assert_eq!(adjustment.received, json!(raw).to_string());
            assert_eq!(adjustment.applied, expected.to_string());
        }
        for (raw, refusal) in [
            ("   ", "blank"),
            ("---", "names neither"),
            ("nowhere", "known: bginf-studio, fedora, linux, local, twin"),
            ("linux", "{os:\"linux\"}"),
            ("twin", "matches 2 machines"),
        ] {
            let error = normalize_executor_shorthand("executor", &json!(raw), fleet).unwrap_err();
            assert!(error.contains(refusal), "{raw:?}: {error}");
            assert!(error.contains("`executor`"), "{error}");
        }
        assert!(
            normalize_executor_shorthand("executor", &json!("linux"), fleet)
                .unwrap_err()
                .contains("{name:\"linux\"}")
        );
        // Two machines named for the platform: the name object would not pick
        // one, so it is not offered.
        let crowded = ExecutorNameSnapshot::new([
            ("id-a".to_string(), "linux".to_string()),
            ("id-b".to_string(), "Linux".to_string()),
        ]);
        let crowded = normalize_executor_shorthand(
            "executor",
            &json!("linux"),
            ShorthandScope::Fleet(&crowded),
        )
        .unwrap_err();
        assert!(
            crowded.contains("2 machines")
                && crowded.contains("{os:\"linux\"}")
                && !crowded.contains("{name:"),
            "{crowded}"
        );

        // Without a fleet the reading is provisional: a platform is that
        // platform, any other addressable string a name the host confirms.
        let provisional = ShorthandScope::Provisional;
        assert_eq!(accept("linux", provisional).0, json!({"os": "linux"}));
        assert_eq!(accept("Nowhere", provisional).0, json!({"name": "nowhere"}));
        normalize_executor_shorthand("executor", &json!(""), provisional).unwrap_err();
        normalize_executor_shorthand("executor", &json!("***"), provisional).unwrap_err();

        // Only a string is shorthand; every other value is the surface's own.
        for untouched in [
            json!({"name": "fedora"}),
            json!(null),
            json!(7),
            json!(["linux"]),
        ] {
            assert_eq!(
                normalize_executor_shorthand("executor", &untouched, fleet),
                Ok(None)
            );
        }
    }
}
