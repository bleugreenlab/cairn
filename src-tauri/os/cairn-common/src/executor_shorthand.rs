use crate::wire_vocabulary::EXECUTOR_PLATFORMS;

pub const EXECUTOR_NAME_RULE: &str = "an executor name is hostname-like: lowercase ASCII letters, digits, and hyphens, beginning and ending with a letter or digit";

pub fn executor_names_match(left: &str, right: &str) -> bool {
    match (
        cairn_uri::normalize_executor_name(left),
        cairn_uri::normalize_executor_name(right),
    ) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

pub const EXECUTOR_SHORTHAND_REASON: &str =
    "a string names one platform or one machine; the object is the selector it means";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutorNameSnapshot {
    machines: std::collections::BTreeMap<String, Vec<String>>,
}

impl ExecutorNameSnapshot {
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

#[derive(Debug, Clone, Copy)]
pub enum ShorthandScope<'a> {
    Provisional,
    Fleet(&'a ExecutorNameSnapshot),
}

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
    if trimmed.contains('/') {
        let platform = crate::wire_vocabulary::parse_platform(trimmed)
            .map_err(|error| format!("`{location}` {error}"))?;
        let spec = crate::wire_vocabulary::PlatformSpec::of(&platform);
        let canonical = serde_json::json!({ "os": spec.os, "arch": spec.arch });
        let adjustment = crate::adjustment::Adjustment::new(
            location,
            value.to_string(),
            canonical.to_string(),
            EXECUTOR_SHORTHAND_REASON,
        );
        return Ok(Some((canonical, adjustment)));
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

    #[test]
    fn a_string_selector_names_one_platform_or_one_machine() {
        use serde_json::json;
        let fleet = ExecutorNameSnapshot::new([
            ("colocated".to_string(), "local".to_string()),
            ("id-studio".to_string(), "BGInf Studio".to_string()),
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
            ("linux/amd64", json!({"os": "linux", "arch": "x86_64"})),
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
            ("macos/x86_64", "macos/aarch64"),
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

        let provisional = ShorthandScope::Provisional;
        assert_eq!(accept("linux", provisional).0, json!({"os": "linux"}));
        assert_eq!(accept("Nowhere", provisional).0, json!({"name": "nowhere"}));
        normalize_executor_shorthand("executor", &json!(""), provisional).unwrap_err();
        normalize_executor_shorthand("executor", &json!("***"), provisional).unwrap_err();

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
