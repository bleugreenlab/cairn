use serde::{Serialize, Serializer};
use std::collections::HashMap;

use crate::provider::http::ChoiceSource;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Choice {
    pub value: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum OptionControl {
    Text {
        default: String,
        placeholder: String,
    },
    Select {
        choices: Vec<Choice>,
        default: String,
    },
    #[serde(rename = "select")]
    DynamicSelect {
        #[serde(rename = "dynamic", serialize_with = "dynamic_marker")]
        from: Box<ChoiceSource>,
    },
    Number {
        min: f64,
        max: f64,
        default: f64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        integer: bool,
    },
    Bool {
        default: bool,
    },
}

fn dynamic_marker<S: Serializer>(_: &ChoiceSource, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bool(true)
}

impl OptionControl {
    pub fn choice_source(&self) -> Option<&ChoiceSource> {
        match self {
            OptionControl::DynamicSelect { from } => Some(from),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderOption {
    pub key: String,
    pub label: String,
    pub control: OptionControl,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required: bool,
}

impl ProviderOption {
    pub fn text(key: &str, label: &str, default: &str, placeholder: &str) -> Self {
        ProviderOption {
            key: key.to_string(),
            label: label.to_string(),
            control: OptionControl::Text {
                default: default.to_string(),
                placeholder: placeholder.to_string(),
            },
            required: false,
        }
    }

    pub fn select(key: &str, label: &str, choices: &[(&str, &str)], default: &str) -> Self {
        ProviderOption {
            key: key.to_string(),
            label: label.to_string(),
            control: OptionControl::Select {
                choices: choices
                    .iter()
                    .map(|(value, label)| Choice {
                        value: (*value).to_string(),
                        label: (*label).to_string(),
                    })
                    .collect(),
                default: default.to_string(),
            },
            required: false,
        }
    }

    pub fn number(key: &str, label: &str, min: f64, max: f64, default: f64) -> Self {
        ProviderOption {
            key: key.to_string(),
            label: label.to_string(),
            control: OptionControl::Number {
                min,
                max,
                default,
                integer: false,
            },
            required: false,
        }
    }

    pub fn bool(key: &str, label: &str, default: bool) -> Self {
        ProviderOption {
            key: key.to_string(),
            label: label.to_string(),
            control: OptionControl::Bool { default },
            required: false,
        }
    }
}

pub fn missing_required<'a>(
    descriptors: &'a [ProviderOption],
    options: &HashMap<String, serde_yaml::Value>,
) -> Option<&'a ProviderOption> {
    descriptors.iter().find(|option| {
        let default = match &option.control {
            OptionControl::Text { default, .. } => default.as_str(),
            OptionControl::DynamicSelect { .. } => "",
            _ => return false,
        };
        option.required
            && options
                .get(&option.key)
                .and_then(serde_yaml::Value::as_str)
                .unwrap_or(default)
                .trim()
                .is_empty()
    })
}

pub fn usable_options(
    descriptors: &[ProviderOption],
    options: &HashMap<String, serde_yaml::Value>,
) -> HashMap<String, serde_yaml::Value> {
    let retired = |key: &str, value: &serde_yaml::Value| {
        descriptors.iter().any(|option| {
            option.key == key
                && matches!(&option.control, OptionControl::Select { choices, .. }
                    if !value.as_str().is_some_and(|v| choices.iter().any(|c| c.value == v)))
        })
    };
    options
        .iter()
        .filter(|(key, value)| !retired(key, value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

pub fn validate_options(
    descriptors: &[ProviderOption],
    options: &HashMap<String, serde_yaml::Value>,
    context: &str,
) -> Result<(), String> {
    for (key, value) in options {
        let opt = descriptors
            .iter()
            .find(|o| &o.key == key)
            .ok_or_else(|| format!("Unknown option `{key}` for {context}"))?;
        match &opt.control {
            OptionControl::Text { .. } => {
                let text = value
                    .as_str()
                    .ok_or_else(|| format!("Option `{key}` must be a string"))?;
                if text != text.trim() {
                    return Err(format!(
                        "Option `{key}` must not have leading or trailing whitespace"
                    ));
                }
            }
            OptionControl::Select { choices, .. } => {
                let s = value
                    .as_str()
                    .ok_or_else(|| format!("Option `{key}` must be a string"))?;
                if !choices.iter().any(|c| c.value == s) {
                    let allowed = choices
                        .iter()
                        .map(|c| c.value.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    return Err(format!("Option `{key}` must be one of: {allowed}"));
                }
            }
            OptionControl::DynamicSelect { .. } => {
                let s = value
                    .as_str()
                    .ok_or_else(|| format!("Option `{key}` must be a string"))?;
                if s.trim().is_empty() || s != s.trim() {
                    return Err(format!(
                        "Option `{key}` must be one of the choices, not blank or padded"
                    ));
                }
            }
            OptionControl::Number {
                min, max, integer, ..
            } => {
                let n = value
                    .as_f64()
                    .or_else(|| value.as_i64().map(|i| i as f64))
                    .or_else(|| value.as_u64().map(|u| u as f64))
                    .ok_or_else(|| format!("Option `{key}` must be a number"))?;
                if n < *min || n > *max {
                    return Err(format!("Option `{key}` must be between {min} and {max}"));
                }
                if *integer && value.as_i64().is_none() && value.as_u64().is_none() {
                    return Err(format!("Option `{key}` must be a whole number"));
                }
            }
            OptionControl::Bool { .. } => {
                value
                    .as_bool()
                    .ok_or_else(|| format!("Option `{key}` must be a boolean"))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(pairs: &[(&str, serde_yaml::Value)]) -> HashMap<String, serde_yaml::Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn validate_rejects_unknown_and_bad_values() {
        let descriptors = vec![
            ProviderOption::text("account", "Account", "", "Account ID"),
            ProviderOption::select("mode", "Mode", &[("a", "A"), ("b", "B")], "a"),
            ProviderOption::number("count", "Count", 1.0, 10.0, 5.0),
            ProviderOption::bool("flag", "Flag", true),
        ];
        assert!(validate_options(&descriptors, &opts(&[("nope", 1.into())]), "x").is_err());
        assert!(validate_options(&descriptors, &opts(&[("mode", "c".into())]), "x").is_err());
        assert!(validate_options(&descriptors, &opts(&[("count", 99.into())]), "x").is_err());
        assert!(validate_options(&descriptors, &opts(&[("flag", "yes".into())]), "x").is_err());
        assert!(validate_options(&descriptors, &opts(&[("account", 1.into())]), "x").is_err());
        assert!(
            validate_options(&descriptors, &opts(&[("account", " padded ".into())]), "x").is_err()
        );
        assert!(validate_options(&descriptors, &opts(&[("mode", "b".into())]), "x").is_ok());
        assert!(validate_options(&descriptors, &opts(&[("count", 7.into())]), "x").is_ok());
        assert!(validate_options(&descriptors, &opts(&[("count", 7.5.into())]), "x").is_ok());
        assert!(validate_options(&descriptors, &opts(&[("flag", true.into())]), "x").is_ok());
        assert!(
            validate_options(&descriptors, &opts(&[("account", "abc123".into())]), "x").is_ok()
        );
    }

    #[test]
    fn an_integer_option_refuses_a_fraction() {
        let descriptors = vec![ProviderOption {
            key: "count".into(),
            label: "Count".into(),
            control: OptionControl::Number {
                min: 1.0,
                max: 10.0,
                default: 5.0,
                integer: true,
            },
            required: false,
        }];
        let error =
            validate_options(&descriptors, &opts(&[("count", 2.5.into())]), "x").unwrap_err();
        assert!(error.contains("whole number"), "{error}");
        assert!(validate_options(&descriptors, &opts(&[("count", 3.into())]), "x").is_ok());
    }

    #[test]
    fn a_retired_select_value_is_left_out_of_what_a_form_resubmits() {
        let descriptors = vec![
            ProviderOption::select("waitUntil", "Wait until", &[("a", "A"), ("b", "B")], "a"),
            ProviderOption::text("accountId", "Account ID", "", ""),
        ];
        let stored = opts(&[
            ("waitUntil", serde_yaml::Value::from("load")),
            ("accountId", serde_yaml::Value::from("acct")),
        ]);
        let usable = usable_options(&descriptors, &stored);
        assert_eq!(
            usable,
            opts(&[("accountId", serde_yaml::Value::from("acct"))])
        );
        let mut resubmitted = usable.clone();
        resubmitted.insert("waitUntil".into(), serde_yaml::Value::from("a"));
        assert!(validate_options(&descriptors, &resubmitted, "t").is_ok());
        let kept = opts(&[("waitUntil", serde_yaml::Value::from("b"))]);
        assert_eq!(usable_options(&descriptors, &kept), kept);
    }

    fn dynamic(key: &str) -> ProviderOption {
        let credential = crate::provider::parse_credential(
            "login",
            "label: L\nkind: secret\nvar: K\nhosts: [api.example.test]\naccessors: [provider:web-fetch]\n",
        )
        .unwrap();
        let from = crate::provider::http::parse_choice_source(
            crate::provider::Slot::WebFetch,
            &credential,
            serde_yaml::from_str(
                "{ request: { method: GET, url: \"https://api.example.test/accounts\" }, items: result, value: id, label: name }",
            )
            .unwrap(),
        )
        .unwrap();
        ProviderOption {
            key: key.into(),
            label: "Account".into(),
            control: OptionControl::DynamicSelect {
                from: Box::new(from),
            },
            required: true,
        }
    }

    #[test]
    fn a_dynamic_select_keeps_its_value_and_is_missing_while_blank() {
        let descriptors = vec![dynamic("accountId")];
        let stored = opts(&[("accountId", "acct-9".into())]);
        assert_eq!(usable_options(&descriptors, &stored), stored);
        assert!(validate_options(&descriptors, &stored, "t").is_ok());
        for bad in ["", "  ", " acct "] {
            assert!(
                validate_options(&descriptors, &opts(&[("accountId", bad.into())]), "t").is_err(),
                "{bad:?}"
            );
        }
        assert_eq!(
            missing_required(&descriptors, &HashMap::new()).map(|o| o.key.as_str()),
            Some("accountId")
        );
        assert_eq!(missing_required(&descriptors, &stored), None);
        let json = serde_json::to_value(&descriptors[0]).unwrap();
        assert_eq!(
            json["control"],
            serde_json::json!({ "type": "select", "dynamic": true })
        );
        assert_eq!(json["required"], true);
    }

    #[test]
    fn a_required_text_option_is_missing_while_blank() {
        let mut account = ProviderOption::text("account", "Account ID", "", "id");
        account.required = true;
        let descriptors = vec![account, ProviderOption::text("note", "Note", "", "")];
        let missing = |pairs: &[(&str, serde_yaml::Value)]| {
            missing_required(&descriptors, &opts(pairs)).map(|option| option.label.clone())
        };
        assert_eq!(missing(&[]).as_deref(), Some("Account ID"));
        assert_eq!(
            missing(&[("account", "  ".into())]).as_deref(),
            Some("Account ID")
        );
        assert_eq!(missing(&[("account", "acc-1".into())]), None);
    }
}
