pub const CONTRIBUTION_FORMS: &str = "`owner/name#N`, the PR's URL, `#N` or `N`";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionRef {
    pub repository: Option<String>,
    pub number: i64,
}

impl ContributionRef {
    pub fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let refused = || format!("must name a pull request as {CONTRIBUTION_FORMS}");
        match value {
            serde_json::Value::Number(number) => number
                .as_i64()
                .filter(|number| *number > 0)
                .map(|number| ContributionRef {
                    repository: None,
                    number,
                })
                .ok_or_else(refused),
            serde_json::Value::String(text) => Self::parse_text(text.trim()).ok_or_else(refused),
            _ => Err(refused()),
        }
    }

    fn parse_text(text: &str) -> Option<Self> {
        let number = |raw: &str| raw.parse::<i64>().ok().filter(|number| *number > 0);
        let repository = |owner: &str, name: &str| {
            let part = |part: &str| {
                !part.is_empty()
                    && !part.contains(|c: char| c.is_whitespace() || c == '#' || c == '/')
            };
            (part(owner) && part(name)).then(|| format!("{owner}/{name}"))
        };
        let unschemed = text
            .strip_prefix("https://")
            .or_else(|| text.strip_prefix("http://"))
            .unwrap_or(text);
        let unschemed = unschemed.strip_prefix("www.").unwrap_or(unschemed);
        if let Some(path) = unschemed.strip_prefix("github.com/") {
            let path = path.split(['?', '#']).next().unwrap_or_default();
            let segments: Vec<&str> = path.split('/').collect();
            return match segments.as_slice() {
                [owner, name, "pull" | "pulls", n, ..] => Some(ContributionRef {
                    repository: Some(repository(owner, name)?),
                    number: number(n)?,
                }),
                _ => None,
            };
        }
        if let Some((repo, n)) = text.rsplit_once('#') {
            let repo = repo.trim();
            let repository = match repo {
                "" => None,
                _ => {
                    let (owner, name) = repo.split_once('/')?;
                    Some(repository(owner, name)?)
                }
            };
            return Some(ContributionRef {
                repository,
                number: number(n.trim())?,
            });
        }
        Some(ContributionRef {
            repository: None,
            number: number(text)?,
        })
    }
}

pub const CUT_FROM_FORMS: &str = "`<project>/<number>`, `#<number>` or `<number>`";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutSourceRef {
    pub project: Option<String>,
    pub number: i64,
}

impl CutSourceRef {
    pub fn parse_list(value: &serde_json::Value) -> Result<Vec<Self>, String> {
        let refused = || {
            format!(
                "must be a non-empty array naming fork issues of this project, each as \
                 {CUT_FROM_FORMS}"
            )
        };
        let entries = value.as_array().ok_or_else(refused)?;
        if entries.is_empty() {
            return Err(refused());
        }
        let mut parsed: Vec<Self> = Vec::with_capacity(entries.len());
        for entry in entries {
            let source = Self::parse_one(entry).ok_or_else(|| {
                format!("names `{entry}`, which is not an issue; write each as {CUT_FROM_FORMS}")
            })?;
            if parsed.iter().any(|seen| seen.number == source.number) {
                return Err(format!(
                    "names issue {} twice; name each fork issue once",
                    source.number
                ));
            }
            parsed.push(source);
        }
        Ok(parsed)
    }

    fn parse_one(value: &serde_json::Value) -> Option<Self> {
        let number = |raw: &str| raw.trim().parse::<i64>().ok().filter(|n| *n > 0);
        match value {
            serde_json::Value::Number(n) => Some(Self {
                project: None,
                number: n.as_i64().filter(|n| *n > 0)?,
            }),
            serde_json::Value::String(text) => {
                let text = text.trim();
                if let Some(rest) = text.strip_prefix('#') {
                    return Some(Self {
                        project: None,
                        number: number(rest)?,
                    });
                }
                match text.split_once('/') {
                    Some((project, n)) => {
                        let project = project.trim();
                        let plain = !project.is_empty()
                            && project
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
                        plain.then_some(())?;
                        Some(Self {
                            project: Some(project.to_string()),
                            number: number(n)?,
                        })
                    }
                    None => Some(Self {
                        project: None,
                        number: number(text)?,
                    }),
                }
            }
            _ => None,
        }
    }
}

pub const CUT_ONTO_FORMS: &str = "`#<number>` or `<owner>/<repo>#<number>`";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutOntoRef {
    pub repository: Option<String>,
    pub number: i64,
}

impl CutOntoRef {
    pub fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let refused = || {
            format!(
                "must name one open contribution of this project by its upstream pull request, \
                 as {CUT_ONTO_FORMS}"
            )
        };
        let text = value.as_str().ok_or_else(refused)?.trim();
        let (repository, number) = text.split_once('#').ok_or_else(refused)?;
        let number = number
            .trim()
            .parse::<i64>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(refused)?;
        let repository = repository.trim();
        if repository.is_empty() {
            return Ok(Self {
                repository: None,
                number,
            });
        }
        let plain = |part: &str| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        };
        match repository.split_once('/') {
            Some((owner, name)) if plain(owner) && plain(name) => Ok(Self {
                repository: Some(repository.to_string()),
                number,
            }),
            _ => Err(refused()),
        }
    }

    pub fn display(&self, upstream: &str) -> String {
        format!(
            "{}#{}",
            self.repository.as_deref().unwrap_or(upstream),
            self.number
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parsed(value: serde_json::Value) -> Result<ContributionRef, String> {
        ContributionRef::parse(&value)
    }

    fn named(repository: Option<&str>, number: i64) -> ContributionRef {
        ContributionRef {
            repository: repository.map(str::to_string),
            number,
        }
    }

    #[test]
    fn every_form_names_one_pull_request() {
        for (value, expected) in [
            (json!("jundot/omlx#5780"), named(Some("jundot/omlx"), 5780)),
            (
                json!("https://github.com/jundot/omlx/pull/5780"),
                named(Some("jundot/omlx"), 5780),
            ),
            (
                json!("https://github.com/jundot/omlx/pull/5780/files?w=1#diff"),
                named(Some("jundot/omlx"), 5780),
            ),
            (
                json!("github.com/jundot/omlx/pull/5780"),
                named(Some("jundot/omlx"), 5780),
            ),
            (json!("#5780"), named(None, 5780)),
            (json!(" 5780 "), named(None, 5780)),
            (json!(5780), named(None, 5780)),
        ] {
            assert_eq!(parsed(value.clone()), Ok(expected), "{value}");
        }
        for value in [
            json!(""),
            json!("#"),
            json!("#0"),
            json!(-3),
            json!("omlx#5780"),
            json!("a/b/c#1"),
            json!("https://github.com/jundot/omlx/issues/5780"),
            json!("perf/x"),
            json!(true),
            json!({"number": 1}),
        ] {
            let refusal = parsed(value.clone()).unwrap_err();
            assert!(refusal.contains("`owner/name#N`"), "{value}: {refusal}");
        }
    }

    #[test]
    fn cut_from_names_issues_of_this_project_once_each() {
        let parsed =
            CutSourceRef::parse_list(&serde_json::json!(["cairn/8601", "8605", "#8610", 7]))
                .unwrap();
        assert_eq!(
            parsed,
            vec![
                CutSourceRef {
                    project: Some("cairn".into()),
                    number: 8601
                },
                CutSourceRef {
                    project: None,
                    number: 8605
                },
                CutSourceRef {
                    project: None,
                    number: 8610
                },
                CutSourceRef {
                    project: None,
                    number: 7
                },
            ]
        );
        for refused in [
            serde_json::json!([]),
            serde_json::json!("cairn/1"),
            serde_json::json!(["cairn/x"]),
            serde_json::json!([true]),
            serde_json::json!(["a b/1"]),
        ] {
            assert!(CutSourceRef::parse_list(&refused).is_err(), "{refused}");
        }
        assert!(CutSourceRef::parse_list(&serde_json::json!(["5", "#5"]))
            .unwrap_err()
            .contains("twice"));
    }

    #[test]
    fn cut_onto_names_one_upstream_pull_request() {
        let parse = |value: serde_json::Value| CutOntoRef::parse(&value);
        assert_eq!(
            parse(serde_json::json!("#12")).unwrap(),
            CutOntoRef {
                repository: None,
                number: 12
            }
        );
        assert_eq!(
            parse(serde_json::json!("jundot/omlx#5780")).unwrap(),
            CutOntoRef {
                repository: Some("jundot/omlx".into()),
                number: 5780
            }
        );
        for refused in [
            serde_json::json!("12"),
            serde_json::json!("#0"),
            serde_json::json!("omlx#3"),
            serde_json::json!("a b/c#3"),
            serde_json::json!(12),
        ] {
            assert!(parse(refused.clone()).is_err(), "{refused}");
        }
    }
}
