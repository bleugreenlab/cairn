use cairn_common::adjustment::Adjustment;
use cairn_common::query::QueryParam;

use crate::{ImpactProfile, MAX_SEED_SYMBOLS};

pub const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 100;

#[derive(Debug, PartialEq, Eq)]
pub struct ImpactQuery {
    pub profile: ImpactProfile,
    pub files: Option<Vec<String>>,
    pub symbols: Vec<String>,
    pub to: Option<String>,
    pub limit: usize,
    pub json: bool,
    pub adjustments: Vec<Adjustment>,
}

pub fn parse_query(params: &[QueryParam], accepts_to: bool) -> Result<ImpactQuery, String> {
    let mut query = ImpactQuery {
        profile: ImpactProfile::Check,
        files: None,
        symbols: Vec::new(),
        to: None,
        limit: DEFAULT_LIMIT,
        json: false,
        adjustments: Vec::new(),
    };
    for param in params {
        let value = param.value.trim();
        match param.key.as_str() {
            "files" => {
                let files: Vec<String> = value
                    .split(',')
                    .map(|path| {
                        let path = path.trim();
                        let path = path.strip_prefix("file:").unwrap_or(path);
                        path.strip_prefix("./").unwrap_or(path).to_string()
                    })
                    .filter(|path| !path.is_empty())
                    .collect();
                if files.is_empty() {
                    return Err("files= needs at least one repository path".to_string());
                }
                query.files = Some(files);
            }
            "symbols" => {
                let names: Vec<_> = value
                    .split(',')
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .take(MAX_SEED_SYMBOLS + 1)
                    .collect();
                if names.len() > MAX_SEED_SYMBOLS {
                    return Err(format!(
                        "symbols= accepts at most {MAX_SEED_SYMBOLS} identifiers"
                    ));
                }
                if names.is_empty() || names.iter().any(|name| {
                    name.len() > 96 || !name.starts_with(|ch: char| ch.is_alphabetic() || ch == '_')
                        || !name.chars().all(|ch| ch.is_alphanumeric() || ch == '_')
                }) {
                    return Err("symbols= needs comma-separated identifiers".into());
                }
                query.symbols = names.into_iter().map(str::to_owned).collect();
            }
            "to" | "branch" if accepts_to => {
                if value.is_empty() {
                    return Err(format!("{}= needs a revision", param.key));
                }
                if let Some(named) = &query.to {
                    return Err(format!(
                        "impact was given two revisions, `{named}` and `{value}`; `branch` means \
                         `to` here. Keep one."
                    ));
                }
                if param.key == "branch" {
                    query.adjustments.push(Adjustment::new(
                        "?branch",
                        format!("`branch={value}`"),
                        format!("`to={value}`"),
                        "impact names the revision it reads `to`",
                    ));
                }
                query.to = Some(value.to_string());
            }
            "to" | "branch" => {
                return Err(format!(
                    "A node's impact always reads its own branch, so {}= does not apply. For \
                     another revision read cairn:@/impact?to={value}.",
                    param.key
                ))
            }
            "from" => {
                return Err(
                    "impact compares a revision with where it forked from the default branch, so \
                     from= does not apply. To rank from chosen files, name them with files=PATH,PATH."
                        .to_string(),
                )
            }
            "profile" => {
                query.profile = match value {
                    "check" => ImpactProfile::Check,
                    "explore" => ImpactProfile::Explore,
                    _ => return Err(format!("Invalid profile '{value}'. Expected check or explore.")),
                };
            }
            "limit" => {
                query.limit = value
                    .parse()
                    .ok()
                    .filter(|limit| (1..=MAX_LIMIT).contains(limit))
                    .ok_or_else(|| format!("limit must be between 1 and {MAX_LIMIT}"))?;
            }
            "format" if value == "json" => query.json = true,
            "format" => return Err(format!("Invalid format '{value}'. Expected json.")),
            other => {
                let accepted = if accepts_to {
                    "files, symbols, to, profile, limit, format"
                } else {
                    "files, symbols, profile, limit, format"
                };
                return Err(format!(
                    "Unsupported query parameter '{other}' for impact; accepted: {accepted}"
                ));
            }
        }
    }
    Ok(query)
}
