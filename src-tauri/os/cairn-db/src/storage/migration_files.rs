use std::collections::BTreeMap;

pub const CUTOVER: u32 = 288;

pub const VERSION_DIGITS: usize = 4;

pub const PROVISIONAL_PREFIX: &str = "NEXT";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebuildSpec {
    Conserved(String),
    Reshaped(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StemKind {
    Bound { version: u32, name: String },
    Provisional { name: String },
}

impl StemKind {
    pub fn name(&self) -> &str {
        match self {
            Self::Bound { name, .. } | Self::Provisional { name } => name,
        }
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.split('_').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

pub fn parse_stem(stem: &str) -> Result<StemKind, String> {
    if let Some(rest) = stem.strip_prefix(PROVISIONAL_PREFIX) {
        let rest = match rest.as_bytes() {
            [b'_', ..] => &rest[1..],
            [digit, b'_', ..] if digit.is_ascii_digit() => &rest[2..],
            _ => {
                return Err(format!(
                "`{stem}` opens with NEXT but is not `NEXT_name` or `NEXT<k>_name` (one digit k)"
            ))
            }
        };
        if !valid_name(rest) {
            return Err(format!(
                "`{stem}` must name the migration in lowercase words joined by `_` after its prefix"
            ));
        }
        return Ok(StemKind::Provisional {
            name: rest.to_string(),
        });
    }
    let digits = stem.bytes().take_while(u8::is_ascii_digit).count();
    if digits != VERSION_DIGITS || stem.as_bytes().get(VERSION_DIGITS) != Some(&b'_') {
        return Err(format!(
            "`{stem}` must be NNNN_name (four digits) or NEXT_name, for example NEXT_add_issue_state"
        ));
    }
    let name = &stem[VERSION_DIGITS + 1..];
    if !valid_name(name) {
        return Err(format!(
            "`{stem}` must name the migration in lowercase words joined by `_` after its number"
        ));
    }
    Ok(StemKind::Bound {
        version: stem[..VERSION_DIGITS]
            .parse()
            .map_err(|_| format!("`{stem}` has an unreadable number"))?,
        name: name.to_string(),
    })
}

pub fn apply_order_key(stem: &str, kind: &StemKind) -> (u8, u32, String) {
    match kind {
        StemKind::Bound { version, .. } => (0, *version, String::new()),
        StemKind::Provisional { .. } => (1, 0, stem.to_string()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Headers {
    pub rebuild_fk_off: Option<Vec<RebuildSpec>>,
}

pub fn parse_headers(file: &str, sql: &str) -> Result<Headers, String> {
    let mut lineage = None;
    let mut rebuild = None;
    for (index, line) in sql.lines().enumerate() {
        let Some((key, value)) = header_line(line) else {
            break;
        };
        match (index, key) {
            (0, "lineage") => {
                match value {
                    "shared" | "private" => lineage = Some(()),
                    other => {
                        return Err(format!(
                            "{file}: `-- lineage: {other}` names no lineage; write shared or private"
                        ))
                    }
                }
            }
            (_, "lineage") => {
                return Err(format!(
                    "{file}: `-- lineage:` must be the file's first line, and appear once"
                ))
            }
            (_, "rebuild-fk-off") if rebuild.is_none() => {
                rebuild = Some(parse_rebuild_checks(file, value)?);
            }
            (_, "rebuild-fk-off") => {
                return Err(format!("{file}: `-- rebuild-fk-off:` appears twice"))
            }
            (_, other) => {
                return Err(format!(
                    "{file}: unknown header `-- {other}:`; the headers are `-- lineage:` and `-- rebuild-fk-off:`"
                ))
            }
        }
    }
    let Some(()) = lineage else {
        return Err(format!(
            "{file}: a migration after {CUTOVER:04} opens with `-- lineage: shared|private`"
        ));
    };
    Ok(Headers {
        rebuild_fk_off: rebuild,
    })
}

fn header_line(line: &str) -> Option<(&str, &str)> {
    let rest = line.strip_prefix("-- ")?;
    let (key, value) = rest.split_once(':')?;
    let well_formed = !key.is_empty()
        && key.as_bytes()[0].is_ascii_lowercase()
        && key.bytes().all(|b| b.is_ascii_lowercase() || b == b'-');
    well_formed.then(|| (key, value.trim()))
}

fn parse_rebuild_checks(file: &str, value: &str) -> Result<Vec<RebuildSpec>, String> {
    if value == "none" {
        return Ok(Vec::new());
    }
    value
        .split(',')
        .map(str::trim)
        .map(|item| {
            let parsed = item
                .strip_suffix(')')
                .and_then(|item| item.split_once('('))
                .filter(|(_, table)| {
                    !table.is_empty()
                        && table
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                });
            match parsed {
                Some(("Conserved", table)) => Ok(RebuildSpec::Conserved(table.to_string())),
                Some(("Reshaped", table)) => Ok(RebuildSpec::Reshaped(table.to_string())),
                _ => Err(format!(
                    "{file}: `-- rebuild-fk-off:` takes `none` or a comma-separated list of \
                     Conserved(table) and Reshaped(table); `{item}` is neither"
                )),
            }
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailMigration {
    pub stem: String,
    pub headers: Headers,
}

pub fn derive_tail(files: &[(String, String)]) -> Result<Vec<TailMigration>, String> {
    let mut tail: Vec<((u8, u32, String), TailMigration)> = Vec::new();
    let mut numbers: BTreeMap<u32, &str> = BTreeMap::new();
    let mut names: BTreeMap<String, &str> = BTreeMap::new();
    for (file, content) in files {
        let Some(stem) = file.strip_suffix(".sql") else {
            continue;
        };
        if stem.starts_with('.') {
            continue;
        }
        let kind = parse_stem(stem).map_err(|error| format!("{file}: {error}"))?;
        if let StemKind::Bound { version, .. } = &kind {
            if let Some(other) = numbers.insert(*version, file) {
                return Err(format!(
                    "{other} and {file} both take migration {version:04}. A landing binds each \
                     number once; rename the one this branch added to NEXT_<name>.sql and the \
                     landing will number it"
                ));
            }
            if *version <= CUTOVER {
                continue;
            }
        }
        if let Some(other) = names.insert(kind.name().to_string(), file) {
            return Err(format!(
                "{other} and {file} both name a migration `{}`; a migration's name identifies it",
                kind.name()
            ));
        }
        let headers = parse_headers(file, content)?;
        tail.push((
            apply_order_key(stem, &kind),
            TailMigration {
                stem: stem.to_string(),
                headers,
            },
        ));
    }
    tail.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(tail.into_iter().map(|(_, migration)| migration).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(name: &str, content: &str) -> (String, String) {
        (name.to_string(), content.to_string())
    }

    #[test]
    fn every_stem_form_is_read_and_anything_else_refused() {
        assert_eq!(
            parse_stem("0900_landing_allocations"),
            Ok(StemKind::Bound {
                version: 900,
                name: "landing_allocations".into()
            })
        );
        assert_eq!(
            parse_stem("NEXT_landing_allocations"),
            Ok(StemKind::Provisional {
                name: "landing_allocations".into()
            })
        );
        assert_eq!(
            parse_stem("NEXT2_second"),
            Ok(StemKind::Provisional {
                name: "second".into()
            })
        );
        for bad in ["NEXT_", "NEXT12_x", "284_x", "0284x", "0284_X", "0284_a__b"] {
            assert!(parse_stem(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_tail_is_numbers_then_provisional_stems_in_lexical_order() {
        let header = "-- lineage: shared\nSELECT 1;\n";
        let tail = derive_tail(&[
            file("NEXT_b.sql", header),
            file("0901_c.sql", header),
            file("0003_frozen.sql", "SELECT 1;"),
            file("NEXT1_a.sql", header),
            file("0900_d.sql", header),
            file("README.md", ""),
        ])
        .unwrap();
        let stems: Vec<&str> = tail.iter().map(|m| m.stem.as_str()).collect();
        assert_eq!(stems, ["0900_d", "0901_c", "NEXT1_a", "NEXT_b"]);
    }

    #[test]
    fn headers_refuse_team_and_declare_rebuild_checks() {
        let error =
            parse_headers("f.sql", &format!("-- lineage: {}\nSELECT 1;", "team")).unwrap_err();
        assert!(error.contains("shared"), "{error}");
        assert!(error.contains("private"), "{error}");
        assert_eq!(
            parse_headers(
                "f.sql",
                "-- lineage: private\n-- rebuild-fk-off: Conserved(jobs), Reshaped(issues)\nSELECT 1;"
            ),
            Ok(Headers {
                rebuild_fk_off: Some(vec![
                    RebuildSpec::Conserved("jobs".into()),
                    RebuildSpec::Reshaped("issues".into())
                ])
            })
        );
        assert_eq!(
            parse_headers("f.sql", "-- lineage: shared\n-- rebuild-fk-off: none\n")
                .unwrap()
                .rebuild_fk_off,
            Some(Vec::new())
        );
    }

    #[test]
    fn a_missing_or_unknown_header_names_the_file() {
        for (sql, needle) in [
            ("CREATE TABLE t (x);", "opens with `-- lineage:"),
            ("-- lineage: everywhere\n", "names no lineage"),
            (
                "-- lineage: shared\n-- linage: private\n",
                "unknown header `-- linage:`",
            ),
            (
                "-- rebuild-fk-off: none\n-- lineage: shared\n",
                "first line",
            ),
            (
                "-- lineage: shared\n-- rebuild-fk-off: Kept(jobs)\n",
                "Kept(jobs)",
            ),
        ] {
            let error = parse_headers("0284_x.sql", sql).unwrap_err();
            assert!(error.contains(needle), "{error}");
        }
    }

    #[test]
    fn two_files_on_one_number_or_one_name_are_refused() {
        let header = "-- lineage: shared\n";
        derive_tail(&[file("0900_a.sql", header), file("0900_b.sql", header)]).unwrap_err();
        derive_tail(&[file("0900_a.sql", header), file("NEXT_a.sql", header)]).unwrap_err();
        derive_tail(&[
            file("0007_old.sql", "SELECT 1;"),
            file("0007_new.sql", header),
        ])
        .unwrap_err();
    }
}
