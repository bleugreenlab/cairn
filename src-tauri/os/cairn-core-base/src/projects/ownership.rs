use std::collections::{BTreeMap, BTreeSet};

pub const OWNER_COLUMNS: &[&str] = &[
    "project_id",
    "project_key",
    "issue_id",
    "thread_id",
    "execution_id",
    "job_id",
    "run_id",
    "session_id",
];

pub fn project_owned(
    columns: &BTreeMap<String, Vec<String>>,
    references: &[(String, String)],
) -> BTreeSet<String> {
    let mut owned = BTreeSet::from(["projects".to_string()]);
    owned.extend(
        columns
            .iter()
            .filter(|(_, names)| {
                names
                    .iter()
                    .any(|column| OWNER_COLUMNS.contains(&column.as_str()))
            })
            .map(|(table, _)| table.clone()),
    );
    loop {
        let discovered: Vec<String> = references
            .iter()
            .filter(|(child, parent)| owned.contains(parent) && !owned.contains(child))
            .map(|(child, _)| child.clone())
            .collect();
        if discovered.is_empty() {
            return owned;
        }
        owned.extend(discovered);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ownership_follows_owner_columns_then_references_transitively() {
        let columns = BTreeMap::from([
            ("projects".to_string(), vec!["id".to_string()]),
            (
                "jobs".to_string(),
                vec!["id".to_string(), "project_id".to_string()],
            ),
            ("job_notes".to_string(), vec!["job".to_string()]),
            ("note_marks".to_string(), vec!["note".to_string()]),
            ("settings".to_string(), vec!["key".to_string()]),
        ]);
        let references = [
            ("note_marks".to_string(), "job_notes".to_string()),
            ("job_notes".to_string(), "jobs".to_string()),
        ];
        assert_eq!(
            project_owned(&columns, &references),
            BTreeSet::from([
                "job_notes".to_string(),
                "jobs".to_string(),
                "note_marks".to_string(),
                "projects".to_string(),
            ])
        );
    }
}
