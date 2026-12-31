use cairn_common::wire_vocabulary::{PlatformSpec, EXECUTOR_ARCHES};
use turso::Value;

pub fn text_in_list(values: &[String]) -> (String, Vec<Value>) {
    let placeholders = placeholders(values.len());
    let params = values
        .iter()
        .map(|value| Value::Text(value.clone()))
        .collect();
    (placeholders, params)
}

// WHY: a bound json_each list loses to a competing equality on another indexed
// column, so each value is bound as its own placeholder.
pub fn placeholders(n: usize) -> String {
    (0..n).map(|_| "?").collect::<Vec<_>>().join(", ")
}

pub fn verdict_platform_in(
    prefix: &str,
    platforms: &[String],
    first: usize,
) -> (String, Vec<Value>) {
    let (mut bare, mut qualified) = (Vec::new(), Vec::new());
    for (index, platform) in platforms.iter().enumerate() {
        let marker = format!("?{}", first + index);
        match PlatformSpec::of(platform).arch {
            Some(_) => qualified.push(marker),
            None => bare.push(marker),
        }
    }
    let bare_arm = format!("{prefix}verdict_platform IN ({})", bare.join(","));
    let qualified_arm = format!(
        "({prefix}verdict_platform || '/' || {prefix}verdict_arch) IN ({})",
        qualified.join(",")
    );
    let predicate = match (bare.is_empty(), qualified.is_empty()) {
        (_, true) => bare_arm,
        (true, false) => qualified_arm,
        (false, false) => format!("({bare_arm} OR {qualified_arm})"),
    };
    let values = platforms
        .iter()
        .map(|platform| Value::Text(platform.clone()))
        .collect();
    (predicate, values)
}

pub fn verdict_arch_clause(prefix: &str, os: &str, counted: &[String]) -> String {
    let arches: Vec<Option<&str>> = counted
        .iter()
        .map(|platform| PlatformSpec::of(platform))
        .filter(|platform| platform.os.eq_ignore_ascii_case(os))
        .map(|platform| platform.arch)
        .collect();
    if arches.is_empty() || arches.contains(&None) {
        return String::new();
    }
    let known: Vec<String> = EXECUTOR_ARCHES
        .iter()
        .filter(|arch| arches.contains(&Some(**arch)))
        .map(|arch| format!("'{arch}'"))
        .collect();
    if known.is_empty() {
        return " AND 0".to_string();
    }
    format!(" AND {prefix}verdict_arch IN ({})", known.join(","))
}

// WHY: keeps each bound statement under the engine's bind-variable limit.
pub const IN_LIST_CHUNK: usize = 500;

// WHY: a connection caches a compiled statement by its text, so a bound list is filled up to a
// power of two by repeating an entry; `IN` matches a repeated id once.
pub fn filled_list<T: Clone>(chunk: &[T]) -> Vec<T> {
    let mut filled = chunk.to_vec();
    if let Some(first) = chunk.first() {
        let size = chunk.len().next_power_of_two().min(IN_LIST_CHUNK);
        filled.resize(size.max(chunk.len()), first.clone());
    }
    filled
}

pub async fn each_listed_row(
    conn: &crate::storage::TrackedConnection,
    ids: &[String],
    sql: impl Fn(&str) -> String,
    mut each: impl FnMut(&turso::Row) -> crate::storage::DbResult<()>,
) -> crate::storage::DbResult<()> {
    for chunk in ids.chunks(IN_LIST_CHUNK) {
        let (list, params) = text_in_list(&filled_list(chunk));
        let mut rows = conn.query(&sql(&list), params).await?;
        while let Some(row) = rows.next().await? {
            each(&row)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{placeholders, verdict_arch_clause, verdict_platform_in};

    #[test]
    fn a_verdict_platform_predicate_reads_the_architecture_only_when_one_is_named() {
        let list = |platforms: &[&str]| platforms.iter().map(|p| p.to_string()).collect::<Vec<_>>();
        let predicate = |platforms: &[&str]| verdict_platform_in("o.", &list(platforms), 7).0;
        assert_eq!(
            predicate(&["linux", "macos"]),
            "o.verdict_platform IN (?7,?8)"
        );
        assert_eq!(
            predicate(&["linux/x86_64"]),
            "(o.verdict_platform || '/' || o.verdict_arch) IN (?7)"
        );
        assert_eq!(
            predicate(&["linux/x86_64", "macos"]),
            "(o.verdict_platform IN (?8) OR (o.verdict_platform || '/' || o.verdict_arch) IN (?7))"
        );
        let clause = |counted: &[&str]| verdict_arch_clause("o.", "linux", &list(counted));
        for unrestricted in [&[][..], &["linux"], &["macos/aarch64"]] {
            assert_eq!(clause(unrestricted), "", "{unrestricted:?}");
        }
        assert_eq!(
            clause(&["linux/x86_64", "macos"]),
            " AND o.verdict_arch IN ('x86_64')"
        );
        assert_eq!(
            clause(&["linux/aarch64", "linux/x86_64"]),
            " AND o.verdict_arch IN ('x86_64','aarch64')"
        );
        assert_eq!(clause(&["linux/'; --"]), " AND 0");
    }

    #[tokio::test]
    async fn a_listed_read_returns_each_row_once_and_repeats_its_text_as_the_list_grows() {
        let db = crate::storage::migrated_test_db("listed-rows").await;
        db.execute_script(
            "CREATE TABLE listed (id TEXT PRIMARY KEY, grp TEXT);
             CREATE INDEX listed_grp ON listed(grp);
             INSERT INTO listed VALUES ('a','x'), ('b','x'), ('c','y'), ('d','z');",
        )
        .await
        .unwrap();
        for (column, ids, expected) in [
            ("id", vec!["a", "b", "c"], vec!["a", "b", "c"]),
            ("grp", vec!["x", "y", "absent"], vec!["a", "b", "c"]),
            ("id", vec![], vec![]),
        ] {
            let ids: Vec<String> = ids.into_iter().map(String::from).collect();
            let mut found = db
                .read(move |conn| {
                    let ids = ids.clone();
                    Box::pin(async move {
                        let mut found = Vec::new();
                        super::each_listed_row(
                            conn,
                            &ids,
                            |list| format!("SELECT id FROM listed WHERE {column} IN ({list})"),
                            |row| {
                                found.push(crate::storage::RowExt::text(row, 0)?);
                                Ok(())
                            },
                        )
                        .await?;
                        Ok(found)
                    })
                })
                .await
                .unwrap();
            found.sort();
            assert_eq!(found, expected, "{column}");
        }
        for count in 9..=16 {
            let ids: Vec<usize> = (0..count).collect();
            let filled = super::filled_list(&ids);
            assert_eq!(filled.len(), 16, "{count} ids");
            assert_eq!(filled[..count], ids);
        }
        assert_eq!(super::filled_list(&[7; 300]).len(), super::IN_LIST_CHUNK);
    }

    #[test]
    fn placeholders_join_one_marker_per_value() {
        assert_eq!(placeholders(0), "");
        assert_eq!(placeholders(1), "?");
        assert_eq!(placeholders(3), "?, ?, ?");
    }
}
