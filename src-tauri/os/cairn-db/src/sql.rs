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

    #[test]
    fn placeholders_join_one_marker_per_value() {
        assert_eq!(placeholders(0), "");
        assert_eq!(placeholders(1), "?");
        assert_eq!(placeholders(3), "?, ?, ?");
    }
}
