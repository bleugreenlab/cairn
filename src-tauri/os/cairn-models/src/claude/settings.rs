use std::path::Path;

use serde_json::{Map, Value};

pub const SETTINGS_FILE: &str = "settings.json";

pub const CLEANUP_PERIOD_KEY: &str = "cleanupPeriodDays";

pub const CLAUDE_CLEANUP_PERIOD_DAYS: u32 = 3650;

pub fn ensure_cleanup_period(home: &Path) -> Result<bool, String> {
    let path = home.join(SETTINGS_FILE);
    let mut settings = match std::fs::read_to_string(&path) {
        Ok(raw) if raw.trim().is_empty() => Map::new(),
        Ok(raw) => match serde_json::from_str::<Value>(&raw) {
            Ok(Value::Object(settings)) => settings,
            Ok(_) => return Err(format!("{} is not a JSON object", path.display())),
            Err(err) => return Err(format!("{} is not valid JSON: {err}", path.display())),
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Map::new(),
        Err(err) => return Err(format!("Failed to read {}: {err}", path.display())),
    };
    let wanted = Value::from(CLAUDE_CLEANUP_PERIOD_DAYS);
    if settings.get(CLEANUP_PERIOD_KEY) == Some(&wanted) {
        return Ok(false);
    }
    settings.insert(CLEANUP_PERIOD_KEY.to_string(), wanted);
    let rendered = serde_json::to_string_pretty(&Value::Object(settings))
        .map_err(|err| format!("Failed to render {}: {err}", path.display()))?;
    // WHY: a CLI starting on this home may read the file at any moment, so it
    // must see the old file or the new one, never a torn write.
    let staged = home.join(format!(
        "{SETTINGS_FILE}.cairn-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let written = std::fs::write(&staged, format!("{rendered}\n"))
        .and_then(|()| std::fs::rename(&staged, &path));
    if let Err(err) = written {
        let _ = std::fs::remove_file(&staged);
        return Err(format!("Failed to write {}: {err}", path.display()));
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(home: &Path) -> Value {
        serde_json::from_str(&std::fs::read_to_string(home.join(SETTINGS_FILE)).unwrap()).unwrap()
    }

    #[test]
    fn a_fresh_home_gains_the_period_and_a_second_call_writes_nothing() {
        let home = tempfile::tempdir().unwrap();
        assert!(ensure_cleanup_period(home.path()).unwrap());
        assert_eq!(
            read(home.path()),
            serde_json::json!({ "cleanupPeriodDays": 3650 })
        );

        let before = std::fs::metadata(home.path().join(SETTINGS_FILE))
            .unwrap()
            .modified()
            .unwrap();
        assert!(!ensure_cleanup_period(home.path()).unwrap());
        let after = std::fs::metadata(home.path().join(SETTINGS_FILE))
            .unwrap()
            .modified()
            .unwrap();
        assert_eq!(before, after);
        let leftovers: Vec<_> = std::fs::read_dir(home.path())
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name())
            .collect();
        assert_eq!(leftovers, [SETTINGS_FILE]);
    }

    #[test]
    fn other_settings_are_kept_and_a_different_period_is_replaced() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join(SETTINGS_FILE),
            r#"{"theme":"dark","cleanupPeriodDays":30,"env":{"A":"1"}}"#,
        )
        .unwrap();
        assert!(ensure_cleanup_period(home.path()).unwrap());
        assert_eq!(
            read(home.path()),
            serde_json::json!({ "theme": "dark", "cleanupPeriodDays": 3650, "env": { "A": "1" } })
        );
    }

    #[test]
    fn a_file_that_is_not_an_object_is_refused_and_left_alone() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join(SETTINGS_FILE), "[1,2]").unwrap();
        assert!(ensure_cleanup_period(home.path()).is_err());
        assert_eq!(
            std::fs::read_to_string(home.path().join(SETTINGS_FILE)).unwrap(),
            "[1,2]"
        );
    }
}
