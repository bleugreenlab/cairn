use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};

use crate::storage::{DbResult, LocalDb, RowExt};

pub const TRANSCRIPT_EVENT_SINK: &str = "transcript_event";

pub const ARCHIVAL_BLOB_SINK: &str = "archival_blob";

pub const HISTORY_PACK_SINK: &str = "history_pack";

pub const RUN_BATCH_PAYLOAD_SINK: &str = "run_batch_payload";

pub const TOOL_CALL_PAYLOAD_SINK: &str = "tool_call_payload";

pub const WITHHELD_PREFIX: &str = "content withheld: quarantined by disclosure incident";

pub fn withheld_notice(incident_id: &str) -> String {
    format!(
        "[{WITHHELD_PREFIX} {incident_id}. The stored record carries a credential that was \
         disclosed; it is retained for forensics and withheld from serving. See \
         `cairn://grants?view=incidents`.]"
    )
}

#[derive(Debug, Default)]
pub struct QuarantineSet {
    withheld: HashMap<(String, String), String>,
}

impl QuarantineSet {
    pub fn from_entries(rows: impl IntoIterator<Item = (String, String, String)>) -> Self {
        Self {
            withheld: rows
                .into_iter()
                .map(|(sink, locator, incident)| ((sink, locator), incident))
                .collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.withheld.is_empty()
    }

    pub fn len(&self) -> usize {
        self.withheld.len()
    }

    pub fn withheld_by(&self, sink: &str, locator: &str) -> Option<&str> {
        self.withheld
            .get(&(sink.to_string(), locator.to_string()))
            .map(String::as_str)
    }

    fn absorb(&mut self, other: &QuarantineSet) {
        for (address, incident) in &other.withheld {
            self.withheld.insert(address.clone(), incident.clone());
        }
    }
}

#[derive(Debug)]
pub struct Quarantine {
    state: RwLock<QuarantineState>,
}

#[derive(Debug, Default)]
struct QuarantineState {
    per_database: BTreeMap<PathBuf, Arc<QuarantineSet>>,
    merged: Arc<QuarantineSet>,
}

impl Default for Quarantine {
    fn default() -> Self {
        Self::new()
    }
}

impl Quarantine {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(QuarantineState::default()),
        }
    }

    pub fn snapshot(&self) -> Arc<QuarantineSet> {
        self.state
            .read()
            .expect("quarantine snapshot lock poisoned")
            .merged
            .clone()
    }

    pub fn install_for(&self, source: &Path, set: QuarantineSet) {
        let mut state = self
            .state
            .write()
            .expect("quarantine snapshot lock poisoned");
        state
            .per_database
            .insert(source.to_path_buf(), Arc::new(set));

        state.merged = if state.per_database.len() == 1 {
            state
                .per_database
                .values()
                .next()
                .expect("one source")
                .clone()
        } else {
            let mut union = QuarantineSet::default();
            for set in state.per_database.values() {
                union.absorb(set);
            }
            Arc::new(union)
        };
    }

    pub async fn refresh(&self, db: &LocalDb) -> DbResult<usize> {
        let set = load_quarantine_set(db).await?;
        let count = set.len();
        self.install_for(db.path(), set);
        Ok(count)
    }
}

pub fn quarantine() -> &'static Quarantine {
    static QUARANTINE: OnceLock<Quarantine> = OnceLock::new();
    QUARANTINE.get_or_init(Quarantine::new)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedRecord {
    pub sink: String,
    pub locator: String,
    pub incident_id: String,
    pub quarantined_at: i64,
    pub released_at: Option<i64>,
    pub released_by: Option<String>,
}

pub async fn load_quarantine_set(db: &LocalDb) -> DbResult<QuarantineSet> {
    let rows: Vec<(String, String, String)> = db
        .read(|conn| {
            Box::pin(async move {
                let mut out = Vec::new();
                let mut rows = conn
                    .query(
                        "SELECT sink, locator, incident_id FROM quarantined_records \
                         WHERE released_at IS NULL",
                        (),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.text(1)?, row.text(2)?));
                }
                DbResult::Ok(out)
            })
        })
        .await?;
    Ok(QuarantineSet::from_entries(rows))
}

pub async fn quarantine_record(
    db: &LocalDb,
    sink: &str,
    locator: &str,
    incident_id: &str,
    at: i64,
) -> DbResult<()> {
    db.execute(
        "INSERT INTO quarantined_records (sink, locator, incident_id, quarantined_at) \
         VALUES (?1, ?2, ?3, ?4) \
         ON CONFLICT(sink, locator) DO UPDATE SET \
           incident_id = excluded.incident_id, \
           quarantined_at = excluded.quarantined_at, \
           released_at = NULL, \
           released_by = NULL",
        (sink, locator, incident_id, at),
    )
    .await?;
    quarantine().refresh(db).await?;
    Ok(())
}

pub async fn release_record(
    db: &LocalDb,
    sink: &str,
    locator: &str,
    released_by: &str,
    at: i64,
) -> DbResult<bool> {
    let changed = db
        .execute(
            "UPDATE quarantined_records SET released_at = ?1, released_by = ?2 \
             WHERE sink = ?3 AND locator = ?4 AND released_at IS NULL",
            (at, released_by, sink, locator),
        )
        .await?;
    quarantine().refresh(db).await?;
    Ok(changed > 0)
}

pub async fn list_quarantined(db: &LocalDb) -> DbResult<Vec<QuarantinedRecord>> {
    db.read(|conn| {
        Box::pin(async move {
            let mut out = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT sink, locator, incident_id, quarantined_at, released_at, released_by \
                     FROM quarantined_records ORDER BY quarantined_at DESC",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                out.push(QuarantinedRecord {
                    sink: row.text(0)?,
                    locator: row.text(1)?,
                    incident_id: row.text(2)?,
                    quarantined_at: row.i64(3)?,
                    released_at: row.opt_i64(4)?,
                    released_by: row.opt_text(5)?,
                });
            }
            DbResult::Ok(out)
        })
    })
    .await
}

pub fn withhold_quarantined(events: &mut [crate::models::Event]) {
    withhold_each(events, |_, _| {});
}

pub fn withhold_quarantined_reporting(events: &mut [crate::models::Event]) -> Vec<Option<String>> {
    withhold_reporting_under(events, &[TRANSCRIPT_EVENT_SINK])
}

pub fn withhold_pack_rows_reporting(events: &mut [crate::models::Event]) -> Vec<Option<String>> {
    withhold_reporting_under(events, &[TRANSCRIPT_EVENT_SINK, HISTORY_PACK_SINK])
}

fn withhold_reporting_under(
    events: &mut [crate::models::Event],
    sinks: &[&str],
) -> Vec<Option<String>> {
    let mut withheld = vec![None; events.len()];
    withhold_each_under(events, sinks, |index, incident| {
        withheld[index] = Some(incident.to_string())
    });
    withheld
}

fn withhold_each(events: &mut [crate::models::Event], on_withheld: impl FnMut(usize, &str)) {
    withhold_each_under(events, &[TRANSCRIPT_EVENT_SINK], on_withheld)
}

fn withhold_each_under(
    events: &mut [crate::models::Event],
    sinks: &[&str],
    mut on_withheld: impl FnMut(usize, &str),
) {
    let set = quarantine().snapshot();
    if set.is_empty() {
        return;
    }
    for (index, event) in events.iter_mut().enumerate() {
        let Some(incident) = sinks
            .iter()
            .find_map(|sink| set.withheld_by(sink, &event.id))
        else {
            continue;
        };
        event.data = withheld_event_data(&event.data, incident);
        on_withheld(index, incident);
    }
}

fn withheld_event_data(data: &str, incident_id: &str) -> String {
    // WHY: keys are the camelCase serialization of `TranscriptEvent`.
    const CARRIED: [&str; 5] = [
        "eventType",
        "sessionId",
        "parentToolUseId",
        "toolUseId",
        "toolName",
    ];

    let mut out = serde_json::Map::new();
    if let Ok(serde_json::Value::Object(original)) = serde_json::from_str(data) {
        for key in CARRIED {
            if let Some(value) = original.get(key) {
                out.insert(key.to_string(), value.clone());
            }
        }
        if let Some(is_error) = original.get("isError") {
            out.insert("isError".to_string(), is_error.clone());
        }
    }
    out.entry("isError")
        .or_insert(serde_json::Value::Bool(false));
    out.insert(
        "content".to_string(),
        serde_json::Value::String(withheld_notice(incident_id)),
    );
    serde_json::to_string(&serde_json::Value::Object(out))
        .unwrap_or_else(|_| format!("{{\"content\":{:?}}}", withheld_notice(incident_id)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_withheld_record_names_its_incident() {
        let set = QuarantineSet::from_entries([(
            TRANSCRIPT_EVENT_SINK.to_string(),
            "event-1".to_string(),
            "incident-9".to_string(),
        )]);
        assert!(!set.is_empty());
        assert_eq!(
            set.withheld_by(TRANSCRIPT_EVENT_SINK, "event-1"),
            Some("incident-9")
        );
        assert_eq!(set.withheld_by(TRANSCRIPT_EVENT_SINK, "event-2"), None);
        assert_eq!(set.withheld_by("process_log", "event-1"), None);
    }

    #[test]
    fn one_database_never_clobbers_another() {
        let quarantine = Quarantine::new();
        let private = Path::new("/tmp/private.db");
        let team = Path::new("/tmp/team.db");

        quarantine.install_for(
            private,
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                "event-private".to_string(),
                "incident-p".to_string(),
            )]),
        );
        quarantine.install_for(
            team,
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                "event-team".to_string(),
                "incident-t".to_string(),
            )]),
        );

        let set = quarantine.snapshot();
        assert_eq!(
            set.withheld_by(TRANSCRIPT_EVENT_SINK, "event-private"),
            Some("incident-p"),
            "arming the team replica un-withheld the private database's record"
        );
        assert_eq!(
            set.withheld_by(TRANSCRIPT_EVENT_SINK, "event-team"),
            Some("incident-t")
        );

        quarantine.install_for(team, QuarantineSet::default());
        let set = quarantine.snapshot();
        assert_eq!(
            set.withheld_by(TRANSCRIPT_EVENT_SINK, "event-private"),
            Some("incident-p")
        );
        assert_eq!(set.withheld_by(TRANSCRIPT_EVENT_SINK, "event-team"), None);
    }

    #[test]
    fn withholding_keeps_linkage_and_drops_every_text_field() {
        let data = serde_json::json!({
            "eventType": "tool_result",
            "sessionId": "session-1",
            "parentToolUseId": "parent-1",
            "toolUseId": "use-1",
            "toolName": "Bash",
            "isError": true,
            "content": "export TOKEN=ghp_realcredentialvalue",
            "toolResult": "ghp_realcredentialvalue",
            "thinking": "the key is ghp_realcredentialvalue",
            "toolInput": {"command": "echo ghp_realcredentialvalue"},
            "raw": {"echo": "ghp_realcredentialvalue"},
        })
        .to_string();

        let withheld = withheld_event_data(&data, "incident-9");

        assert!(!withheld.contains("ghp_realcredentialvalue"));
        let parsed: serde_json::Value = serde_json::from_str(&withheld).unwrap();
        assert_eq!(parsed["eventType"], "tool_result");
        assert_eq!(parsed["sessionId"], "session-1");
        assert_eq!(parsed["parentToolUseId"], "parent-1");
        assert_eq!(parsed["toolUseId"], "use-1");
        assert_eq!(parsed["toolName"], "Bash");
        assert_eq!(parsed["isError"], true);
        for dropped in ["toolResult", "thinking", "toolInput", "raw"] {
            assert!(parsed.get(dropped).is_none(), "{dropped} survived");
        }
    }

    #[test]
    fn an_unknown_field_is_dropped_rather_than_carried() {
        let data = serde_json::json!({
            "eventType": "assistant",
            "fieldInventedNextYear": "ghp_realcredentialvalue",
        })
        .to_string();
        let withheld = withheld_event_data(&data, "incident-9");
        assert!(!withheld.contains("ghp_realcredentialvalue"));
        assert!(!withheld.contains("fieldInventedNextYear"));
    }

    #[test]
    fn unparseable_data_is_replaced_rather_than_passed_through() {
        let withheld = withheld_event_data("ghp_realcredentialvalue not json", "incident-9");
        assert!(!withheld.contains("ghp_realcredentialvalue"));
        assert!(withheld.contains("incident-9"));
    }
}
