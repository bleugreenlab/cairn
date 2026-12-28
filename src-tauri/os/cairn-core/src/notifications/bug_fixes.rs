use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

use super::{derive, NotificationAction, NotificationKind, OperatorNotification, ProjectRef};
use crate::orchestrator::Orchestrator;
use crate::updates::{desktop_version, DesktopVersion, RunningVersion};

pub const RECEIPTS_TABLE: &str = "bug_report_receipts";
const KEPT_RECEIPTS: i64 = 500;
const LISTED_FIXES: usize = 5;
const TEXT_CHARS: usize = 200;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const ASK_TIMEOUT: Duration = Duration::from_secs(5);

static CHECKING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Serialize)]
struct Question<'a> {
    receipts: &'a [String],
}

#[derive(Deserialize)]
struct Answer {
    outcomes: Vec<Outcome>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Outcome {
    receipt: String,
    fixed_in: String,
    note: String,
}

fn plain_line(text: &str) -> String {
    let hidden = |c: char| matches!(c, '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}');
    let spaced: String = text
        .chars()
        .filter(|c| !hidden(*c))
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let line = spaced.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(TEXT_CHARS) {
        Some((end, _)) => format!("{}…", &line[..end]),
        None => line,
    }
}

pub async fn remember_receipt(
    db: &LocalDb,
    receipt: &str,
    title: &str,
    now: i64,
) -> Result<(), String> {
    let well_formed = receipt.len() == 43
        && receipt
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !well_formed {
        return Err("the service returned a malformed receipt".into());
    }
    db.execute(
        "INSERT INTO bug_report_receipts (receipt, title, filed_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(receipt) DO NOTHING",
        params![receipt, plain_line(title), now],
    )
    .await
    .map_err(|error| error.to_string())?;
    db.execute(
        "DELETE FROM bug_report_receipts WHERE receipt NOT IN (
           SELECT receipt FROM bug_report_receipts ORDER BY filed_at DESC, rowid DESC LIMIT ?1)",
        params![KEPT_RECEIPTS],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, Copy)]
pub enum UpdateOffer<'a> {
    Unknown,
    Nothing,
    Version(&'a str),
}

impl<'a> UpdateOffer<'a> {
    fn with_fix(self, fixed: DesktopVersion) -> Option<&'a str> {
        match self {
            Self::Version(offered) if desktop_version(offered) >= Some(fixed) => Some(offered),
            _ => None,
        }
    }
}

pub async fn check_bug_fixes(
    orch: &Orchestrator,
    offered: UpdateOffer<'_>,
) -> Result<bool, String> {
    let endpoint = format!("{}/outcomes", orch.anon_device_manager.bug_report_url());
    check_bug_fixes_at(orch, &endpoint, crate::updates::running_version(), offered).await
}

#[doc(hidden)]
pub async fn check_bug_fixes_at(
    orch: &Orchestrator,
    endpoint: &str,
    running: RunningVersion<'_>,
    offered: UpdateOffer<'_>,
) -> Result<bool, String> {
    let _checking = CHECKING.lock().await;
    let db = &orch.db.local;
    if reconcile_offer(db, offered).await? {
        announce_change(orch);
    }
    if !crate::config::settings::load_settings(&orch.config_dir).bug_reports {
        return Ok(false);
    }
    let waiting = db
        .query_all(
            "SELECT receipt FROM bug_report_receipts WHERE notice_key IS NULL
              ORDER BY filed_at DESC LIMIT ?1",
            params![KEPT_RECEIPTS],
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    if waiting.is_empty() {
        return Ok(false);
    }
    let outcomes = match ask(endpoint, &waiting).await {
        Ok(outcomes) => outcomes,
        Err(error) => {
            log::debug!("bug report outcomes unavailable: {error}");
            return Ok(false);
        }
    };
    let mut unannounced: HashSet<&str> = waiting.iter().map(String::as_str).collect();
    let due: Vec<_> = outcomes
        .iter()
        .filter_map(|outcome| {
            let fixed = desktop_version(&outcome.fixed_in)?;
            let version = offered.with_fix(fixed);
            if version.is_none() && !running.has(fixed) {
                return None;
            }
            let note = plain_line(&outcome.note);
            (!note.is_empty() && unannounced.remove(outcome.receipt.as_str())).then_some((
                &outcome.receipt,
                &outcome.fixed_in,
                note,
                version,
            ))
        })
        .collect();
    if due.is_empty() {
        return Ok(false);
    }
    let key = open_notice_key(db)
        .await?
        .unwrap_or_else(|| format!("bug-fixed:{}", uuid::Uuid::new_v4()));
    let now = orch.services.clock.now();
    for (receipt, fixed_in, note, version) in due {
        db.execute(
            "UPDATE bug_report_receipts
                SET fixed_in = ?2, server_text = ?3, notice_key = ?4, notice_version = ?5, noticed_at = ?6
              WHERE receipt = ?1 AND notice_key IS NULL",
            params![receipt.as_str(), fixed_in.as_str(), note, key.as_str(), version, now],
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    announce_change(orch);
    Ok(true)
}

fn announce_change(orch: &Orchestrator) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": RECEIPTS_TABLE, "action": "update"}),
    );
}

async fn reconcile_offer(db: &LocalDb, offered: UpdateOffer<'_>) -> Result<bool, String> {
    if matches!(offered, UpdateOffer::Unknown) {
        return Ok(false);
    }
    let announced = db
        .query_all(
            "SELECT receipt, fixed_in, notice_version FROM bug_report_receipts
              WHERE notice_key IS NOT NULL",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut changed = false;
    for (receipt, fixed_in, recorded) in announced {
        let version = desktop_version(&fixed_in).and_then(|fixed| offered.with_fix(fixed));
        if version == recorded.as_deref() {
            continue;
        }
        db.execute(
            "UPDATE bug_report_receipts SET notice_version = ?2 WHERE receipt = ?1",
            params![receipt, version],
        )
        .await
        .map_err(|error| error.to_string())?;
        changed = true;
    }
    Ok(changed)
}

async fn open_notice_key(db: &LocalDb) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT r.notice_key FROM bug_report_receipts r
          WHERE r.notice_key IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM operator_notification_dismissals d WHERE d.entry_key = r.notice_key)
          ORDER BY r.noticed_at DESC LIMIT 1",
        (),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn ask(endpoint: &str, receipts: &[String]) -> Result<Vec<Outcome>, String> {
    let client = cairn_tls::client_builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(ASK_TIMEOUT)
        .build()
        .map_err(|error| error.to_string())?;
    let mut response = client
        .post(endpoint)
        .json(&Question { receipts })
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if !response.status().is_success() {
        return Err(format!("HTTP {}", response.status()));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| error.to_string())? {
        if chunk.len() > MAX_RESPONSE_BYTES - body.len() {
            return Err("the answer is too large".into());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice::<Answer>(&body)
        .map(|answer| answer.outcomes)
        .map_err(|_| "the answer could not be read".into())
}

struct AnnouncedFix {
    title: String,
    fixed_in: String,
    note: String,
    offered: Option<String>,
    at: i64,
}

#[doc(hidden)]
pub async fn entries(
    db: &LocalDb,
    project: &ProjectRef,
    running: RunningVersion<'_>,
) -> Result<Vec<OperatorNotification>, String> {
    let rows = db
        .query_all(
            "SELECT notice_key, title, fixed_in, server_text, notice_version, noticed_at
               FROM bug_report_receipts WHERE notice_key IS NOT NULL ORDER BY filed_at, rowid",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    AnnouncedFix {
                        title: row.text(1)?,
                        fixed_in: row.text(2)?,
                        note: row.text(3)?,
                        offered: row.opt_text(4)?,
                        at: row.i64(5)?,
                    },
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut notices: BTreeMap<String, Vec<AnnouncedFix>> = BTreeMap::new();
    for (key, fix) in rows {
        notices.entry(key).or_default().push(fix);
    }
    Ok(notices
        .into_iter()
        .map(|(key, fixes)| {
            let at = fixes.iter().map(|fix| fix.at).min().unwrap_or_default();
            let (summary, action) = describe(&fixes, running);
            derive::entry(
                project,
                key,
                NotificationKind::BugFixed,
                at,
                summary,
                "cairn://settings".into(),
                None,
                action,
            )
        })
        .collect())
}

fn describe(
    fixes: &[AnnouncedFix],
    running: RunningVersion<'_>,
) -> (String, Option<NotificationAction>) {
    let (installed, waiting): (Vec<_>, Vec<_>) = fixes
        .iter()
        .partition(|fix| desktop_version(&fix.fixed_in).is_some_and(|fixed| running.has(fixed)));
    let (offered, unoffered): (Vec<_>, Vec<_>) =
        waiting.into_iter().partition(|fix| fix.offered.is_some());
    let latest = |group: &[&AnnouncedFix]| {
        group
            .iter()
            .map(|fix| fix.fixed_in.clone())
            .max_by_key(|fixed| desktop_version(fixed))
    };
    let them = |group: &[&AnnouncedFix]| if group.len() == 1 { "it" } else { "them" };
    let mut parts = Vec::new();
    let mut action = None;
    let mut room = LISTED_FIXES;
    let newest = offered
        .iter()
        .filter_map(|fix| fix.offered.as_deref())
        .max_by_key(|version| desktop_version(version));
    if let Some(newest) = newest {
        parts.push(paragraph(
            &format!("Update {newest} fixes"),
            &offered,
            &mut room,
            &format!("Please try {} again after updating.", them(&offered)),
        ));
        if desktop_version(newest) > desktop_version(running.version) {
            action = latest(&offered).map(|fixed_in| NotificationAction::Update { fixed_in });
        }
    }
    if let Some(fixed_in) = latest(&unoffered) {
        parts.push(paragraph(
            &format!("Cairn {fixed_in} fixes"),
            &unoffered,
            &mut room,
            "That version isn't on offer to this Cairn right now.",
        ));
    }
    if !installed.is_empty() {
        parts.push(paragraph(
            "The version of Cairn you're running fixes",
            &installed,
            &mut room,
            &format!("Please try {} again.", them(&installed)),
        ));
    }
    (parts.join("\n\n"), action)
}

fn paragraph(opening: &str, fixes: &[&AnnouncedFix], room: &mut usize, closing: &str) -> String {
    let listed = fixes.len().min(*room);
    *room -= listed;
    let count = match fixes.len() {
        1 => "a bug".to_owned(),
        count => format!("{count} bugs"),
    };
    let mut lines = vec![format!("{opening} {count} reported from this Cairn.")];
    let bullet = if fixes.len() == 1 { "" } else { "• " };
    lines.extend(
        fixes
            .iter()
            .take(listed)
            .map(|fix| format!("{bullet}{} Reported as “{}”.", fix.note, fix.title)),
    );
    if listed > 0 && fixes.len() > listed {
        lines.push(format!("and {} more", fixes.len() - listed));
    }
    lines.push(closing.to_owned());
    lines.join("\n")
}
