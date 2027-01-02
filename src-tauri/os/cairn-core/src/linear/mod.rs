use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use cairn_core_base::storage::{LocalDb, RowExt};
use tokio::sync::Notify;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachedSession {
    pub uri: String,
    pub linear_issue: Option<String>,
    pub linear_url: Option<String>,
}

// WHY: these come from Linear and are printed into an agent's instructions, so anything that is not
// plainly an issue key or a Linear address is left out.
fn issue_key(text: &str) -> bool {
    text.len() <= 40
        && text.split_once('-').is_some_and(|(team, number)| {
            !team.is_empty()
                && team.bytes().all(|byte| byte.is_ascii_alphanumeric())
                && !number.is_empty()
                && number.bytes().all(|byte| byte.is_ascii_digit())
        })
}

fn issue_url(text: &str) -> bool {
    text.len() <= 300
        && text
            .strip_prefix("https://linear.app/")
            .is_some_and(|path| {
                path.bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"/-_".contains(&byte))
            })
}

pub async fn attached_sessions(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Vec<AttachedSession>, String> {
    db.query_all(
        "SELECT p.key, s.number, s.linear_issue_identifier, s.linear_issue_url
           FROM linear_sessions s
           JOIN projects p ON p.id = s.project_id
           JOIN project_linear_connections c ON c.project_id = s.project_id
            AND c.client_id = s.client_id AND c.organization_id = s.organization_id
          WHERE s.issue_id = ?1 AND s.stopped_at IS NULL
            AND c.status IN ('connected', 'needs_sign_in')
          ORDER BY s.number",
        (issue_id.to_string(),),
        |row| {
            Ok(AttachedSession {
                uri: cairn_uri::build_project_linear_session_uri(&row.text(0)?, row.i64(1)?),
                linear_issue: row.opt_text(2)?.filter(|key| issue_key(key)),
                linear_url: row.opt_text(3)?.filter(|url| issue_url(url)),
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub fn render_attached_sessions(sessions: &[AttachedSession]) -> Option<String> {
    if sessions.is_empty() {
        return None;
    }
    let mut out = String::from(
        "## Linear session\n\nThis issue is attached to a Linear session, where people follow its progress:\n\n",
    );
    for session in sessions {
        let named: Vec<&str> = [&session.linear_issue, &session.linear_url]
            .into_iter()
            .flatten()
            .map(String::as_str)
            .collect();
        out.push_str(&format!("- `{}`", session.uri));
        if !named.is_empty() {
            out.push_str(&format!(": Linear issue {}", named.join(" ")));
        }
        out.push('\n');
    }
    out.push_str(
        "\nAppend to that address to speak there. Post progress with `{kind:\"thought\", content}` or `{kind:\"action\", action, parameter, result?}`; `ephemeral:true` on either shows it only until the next activity. Ask the people there with `{kind:\"elicitation\", content}`; a reply arrives as a message on this issue. Cairn already posts milestones and short previews of the current work, so post what those cannot say.\n\nDo not send `response` while you work: it marks the session complete in Linear. Cairn sends the final one when the issue finishes or merges, with the confirmed report if there is one.\n\nEveryone in the Linear workspace can read the session. Never put secrets, credentials, or private or customer data in it.",
    );
    Some(out)
}

pub struct PendingSignIn {
    pub project_id: String,
    pub client_id: String,
    pub verifier: String,
    pub redirect_uri: String,
    pub created_at: i64,
}

impl std::fmt::Debug for PendingSignIn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingSignIn")
            .field("project_id", &self.project_id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
pub struct LinearSignals {
    inbound: Notify,
    outbound: Notify,
    refreshes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub sign_ins: Mutex<HashMap<String, PendingSignIn>>,
}

impl LinearSignals {
    pub fn notify_inbound(&self) {
        self.inbound.notify_one();
    }

    pub fn notify_outbound(&self) {
        self.outbound.notify_one();
    }

    pub async fn inbound_notified(&self) {
        self.inbound.notified().await;
    }

    pub async fn outbound_notified(&self) {
        self.outbound.notified().await;
    }

    // WHY: Linear rotates the refresh token on use, so two concurrent refreshes of one project
    // would leave the loser holding a spent token.
    pub fn refresh_lock(&self, project_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.refreshes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(project_id.to_string())
            .or_default()
            .clone()
    }
}
