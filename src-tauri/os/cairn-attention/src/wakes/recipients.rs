use std::collections::{BTreeMap, BTreeSet};

use cairn_db::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

use crate::push::Wake;

use super::child::{gate_owner_for_child_conn, GateOwner};
use super::matching::{best_matching_subscription, subscription_accepts_fact};
use super::types::*;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StableRecipient {
    Thread(String),
    Job(String),
}

impl StableRecipient {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Thread(_) => "thread",
            Self::Job(_) => "job",
        }
    }

    pub fn id(&self) -> &str {
        match self {
            Self::Thread(id) | Self::Job(id) => id,
        }
    }

    pub fn key(&self) -> String {
        format!("{}:{}", self.kind(), self.id())
    }

    pub fn from_parts(kind: &str, id: &str) -> Option<Self> {
        match kind {
            "thread" => Some(Self::Thread(id.to_string())),
            "job" => Some(Self::Job(id.to_string())),
            _ => None,
        }
    }

    pub fn parse(key: &str) -> Option<Self> {
        let (kind, id) = key.split_once(':')?;
        Self::from_parts(kind, id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reason {
    Parent {
        issue: String,
    },
    Subscription {
        id: String,
        #[serde(default)]
        muted: bool,
    },
    Project,
    Trigger {
        consumer: String,
    },
    Addressed {
        field: String,
    },
    Backfilled {
        clause: String,
    },
}

impl Reason {
    fn is_jurisdictional(&self) -> bool {
        matches!(self, Self::Project | Self::Addressed { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reached {
    #[serde(flatten)]
    pub reason: Reason,
    pub level: Wake,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub recipient: StableRecipient,
    pub level: Wake,
    pub reasons: Vec<Reached>,
}

impl Candidate {
    fn recompute(&mut self) {
        self.reasons.sort_by(|a, b| a.reason.cmp(&b.reason));
        self.reasons.dedup_by(|a, b| {
            if a.reason == b.reason {
                b.level = b.level.max(a.level);
                true
            } else {
                false
            }
        });
        self.level = self
            .reasons
            .iter()
            .map(|reached| reached.level)
            .max()
            .unwrap_or(Wake::Passive);
    }

    pub fn only_muted(&self) -> bool {
        self.reasons
            .iter()
            .all(|reached| matches!(reached.reason, Reason::Subscription { muted: true, .. }))
    }

    pub fn subscription_ids(&self) -> impl Iterator<Item = &str> {
        self.reasons
            .iter()
            .filter_map(|reached| match &reached.reason {
                Reason::Subscription { id, .. } => Some(id.as_str()),
                _ => None,
            })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Audience(BTreeMap<StableRecipient, Candidate>);

impl Audience {
    pub fn offer(&mut self, recipient: StableRecipient, reason: Reason, level: Wake) {
        let candidate = self
            .0
            .entry(recipient.clone())
            .or_insert_with(|| Candidate {
                recipient,
                level,
                reasons: Vec::new(),
            });
        candidate.reasons.push(Reached { reason, level });
        candidate.recompute();
    }

    pub fn merge(&mut self, other: Audience) {
        for candidate in other.0.into_values() {
            for reached in candidate.reasons {
                self.offer(candidate.recipient.clone(), reached.reason, reached.level);
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn into_candidates(self) -> Vec<Candidate> {
        self.0.into_values().collect()
    }

    fn retain(&mut self, mut keep: impl FnMut(&mut Candidate) -> bool) {
        self.0.retain(|_, candidate| keep(candidate));
    }
}

#[derive(Clone, Debug)]
pub struct SourceRef {
    pub kind: String,
    pub reference: Option<String>,
}

impl SourceRef {
    pub fn issue(uri: &str) -> Self {
        Self {
            kind: SOURCE_KIND_ISSUE.to_string(),
            reference: Some(uri.to_string()),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Exclusions {
    pub jobs: Vec<String>,
    pub recipients: Vec<StableRecipient>,
    pub subject_issue_jobs: bool,
    pub jurisdiction: bool,
}

#[derive(Clone, Debug)]
pub struct FactAudience {
    pub project_id: Option<String>,
    pub source: Option<SourceRef>,
    pub fact_kind: String,
    pub project: Option<String>,
    pub watcher_level: Wake,
    pub parent_level: Wake,
    pub offered: Vec<(StableRecipient, Reason, Wake)>,
    pub exclude: Exclusions,
    pub ride_along_jobs: Vec<String>,
}

impl FactAudience {
    pub fn new(fact_kind: &str, watcher_level: Wake, parent_level: Wake) -> Self {
        Self {
            project_id: None,
            source: None,
            fact_kind: fact_kind.to_string(),
            project: None,
            watcher_level,
            parent_level,
            offered: Vec::new(),
            exclude: Exclusions::default(),
            ride_along_jobs: Vec::new(),
        }
    }
}

pub async fn resolve_recipients(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    audience: &FactAudience,
) -> Result<Vec<Candidate>, String> {
    let audience = audience.clone();
    db.read(move |conn| {
        let host = host.clone();
        let audience = audience.clone();
        Box::pin(async move {
            resolve_recipients_conn(host, conn, &audience)
                .await
                .map(Audience::into_candidates)
        })
    })
    .await
    .map_err(|error| format!("Failed to resolve a fact's recipients: {error}"))
}

pub async fn resolve_recipients_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &TrackedConnection,
    audience: &FactAudience,
) -> DbResult<Audience> {
    let mut found = Audience::default();
    let mut subject_issue_id = None;
    if let Some(source) = &audience.source {
        let issue = match (source.kind.as_str(), source.reference.as_deref()) {
            (SOURCE_KIND_ISSUE, Some(uri)) => cairn_db::relations::resolve_issue_uri(conn, uri)
                .await?
                .map(|issue| (cairn_uri::canonicalize_uri_identity(uri), issue.issue_id)),
            _ => None,
        };
        let subscribed = subscriptions_conn(conn, source, audience, None).await?;
        let subscribed_recipients: BTreeSet<StableRecipient> = subscribed.keys().cloned().collect();
        for (recipient, offers) in subscribed {
            for (reason, level) in offers {
                found.offer(recipient.clone(), reason, level);
            }
        }
        if let Some((issue_uri, issue_id)) = issue {
            let parent_watches = super::matching::subscription_accepts_fact(
                &derived_child_subscription("", &issue_uri),
                &audience.fact_kind,
            );
            if let (true, Some(parent)) = (
                parent_watches,
                parent_recipient_conn(host.clone(), conn, &issue_id).await?,
            ) {
                if !subscribed_recipients.contains(&parent) {
                    found.offer(
                        parent,
                        Reason::Parent { issue: issue_uri },
                        audience.parent_level,
                    );
                }
            }
            subject_issue_id = Some(issue_id);
        }
    }
    if let Some(project_id) = &audience.project {
        for thread_id in
            cairn_db::storage::project_threads::open_top_level_threads_conn(conn, project_id)
                .await?
        {
            found.offer(
                StableRecipient::Thread(thread_id),
                Reason::Project,
                Wake::Passive,
            );
        }
    }
    for (recipient, reason, level) in &audience.offered {
        found.offer(recipient.clone(), reason.clone(), *level);
    }

    let mut excluded: BTreeSet<StableRecipient> =
        audience.exclude.recipients.iter().cloned().collect();
    for job in &audience.exclude.jobs {
        excluded.insert(stable_recipient_for_job_conn(conn, job).await?);
    }
    let mut same_issue = BTreeSet::new();
    let mut strangers = BTreeMap::new();
    for recipient in found.0.keys() {
        if let (true, Some(issue_id), StableRecipient::Job(job)) = (
            audience.exclude.subject_issue_jobs,
            subject_issue_id.as_deref(),
            recipient,
        ) {
            if job_issue_conn(conn, job).await?.as_deref() == Some(issue_id) {
                same_issue.insert(recipient.clone());
            }
        }
        if let (true, Some(project_id)) = (
            audience.exclude.jurisdiction,
            audience.project_id.as_deref(),
        ) {
            let home = recipient_project_conn(conn, recipient).await?;
            strangers.insert(recipient.clone(), home.as_deref() != Some(project_id));
        }
    }
    found.retain(|candidate| {
        if excluded.contains(&candidate.recipient) || same_issue.contains(&candidate.recipient) {
            return false;
        }
        if strangers
            .get(&candidate.recipient)
            .copied()
            .unwrap_or(false)
        {
            candidate
                .reasons
                .retain(|reached| !reached.reason.is_jurisdictional());
            candidate.recompute();
        }
        !candidate.reasons.is_empty()
    });
    let mut riding_along = BTreeSet::new();
    for job in &audience.ride_along_jobs {
        riding_along.insert(stable_recipient_for_job_conn(conn, job).await?);
    }
    for candidate in found.0.values_mut() {
        if riding_along.contains(&candidate.recipient) {
            for reached in &mut candidate.reasons {
                reached.level = reached.level.min(Wake::Passive);
            }
            candidate.recompute();
        }
    }
    Ok(found)
}

pub(super) async fn resolve_request_settlement_recipients(
    db: &LocalDb,
    audience: FactAudience,
    source: SourceRef,
    key: String,
) -> Result<Vec<Candidate>, String> {
    db.read(move |conn| {
        let (audience, source, key) = (audience.clone(), source.clone(), key.clone());
        Box::pin(async move {
            let mut found = Audience::default();
            for (recipient, offers) in
                subscriptions_conn(conn, &source, &audience, Some(&key)).await?
            {
                for (reason, level) in offers {
                    found.offer(recipient.clone(), reason, level);
                }
            }
            Ok(found.into_candidates())
        })
    })
    .await
    .map_err(|error| format!("Failed to resolve request settlement recipients: {error}"))
}

// WHY: a refusing row must still count, or the derived parent watch re-adds
// the recipient.
async fn subscriptions_conn(
    conn: &TrackedConnection,
    source: &SourceRef,
    audience: &FactAudience,
    request_settlement_key: Option<&str>,
) -> DbResult<BTreeMap<StableRecipient, Vec<(Reason, Wake)>>> {
    let standing_watch = i64::from(unscoped_row_is_a_standing_watch(&source.kind));
    let reference = source
        .reference
        .as_deref()
        .map(cairn_uri::canonicalize_uri_identity);
    let selection = "SELECT id, job_id, source_kind, source_ref, fact_kinds_json, state,
                            mute_until_kind, mute_until_ref, created_by, created_at, updated_at,
                            one_shot, match_phrase
                     FROM wake_subscriptions
                     WHERE source_kind = ?1 AND job_id IS NOT NULL
                       AND (COALESCE(source_ref, '') = COALESCE(?2, '')
                            OR (?3 = 1 AND source_ref IS NULL))";
    let order = "ORDER BY job_id ASC, created_at ASC, id ASC";
    let mut rows = if let Some(key) = request_settlement_key {
        conn.query(
            format!("{selection} AND request_settlement_key = ?4 {order}"),
            params![
                source.kind.as_str(),
                reference.as_deref(),
                standing_watch,
                key
            ],
        )
        .await?
    } else {
        conn.query(
            format!("{selection} {order}"),
            params![source.kind.as_str(), reference.as_deref(), standing_watch],
        )
        .await?
    };
    let mut by_job: BTreeMap<String, Vec<WakeSubscription>> = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let subscription = subscription_from_row(&row)?;
        by_job
            .entry(subscription.job_id.clone())
            .or_default()
            .push(subscription);
    }
    drop(rows);
    let mut by_recipient: BTreeMap<StableRecipient, Vec<WakeSubscription>> = BTreeMap::new();
    for (job, subscriptions) in by_job {
        let recipient = stable_recipient_for_job_conn(conn, &job).await?;
        by_recipient
            .entry(recipient)
            .or_default()
            .extend(subscriptions);
    }
    Ok(by_recipient
        .into_iter()
        .filter_map(|(recipient, subscriptions)| {
            let (phrases, ordinary): (Vec<_>, Vec<_>) = subscriptions
                .into_iter()
                .partition(|sub| sub.match_phrase.is_some());
            let matching_rows: Vec<_> = if request_settlement_key.is_some() {
                ordinary
                    .into_iter()
                    .filter(|sub| subscription_accepts_fact(sub, &audience.fact_kind))
                    .collect()
            } else {
                best_matching_subscription(
                    ordinary,
                    &source.kind,
                    reference.as_deref(),
                    &audience.fact_kind,
                )
                .into_iter()
                .collect()
            };
            let exit =
                source.kind == SOURCE_KIND_PROCESS && audience.fact_kind == FACT_KIND_TERMINAL_EXIT;
            let matching_phrases = phrases
                .into_iter()
                .filter(|sub| exit && subscription_accepts_fact(sub, &audience.fact_kind));
            let mut matching = matching_rows.into_iter().chain(matching_phrases).peekable();
            matching.peek()?;
            let offers = matching
                .filter_map(|subscription| {
                    let (muted, level) = match subscription.state {
                        WakeSubscriptionState::Active => (false, audience.watcher_level),
                        WakeSubscriptionState::Muted => (true, Wake::Passive),
                        WakeSubscriptionState::Unsubscribed => return None,
                    };
                    Some((
                        Reason::Subscription {
                            id: subscription.id,
                            muted,
                        },
                        level,
                    ))
                })
                .collect();
            Some((recipient, offers))
        })
        .collect())
}

async fn parent_recipient_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<StableRecipient>> {
    Ok(
        match gate_owner_for_child_conn(host, conn, issue_id).await? {
            GateOwner::Thread(thread_id) => Some(StableRecipient::Thread(thread_id)),
            GateOwner::Job(job_id) => Some(stable_recipient_for_job_conn(conn, &job_id).await?),
            GateOwner::Operator => None,
        },
    )
}

pub async fn revalidate_reasons_conn(
    conn: &TrackedConnection,
    recipient: &StableRecipient,
    reasons: Vec<Reached>,
) -> DbResult<Vec<Reached>> {
    let mut kept = Vec::with_capacity(reasons.len());
    for reached in reasons {
        if reached.reason != Reason::Project {
            kept.push(reached);
            continue;
        }
        let StableRecipient::Thread(thread_id) = recipient else {
            continue;
        };
        if !cairn_db::storage::project_threads::is_open_top_level_thread_conn(conn, thread_id)
            .await?
        {
            continue;
        }
        kept.push(Reached {
            reason: Reason::Project,
            level: Wake::Passive,
        });
    }
    Ok(kept)
}

pub async fn stable_recipient_for_job_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<StableRecipient> {
    Ok(
        match cairn_db::lineage::session_thread_id_conn(conn, job_id).await? {
            Some(thread_id) => StableRecipient::Thread(thread_id),
            None => StableRecipient::Job(job_id.to_string()),
        },
    )
}

pub async fn stable_recipient_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<StableRecipient, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { stable_recipient_for_job_conn(conn, &job_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn deliverable_job_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &TrackedConnection,
    recipient: &StableRecipient,
    establish: bool,
) -> DbResult<Result<String, Undeliverable>> {
    match recipient {
        StableRecipient::Thread(thread_id) => {
            let active = cairn_db::lineage::thread_status_conn(conn, thread_id)
                .await?
                .is_some_and(|status| status.is_active());
            if !active {
                return Ok(Err(Undeliverable::ThreadClosed));
            }
            match thread_session_conn(conn, thread_id).await? {
                Some(job_id) => Ok(Ok(job_id)),
                None if establish => host.ensure_thread_session(conn, thread_id).await.map(Ok),
                None => Ok(Err(Undeliverable::NoSessionToRideAlong)),
            }
        }
        StableRecipient::Job(job_id) => {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM jobs WHERE id = ?1 LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;
            if rows.next().await?.is_none() {
                return Ok(Err(Undeliverable::JobGone));
            }
            drop(rows);
            if host.job_is_fenced(conn, job_id).await? {
                return Ok(Err(Undeliverable::Superseded));
            }
            Ok(Ok(job_id.clone()))
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Undeliverable {
    ThreadClosed,
    NoSessionToRideAlong,
    JobGone,
    Superseded,
}

impl Undeliverable {
    pub fn describe(self) -> &'static str {
        match self {
            Self::ThreadClosed => "the thread is closed",
            Self::NoSessionToRideAlong => "the thread has no session to ride along with",
            Self::JobGone => "the job no longer exists",
            Self::Superseded => "the job's execution was superseded",
        }
    }

    pub fn is_reversible(self) -> bool {
        matches!(self, Self::ThreadClosed | Self::NoSessionToRideAlong)
    }
}

pub async fn thread_session_conn(
    conn: &TrackedConnection,
    thread_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            format!(
                "SELECT j.id FROM jobs j WHERE j.thread_id = ?1 AND {}
                 ORDER BY j.created_at DESC, j.rowid DESC LIMIT 1",
                cairn_db::lineage::SESSION_JOB_SHAPE
            ),
            params![thread_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(row.text(0)?)),
        None => Ok(None),
    }
}

async fn job_issue_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT issue_id FROM jobs WHERE id = ?1 LIMIT 1",
            params![job_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_text(0),
        None => Ok(None),
    }
}

async fn recipient_project_conn(
    conn: &TrackedConnection,
    recipient: &StableRecipient,
) -> DbResult<Option<String>> {
    let mut rows = match recipient {
        StableRecipient::Thread(id) => {
            conn.query(
                "SELECT project_id FROM threads WHERE id = ?1 LIMIT 1",
                params![id.as_str()],
            )
            .await?
        }
        StableRecipient::Job(id) => {
            conn.query(
                "SELECT COALESCE(i.project_id, j.project_id) FROM jobs j
                   LEFT JOIN issues i ON i.id = j.issue_id
                  WHERE j.id = ?1 LIMIT 1",
                params![id.as_str()],
            )
            .await?
        }
    };
    match rows.next().await? {
        Some(row) => row.opt_text(0),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delivery::{push_to_audience, AudiencePush, PushContent, PushGuard};
    use crate::push::Boundary;
    use crate::runtime::BoxFuture;
    use std::sync::Arc;

    struct Host;
    impl crate::runtime::RecipientHost for Host {
        fn ensure_thread_session<'a>(
            &'a self,
            _: &'a TrackedConnection,
            thread_id: &'a str,
        ) -> BoxFuture<'a, DbResult<String>> {
            Box::pin(async move { Ok(format!("{thread_id}-session")) })
        }
        fn job_is_fenced<'a>(
            &'a self,
            _: &'a TrackedConnection,
            _: &'a str,
        ) -> BoxFuture<'a, DbResult<bool>> {
            Box::pin(async move { Ok(false) })
        }
        fn job_issue_is_resolved<'a>(
            &'a self,
            _: &'a TrackedConnection,
            _: &'a str,
        ) -> BoxFuture<'a, DbResult<bool>> {
            Box::pin(async move { Ok(false) })
        }
    }

    const CHILD: &str = "cairn://p/proj/2";

    async fn fixture() -> LocalDb {
        let db = cairn_db::storage::migrated_test_db("recipients.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','proj','/tmp',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at) VALUES('i1','p',1,'Parent','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,current_session_id,started_at,created_at,updated_at) VALUES('coord','p','i1','running','s',1,1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('lead','p','lead','active','none',1,1),('waker','p','waker','active','none',1,1),('quiet','p','quiet','active','none',1,1),('gone','p','gone','closed','none',1,1);
             INSERT INTO jobs(id,project_id,thread_id,uri_segment,status,created_at,updated_at) VALUES('lead-session','p','lead','thread','idle',1,1),('waker-session','p','waker','thread','idle',1,1),('quiet-session','p','quiet','thread','idle',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,parent_issue_id,created_at,updated_at) VALUES('i2','p',2,'Child','active','active','none','i1',2,2);",
        )
        .await
        .unwrap();
        db
    }

    fn audience(fact_kind: &str) -> FactAudience {
        let mut audience = FactAudience::new(fact_kind, Wake::Wake, Wake::Wake);
        audience.source = Some(SourceRef::issue(CHILD));
        audience
    }

    async fn resolve(db: &LocalDb, audience: &FactAudience) -> Vec<(StableRecipient, Wake)> {
        resolve_recipients(Arc::new(Host), db, audience)
            .await
            .unwrap()
            .into_iter()
            .map(|candidate| (candidate.recipient, candidate.level))
            .collect()
    }

    fn thread(id: &str) -> StableRecipient {
        StableRecipient::Thread(id.into())
    }

    fn addressing_the_project() -> FactAudience {
        let mut audience = audience("question");
        audience.project = Some("p".into());
        audience
    }

    #[tokio::test]
    async fn a_project_notice_reaches_every_open_top_level_thread_passively() {
        let db = fixture().await;
        assert_eq!(
            resolve(&db, &addressing_the_project()).await,
            vec![
                (thread("lead"), Wake::Passive),
                (thread("quiet"), Wake::Passive),
                (thread("waker"), Wake::Passive),
                (StableRecipient::Job("coord".into()), Wake::Wake),
            ],
            "a closed thread hears nothing, and no thread is woken"
        );
        let mut from_lead = addressing_the_project();
        from_lead.exclude.jobs.push("lead-session".into());
        assert!(
            !resolve(&db, &from_lead)
                .await
                .iter()
                .any(|(recipient, _)| *recipient == thread("lead")),
            "the sender is not told its own notice"
        );
    }

    #[tokio::test]
    async fn a_queued_project_reason_is_withdrawn_once_its_thread_closes() {
        let db = fixture().await;
        let reached = || Reached {
            reason: Reason::Project,
            level: Wake::Wake,
        };
        let revalidate = |recipient: &'static str, reasons: Vec<Reached>| {
            let db = &db;
            async move {
                db.read(move |conn| {
                    let reasons = reasons.clone();
                    Box::pin(async move {
                        revalidate_reasons_conn(conn, &thread(recipient), reasons).await
                    })
                })
                .await
                .unwrap()
            }
        };
        assert_eq!(
            revalidate("waker", vec![reached()]).await,
            vec![Reached {
                reason: Reason::Project,
                level: Wake::Passive
            }],
            "a project reason is never delivered above passive"
        );
        db.execute("UPDATE threads SET status='closed' WHERE id='waker'", ())
            .await
            .unwrap();
        assert!(revalidate("waker", vec![reached()]).await.is_empty());
    }

    #[tokio::test]
    async fn a_child_thread_hears_no_project_notice_but_keeps_what_it_asked_for() {
        let db = fixture().await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,parent_thread_id,created_at,updated_at) VALUES('kid','p','kid','active','none','lead',2,2);
             INSERT INTO jobs(id,project_id,thread_id,uri_segment,status,created_at,updated_at) VALUES('kid-session','p','kid','thread','idle',2,2);",
        )
        .await
        .unwrap();
        let census = resolve(&db, &addressing_the_project()).await;
        assert!(
            census
                .iter()
                .all(|(recipient, _)| *recipient != thread("kid")),
            "a project notice never reaches a child: {census:?}"
        );
        assert!(
            census.contains(&(thread("lead"), Wake::Passive)),
            "its parent still hears it"
        );

        let queued = vec![
            Reached {
                reason: Reason::Project,
                level: Wake::Passive,
            },
            Reached {
                reason: Reason::Addressed {
                    field: "mentions".into(),
                },
                level: Wake::Wake,
            },
        ];
        let kept = db
            .read(move |conn| {
                let queued = queued.clone();
                Box::pin(async move { revalidate_reasons_conn(conn, &thread("kid"), queued).await })
            })
            .await
            .unwrap();
        assert_eq!(
            kept,
            vec![Reached {
                reason: Reason::Addressed {
                    field: "mentions".into()
                },
                level: Wake::Wake,
            }],
            "only the implicit project reason is withdrawn"
        );
    }

    #[test]
    fn a_migrated_project_reason_reads_with_its_leftover_camp() {
        let stored = r#"[{"kind":"project","camp":"cb","level":"passive"}]"#;
        let reasons: Vec<Reached> = serde_json::from_str(stored).unwrap();
        assert_eq!(
            reasons,
            vec![Reached {
                reason: Reason::Project,
                level: Wake::Passive,
            }]
        );
    }

    #[tokio::test]
    async fn one_recipient_keeps_the_loudest_level_and_every_reason() {
        let db = fixture().await;
        db.execute_script(
            "INSERT INTO wake_subscriptions(id,job_id,source_kind,source_ref,state,created_by,created_at,updated_at)
               VALUES('mute','quiet-session','issue','cairn://p/proj/2','muted','agent',1,1);",
        )
        .await
        .unwrap();
        let mut audience = addressing_the_project();
        audience.offered.push((
            thread("quiet"),
            Reason::Addressed {
                field: "mentions".into(),
            },
            Wake::Wake,
        ));
        let quiet = resolve_recipients(Arc::new(Host), &db, &audience)
            .await
            .unwrap()
            .into_iter()
            .find(|candidate| candidate.recipient == thread("quiet"))
            .unwrap();
        assert_eq!(
            quiet.level,
            Wake::Wake,
            "a passive project line or a mute never lowers a wake"
        );
        let reasons: Vec<_> = quiet
            .reasons
            .iter()
            .map(|reached| (reached.reason.clone(), reached.level))
            .collect();
        assert_eq!(
            reasons,
            vec![
                (
                    Reason::Subscription {
                        id: "mute".into(),
                        muted: true
                    },
                    Wake::Passive
                ),
                (Reason::Project, Wake::Passive),
                (
                    Reason::Addressed {
                        field: "mentions".into()
                    },
                    Wake::Wake
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_subscription_hears_only_the_fact_kinds_it_names() {
        let db = fixture().await;
        db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at) VALUES('reviewer','p','i1','running',1,1);
             INSERT INTO wake_subscriptions(id,job_id,source_kind,source_ref,fact_kinds_json,state,created_by,created_at,updated_at)
               VALUES('narrow','reviewer','issue','cairn://p/proj/2','[\"review\"]','active','agent',1,1);",
        )
        .await
        .unwrap();
        let reviewer = StableRecipient::Job("reviewer".into());
        let heard = |kind: &'static str| {
            let db = &db;
            let reviewer = reviewer.clone();
            async move {
                resolve(db, &audience(kind))
                    .await
                    .iter()
                    .any(|(recipient, _)| *recipient == reviewer)
            }
        };
        assert!(heard("review").await);
        assert!(!heard("question").await);
    }

    fn push(fact_key: &str) -> AudiencePush {
        AudiencePush {
            fact_key: fact_key.into(),
            content: PushContent::Fixed(CHILD.into()),
            boundary: Boundary::Event,
            key: format!("resolved:{CHILD}"),
            fingerprint: Some(fact_key.into()),
            guard: PushGuard::None,
        }
    }

    async fn pushes(db: &LocalDb) -> i64 {
        db.query_one("SELECT COUNT(*) FROM attention_pushes", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_retried_push_delivers_nothing_and_a_recurrence_delivers_again() {
        let db = fixture().await;
        let mut audience = audience("resolved");
        audience.project = Some("p".into());
        let first = push_to_audience(Arc::new(Host), &db, &audience, &push("resolved#a"))
            .await
            .unwrap();
        assert_eq!(first.len(), 4);
        assert!(first.iter().all(|delivery| delivery.fresh));
        assert_eq!(pushes(&db).await, 4);

        let retry = push_to_audience(Arc::new(Host), &db, &audience, &push("resolved#a"))
            .await
            .unwrap();
        assert!(retry.iter().all(|delivery| !delivery.fresh));
        assert_eq!(pushes(&db).await, 4, "the same fact is never pushed twice");

        let again = push_to_audience(Arc::new(Host), &db, &audience, &push("resolved#b"))
            .await
            .unwrap();
        assert!(again.iter().all(|delivery| delivery.fresh));
    }

    #[test]
    fn a_deferral_admits_at_its_deadline_and_never_later() {
        use crate::wakes::{admit_wake, deferral_recheck_at, Admission, DeferUntil};
        let defer = DeferUntil {
            deadline_ms: 1_000,
            reason: "never clears".into(),
        };
        assert_eq!(
            admit_wake(999, [Some(defer.clone())]),
            Admission::Defer(defer.clone())
        );
        assert_eq!(admit_wake(1_000, [Some(defer.clone())]), Admission::Admit);
        assert_eq!(deferral_recheck_at(990, &defer), 1_000);
        assert_eq!(admit_wake(0, [None]), Admission::Admit);
    }

    #[test]
    fn a_delivery_message_id_names_its_recipient_and_its_sorted_facts() {
        let id = |keys: &[&str]| crate::wakes::delivery_message_id(&thread("t"), keys);
        assert_eq!(id(&["b", "a"]), id(&["a", "b"]));
        assert_ne!(id(&["a", "b"]), id(&["a", "b", "c"]));
        assert_ne!(
            id(&["a"]),
            crate::wakes::delivery_message_id(&thread("u"), &["a"])
        );
    }
}
