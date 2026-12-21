use crate::storage::{run_db_blocking, DbError, DbResult, LocalDb, RowExt};
use cairn_attention::direct::{insert_direct_message_conn, NewDirect, OnExisting};
use cairn_db::turso::params;
use cairn_domain::{ChannelType, DeliveryUrgency, Message};
use uuid::Uuid;

fn db_error(context: &str, error: DbError) -> String {
    format!("{context}: {error}")
}

const MESSAGE_COLUMNS: &str = "id, channel_type, channel_id, sender_run_id, sender_name,
        content, created_at, urgency, number, sender_appearance_json, sender_label";

fn message_from_row(row: &cairn_db::turso::Row) -> DbResult<Message> {
    let channel_type = row.text(1)?;
    Ok(Message {
        id: row.text(0)?,
        channel_type: channel_type.parse().unwrap_or(ChannelType::Project),
        channel_id: row.opt_text(2)?,
        sender_run_id: row.opt_text(3)?,
        sender_name: row.text(4)?,
        recipients: Vec::new(),
        content: row.text(5)?,
        created_at: row.i64(6)?,
        urgency: row
            .opt_text(7)?
            .as_deref()
            .map(DeliveryUrgency::parse)
            .transpose()
            .map_err(DbError::Row)?,
        number: row
            .opt_i64(8)?
            .and_then(|number| u64::try_from(number).ok())
            .unwrap_or_default(),
        sender_client: cairn_attention::message_render::client_sender(
            row.opt_text(9)?.as_deref(),
            row.opt_text(10)?.as_deref(),
        ),
    })
}

async fn with_recipients(
    conn: &cairn_db::storage::TrackedConnection,
    mut messages: Vec<Message>,
) -> DbResult<Vec<Message>> {
    let directs: Vec<&str> = messages
        .iter()
        .filter(|message| message.channel_type == ChannelType::Direct)
        .map(|message| message.id.as_str())
        .collect();
    if directs.is_empty() {
        return Ok(messages);
    }
    let mut recipients = cairn_attention::direct::load_recipients_conn(conn, &directs).await?;
    for message in &mut messages {
        if let Some(found) = recipients.remove(&message.id) {
            message.recipients = found;
        } else if let Some(found) = recipients.get(&message.id) {
            message.recipients = found.clone();
        }
    }
    Ok(messages)
}

pub async fn get_message_by_id_async(db: &LocalDb, id: &str) -> DbResult<Option<Message>> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move { load_message_conn(conn, &id).await })
    })
    .await
}

pub async fn load_message_conn(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<Message>> {
    let sql = format!("SELECT {} FROM messages WHERE id = ?1", MESSAGE_COLUMNS);
    let rows = conn.query(&sql, params![id]).await?;
    Ok(collect_messages(conn, rows).await?.into_iter().next())
}

async fn load_message_by_id(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<Message> {
    load_message_conn(conn, id)
        .await?
        .ok_or_else(|| DbError::Row(format!("inserted message not found: {}", id)))
}

async fn cursor_position(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<(i64, i64)>> {
    let mut rows = conn
        .query(
            "SELECT created_at, rowid FROM messages WHERE id = ?1",
            params![id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok((row.i64(0)?, row.i64(1)?)))
        .transpose()
}

async fn known_cursor(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<(i64, i64)> {
    cursor_position(conn, id)
        .await?
        .ok_or_else(|| DbError::Row(format!("Message cursor '{id}' not found")))
}

async fn collect_messages(
    conn: &cairn_db::storage::TrackedConnection,
    mut rows: crate::storage::TrackedRows,
) -> DbResult<Vec<Message>> {
    let mut messages = Vec::new();
    while let Some(row) = rows.next().await? {
        messages.push(message_from_row(&row)?);
    }
    drop(rows);
    with_recipients(conn, messages).await
}

pub fn insert_message(
    db: &LocalDb,
    channel_type: &ChannelType,
    channel_id: Option<&str>,
    sender_run_id: Option<&str>,
    sender_name: &str,
    content: &str,
) -> Result<Message, String> {
    insert_message_stamped(
        db,
        channel_type,
        channel_id,
        sender_run_id,
        sender_name,
        content,
        None,
    )
}

pub fn insert_message_stamped(
    db: &LocalDb,
    channel_type: &ChannelType,
    channel_id: Option<&str>,
    sender_run_id: Option<&str>,
    sender_name: &str,
    content: &str,
    stamp: Option<&cairn_attention::direct::ClientStamp>,
) -> Result<Message, String> {
    let channel_type = channel_type.clone();
    let channel_id = channel_id.map(str::to_string);
    let sender_run_id = sender_run_id.map(str::to_string);
    let sender_name = sender_name.to_string();
    let content = content.to_string();
    let stamp = stamp.cloned();

    run_db_blocking(move || async move {
        insert_message_row(
            db,
            &channel_type,
            channel_id.as_deref(),
            sender_run_id.as_deref(),
            &sender_name,
            &content,
            chrono::Utc::now().timestamp(),
            stamp.as_ref(),
            None,
        )
        .await
    })
}

pub async fn insert_operator_thread_message(
    db: &LocalDb,
    thread_id: &str,
    job_id: &str,
    sender_name: &str,
    content: &str,
    appearance: Option<&cairn_common::identity::AppearanceSnapshot>,
    author: Option<(
        &cairn_common::identity::PrincipalRef,
        Option<&cairn_db::operator_deliveries::OperatorSource>,
    )>,
) -> Result<Message, String> {
    let input = match author {
        Some((principal, source)) => {
            if let Some(source) = source {
                source.validate_content(content)?;
            }
            OperatorInput::Attributed {
                job_id,
                principal,
                source,
                appearance,
            }
        }
        None => OperatorInput::Unverified { job_id },
    };
    insert_message_row(
        db,
        &ChannelType::Thread,
        Some(thread_id),
        None,
        sender_name,
        content,
        chrono::Utc::now().timestamp(),
        None,
        Some(input),
    )
    .await
}

#[derive(Clone, Copy)]
enum OperatorInput<'a> {
    Attributed {
        job_id: &'a str,
        principal: &'a cairn_common::identity::PrincipalRef,
        source: Option<&'a cairn_db::operator_deliveries::OperatorSource>,
        appearance: Option<&'a cairn_common::identity::AppearanceSnapshot>,
    },
    Unverified {
        job_id: &'a str,
    },
}

// WHY: The external reply's stored timestamp must equal the monotonic cursor broadcast by `cairn watch`.
async fn insert_message_at_async(
    db: &LocalDb,
    channel_type: &ChannelType,
    channel_id: Option<&str>,
    sender_run_id: Option<&str>,
    sender_name: &str,
    content: &str,
    created_at: i64,
) -> Result<Message, String> {
    insert_message_row(
        db,
        channel_type,
        channel_id,
        sender_run_id,
        sender_name,
        content,
        created_at,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn insert_message_row(
    db: &LocalDb,
    channel_type: &ChannelType,
    channel_id: Option<&str>,
    sender_run_id: Option<&str>,
    sender_name: &str,
    content: &str,
    created_at: i64,
    stamp: Option<&cairn_attention::direct::ClientStamp>,
    operator_input: Option<OperatorInput<'_>>,
) -> Result<Message, String> {
    if *channel_type == ChannelType::Direct {
        return Err("Failed to insert message: a direct message is written with its recipients by insert_direct_message".to_string());
    }
    let id = Uuid::new_v4().to_string();
    let channel_type = channel_type.to_string();
    let channel_id = channel_id.map(str::to_string);
    let sender_run_id = sender_run_id.map(str::to_string);
    let sender_name = sender_name.to_string();
    let content = content.to_string();
    let mut appearance_json = stamp.map(|stamp| stamp.appearance_json.clone());
    let mut label = stamp.map(|stamp| stamp.label.clone());
    let (operator_job_id, operator_payload, operator_provenance) = match operator_input {
        None => (None, None, None),
        Some(OperatorInput::Attributed {
            job_id,
            principal,
            source,
            appearance,
        }) => {
            if let Some(appearance) = appearance {
                appearance_json =
                    Some(serde_json::to_string(appearance).map_err(|e| e.to_string())?);
                label = Some(sender_name.clone());
            }
            let provenance =
                serde_json::json!({"kind":"operator","surface":"thread","principal":principal})
                    .to_string();
            if cairn_db::operator_deliveries::author_principal(&provenance).is_none() {
                return Err("operator source requires a human or machine principal".into());
            }
            let payload = source
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| e.to_string())?
                .unwrap_or_else(|| "{}".into());
            (Some(job_id.to_string()), Some(payload), Some(provenance))
        }
        Some(OperatorInput::Unverified { job_id }) => (
            Some(job_id.to_string()),
            Some("{}".to_string()),
            Some(r#"{"kind":"unverified"}"#.to_string()),
        ),
    };

    let verified_operator = operator_provenance.as_deref().is_some_and(|provenance| {
        cairn_db::operator_deliveries::author_principal(provenance).is_some()
    });
    db.write(|conn| {
        let id = id.clone();
        let channel_type = channel_type.clone();
        let channel_id = channel_id.clone();
        let sender_run_id = sender_run_id.clone();
        let sender_name = sender_name.clone();
        let content = content.clone();
        let appearance_json = appearance_json.clone();
        let label = label.clone();
        let operator_job_id = operator_job_id.clone();
        let operator_provenance = operator_provenance.clone();
        let operator_payload = operator_payload.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO messages (
                    id, channel_type, channel_id, sender_run_id, sender_name,
                    content, created_at, sender_appearance_json, sender_label
                 )
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    id.as_str(),
                    channel_type.as_str(),
                    channel_id.as_deref(),
                    sender_run_id.as_deref(),
                    sender_name.as_str(),
                    content.as_str(),
                    created_at,
                    appearance_json.as_deref(),
                    label.as_deref()
                ],
            )
            .await?;
            if let Some(job_id) = operator_job_id {
                cairn_db::storage::message_replacements::invalidate_for_send_conn(conn, &job_id)
                    .await?;
                conn.execute(
                    "UPDATE messages SET operator_job_id = ?2,
                     operator_source_payload = ?4,
                     operator_author_provenance = ?3
                     WHERE id = ?1",
                    params![
                        id.as_str(),
                        job_id.as_str(),
                        operator_provenance.as_deref(),
                        operator_payload.as_deref()
                    ],
                )
                .await?;
                if verified_operator {
                    if let Err(error) = cairn_db::stored_status::parent_wakes::operator_messaged(
                        conn, &job_id, &id, created_at,
                    )
                    .await
                    {
                        log::warn!(
                            "operator message {id} to job {job_id}: could not owe its parent thread a line: {error}"
                        );
                    }
                }
            }
            load_message_by_id(conn, &id).await
        })
    })
    .await
    .map_err(|error| db_error("Failed to insert message", error))
}

pub async fn insert_direct_message(db: &LocalDb, direct: NewDirect) -> Result<Message, String> {
    db.write(|conn| {
        let direct = direct.clone();
        Box::pin(async move {
            insert_direct_message_conn(conn, &direct, OnExisting::Verify).await?;
            load_message_by_id(conn, &direct.id).await
        })
    })
    .await
    .map_err(|error| db_error("Failed to insert message", error))
}

pub async fn insert_client_reply(
    db: &LocalDb,
    direct: NewDirect,
    client_id: &str,
) -> Result<Message, String> {
    let client_id = client_id.to_string();
    db.write(|conn| {
        let direct = direct.clone();
        let client_id = client_id.clone();
        Box::pin(async move {
            cairn_attention::direct::insert_client_reply_conn(conn, &direct, &client_id).await?;
            load_message_by_id(conn, &direct.id).await
        })
    })
    .await
    .map_err(|error| db_error("Failed to insert reply", error))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxSide {
    Both,
    Replies,
}

pub async fn query_client_inbox(
    db: &LocalDb,
    client_id: &str,
    side: InboxSide,
    after: Option<i64>,
    limit: Option<usize>,
) -> Result<(Vec<Message>, Option<i64>), String> {
    let limit = crate::storage::sql_limit(limit);
    let sent = match side {
        InboxSide::Both => "OR (sender_name = ?2 AND sender_appearance_json IS NOT NULL)",
        InboxSide::Replies => "",
    };
    let sql = format!(
        "SELECT {MESSAGE_COLUMNS}, rowid FROM messages
          WHERE (id IN (SELECT message_id FROM message_recipients
                         WHERE recipient_client_id = ?1) {sent})
            AND rowid > ?3
          ORDER BY rowid
          LIMIT ?4"
    );
    let client_id = client_id.to_string();
    let uri = cairn_attention::message_render::client_uri(&client_id);
    let after = after.unwrap_or(0);
    db.read(|conn| {
        let sql = sql.clone();
        let client_id = client_id.clone();
        let uri = uri.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &sql,
                    params![client_id.as_str(), uri.as_str(), after, limit],
                )
                .await?;
            let mut messages = Vec::new();
            let mut last = None;
            while let Some(row) = rows.next().await? {
                messages.push(message_from_row(&row)?);
                last = Some(row.i64(11)?);
            }
            drop(rows);
            Ok((with_recipients(conn, messages).await?, last))
        })
    })
    .await
    .map_err(|error| db_error("Failed to read the client's inbox", error))
}

pub async fn insert_external_reply(
    db: &LocalDb,
    channel_id: &str,
    sender_run_id: &str,
    sender_name: &str,
    content: &str,
    created_at: i64,
) -> Result<Message, String> {
    insert_message_at_async(
        db,
        &ChannelType::Issue,
        Some(channel_id),
        Some(sender_run_id),
        sender_name,
        content,
        created_at,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub fn query_channel(
    db: &LocalDb,
    channel_type: &ChannelType,
    channel_id: &str,
    before: Option<&str>,
    after: Option<&str>,
    since: Option<i64>,
    until: Option<i64>,
    offset: Option<usize>,
    limit: Option<i64>,
) -> Result<ChannelPage, String> {
    let channel_type = channel_type.clone();
    let channel_id = channel_id.to_string();
    let before = before.map(str::to_string);
    let after = after.map(str::to_string);

    run_db_blocking(move || async move {
        query_channel_async(
            db,
            &channel_type,
            &channel_id,
            before.as_deref(),
            after.as_deref(),
            since,
            until,
            offset,
            limit,
        )
        .await
    })
}

const CHANNEL_WHERE: &str = "channel_type = ?1 AND channel_id = ?2
            AND (?3 IS NULL OR created_at < ?3 OR (created_at = ?3 AND rowid < ?4))
            AND (?5 IS NULL OR created_at > ?5 OR (created_at = ?5 AND rowid > ?6))
            AND (?7 IS NULL OR created_at >= ?7)
            AND (?8 IS NULL OR created_at <= ?8)";

// WHY: With a bound channel, Turso otherwise picks the type-only index and scans other channels.
fn channel_page_sql(tail: bool) -> String {
    let order = if tail {
        "created_at DESC, rowid DESC"
    } else {
        "created_at ASC, rowid ASC"
    };
    format!(
        "SELECT {MESSAGE_COLUMNS} FROM messages INDEXED BY idx_messages_channel
          WHERE {CHANNEL_WHERE}
          ORDER BY {order}
          LIMIT ?9 OFFSET ?10"
    )
}

pub struct ChannelPage {
    pub messages: Vec<Message>,
    pub offset: usize,
    pub total: usize,
    pub newest: bool,
}

#[allow(clippy::too_many_arguments)]
async fn query_channel_async(
    db: &LocalDb,
    channel_type: &ChannelType,
    channel_id: &str,
    before: Option<&str>,
    after: Option<&str>,
    since: Option<i64>,
    until: Option<i64>,
    offset: Option<usize>,
    limit: Option<i64>,
) -> Result<ChannelPage, String> {
    let limit = limit.unwrap_or(-1);
    let tail = after.is_none() && since.is_none() && offset.is_none();
    let skip = i64::try_from(offset.unwrap_or(0)).unwrap_or(i64::MAX);
    let channel_type = channel_type.to_string();
    let channel_id = channel_id.to_string();
    let before = before.map(str::to_string);
    let after = after.map(str::to_string);

    db.read(|conn| {
        let channel_type = channel_type.clone();
        let channel_id = channel_id.clone();
        let before = before.clone();
        let after = after.clone();
        Box::pin(async move {
            let before = match before.as_deref() {
                Some(id) => Some(known_cursor(conn, id).await?),
                None => None,
            };
            let after = match after.as_deref() {
                Some(id) => Some(known_cursor(conn, id).await?),
                None => None,
            };

            let mut counted = conn
                .query(
                    &format!(
                        "SELECT COUNT(*) FROM messages INDEXED BY idx_messages_channel
                          WHERE {CHANNEL_WHERE}"
                    ),
                    params![
                        channel_type.as_str(),
                        channel_id.as_str(),
                        before.map(|(at, _)| at),
                        before.map(|(_, rowid)| rowid),
                        after.map(|(at, _)| at),
                        after.map(|(_, rowid)| rowid),
                        since,
                        until
                    ],
                )
                .await?;
            let total = match counted.next().await? {
                Some(row) => usize::try_from(row.i64(0)?).unwrap_or(0),
                None => 0,
            };
            drop(counted);

            let rows = conn
                .query(
                    &channel_page_sql(tail),
                    params![
                        channel_type.as_str(),
                        channel_id.as_str(),
                        before.map(|(at, _)| at),
                        before.map(|(_, rowid)| rowid),
                        after.map(|(at, _)| at),
                        after.map(|(_, rowid)| rowid),
                        since,
                        until,
                        limit,
                        skip
                    ],
                )
                .await?;

            let mut messages = collect_messages(conn, rows).await?;
            let offset = if tail {
                messages.reverse();
                total.saturating_sub(messages.len())
            } else {
                offset.unwrap_or(0)
            };
            Ok(ChannelPage {
                messages,
                offset,
                total,
                newest: tail,
            })
        })
    })
    .await
    .map_err(|error| db_error("Failed to query messages", error))
}

pub fn query_for_issue(
    db: &LocalDb,
    issue_key: &str,
    since: Option<i64>,
) -> Result<Vec<Message>, String> {
    let issue_key = issue_key.to_string();

    run_db_blocking(move || async move { query_for_issue_async(db, &issue_key, since).await })
}

async fn query_for_issue_async(
    db: &LocalDb,
    issue_key: &str,
    since: Option<i64>,
) -> Result<Vec<Message>, String> {
    let issue_key = issue_key.to_string();

    db.read(|conn| {
        let issue_key = issue_key.clone();
        Box::pin(async move {
            let sql = format!(
                "SELECT {} FROM messages
                     WHERE channel_type = 'issue'
                       AND channel_id = ?1
                       AND (?2 IS NULL OR created_at >= ?2)
                     ORDER BY created_at ASC
                     LIMIT 200",
                MESSAGE_COLUMNS
            );
            let rows = conn.query(&sql, params![issue_key.as_str(), since]).await?;

            collect_messages(conn, rows).await
        })
    })
    .await
    .map_err(|error| db_error("Failed to query issue messages", error))
}

pub fn query_directs_for_job(
    db: &LocalDb,
    job_id: &str,
    since: Option<i64>,
    until: Option<i64>,
    offset: Option<usize>,
    limit: Option<i64>,
) -> Result<DirectsPage, String> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        query_directs_for_job_async(db, &job_id, since, until, offset, limit).await
    })
}

pub struct DirectsPage {
    pub messages: Vec<Message>,
    pub offset: usize,
    pub total: usize,
}

async fn query_directs_for_job_async(
    db: &LocalDb,
    job_id: &str,
    since: Option<i64>,
    until: Option<i64>,
    offset: Option<usize>,
    limit: Option<i64>,
) -> Result<DirectsPage, String> {
    let job_id = job_id.to_string();
    let limit = limit.map(|limit| usize::try_from(limit).unwrap_or(0));

    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut counted = conn
                .query(
                    &directs_for_job_count_sql(),
                    params![job_id.as_str(), since, until],
                )
                .await?;
            let total = match counted.next().await? {
                Some(row) => usize::try_from(row.i64(0)?).unwrap_or(0),
                None => 0,
            };
            drop(counted);

            let tail = since.is_none() && offset.is_none();
            let fetch = match limit {
                Some(limit) if tail => i64::try_from(limit).unwrap_or(i64::MAX),
                Some(limit) => {
                    i64::try_from(offset.unwrap_or(0).saturating_add(limit)).unwrap_or(i64::MAX)
                }
                None => -1,
            };
            let mut messages = Vec::new();
            for side in [DirectSide::Received, DirectSide::Sent] {
                let mut rows = conn
                    .query(
                        &directs_for_job_sql(side, tail),
                        params![job_id.as_str(), since, until, fetch],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    messages.push(message_from_row(&row)?);
                }
            }
            messages.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
            messages.dedup_by(|a, b| a.id == b.id);
            let start = match (tail, limit) {
                (true, Some(limit)) => messages.len().saturating_sub(limit),
                (true, None) => 0,
                (false, _) => offset.unwrap_or(0).min(messages.len()),
            };
            messages.drain(..start);
            if let Some(limit) = limit {
                messages.truncate(limit);
            }
            let offset = if tail {
                total.saturating_sub(messages.len())
            } else {
                offset.unwrap_or(0)
            };
            Ok(DirectsPage {
                messages: with_recipients(conn, messages).await?,
                offset,
                total,
            })
        })
    })
    .await
    .map_err(|error| db_error("Failed to query node messages", error))
}

fn directs_for_job_count_sql() -> String {
    "SELECT COUNT(*) FROM (
        SELECT rr.message_id AS id
          FROM message_recipients rr INDEXED BY idx_message_recipients_job
         WHERE rr.recipient_job_id = ?1
           AND (?2 IS NULL OR rr.created_at >= ?2)
           AND (?3 IS NULL OR rr.created_at <= ?3)
        UNION
        SELECT m.id AS id FROM runs r
          JOIN messages m INDEXED BY idx_messages_sender ON m.sender_run_id = r.id
         WHERE r.job_id = ?1 AND m.sender_run_id IS NOT NULL
           AND m.channel_type = 'direct'
           AND (?2 IS NULL OR m.created_at >= ?2)
           AND (?3 IS NULL OR m.created_at <= ?3)
     )"
    .to_string()
}

#[derive(Clone, Copy)]
enum DirectSide {
    Received,
    Sent,
}

// WHY: Force the sender index so Turso starts with this job's runs rather than scanning workspace directs.
fn directs_for_job_sql(side: DirectSide, newest_first: bool) -> String {
    let order = if newest_first { "DESC" } else { "ASC" };
    let columns = qualified_message_columns("m");
    match side {
        DirectSide::Received => format!(
            "SELECT {columns} FROM message_recipients rr INDEXED BY idx_message_recipients_job
               JOIN messages m ON m.id = rr.message_id
              WHERE rr.recipient_job_id = ?1
                AND (?2 IS NULL OR rr.created_at >= ?2)
           AND (?3 IS NULL OR rr.created_at <= ?3)
              ORDER BY rr.created_at {order}, rr.message_id {order}
              LIMIT ?4"
        ),
        DirectSide::Sent => format!(
            "SELECT {columns} FROM runs r
               JOIN messages m INDEXED BY idx_messages_sender ON m.sender_run_id = r.id
              WHERE r.job_id = ?1 AND m.sender_run_id IS NOT NULL
                AND m.channel_type = 'direct'
                AND (?2 IS NULL OR m.created_at >= ?2)
           AND (?3 IS NULL OR m.created_at <= ?3)
              ORDER BY m.created_at {order}, m.id {order}
              LIMIT ?4"
        ),
    }
}

fn qualified_message_columns(alias: &str) -> String {
    MESSAGE_COLUMNS
        .split(',')
        .map(|column| format!("{alias}.{}", column.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::LocalDb;
    use cairn_db::turso::params;

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("messages-test.db").await
    }

    async fn insert_at(
        db: &LocalDb,
        channel_type: &ChannelType,
        channel_id: Option<&str>,
        sender_run_id: Option<&str>,
        sender_name: &str,
        content: &str,
        ts: i32,
    ) -> Message {
        let id = Uuid::new_v4().to_string();
        let channel_type = channel_type.to_string();
        let channel_id = channel_id.map(str::to_string);
        let sender_run_id = sender_run_id.map(str::to_string);
        let sender_name = sender_name.to_string();
        let content = content.to_string();

        db.write(|conn| {
            let id = id.clone();
            let channel_type = channel_type.clone();
            let channel_id = channel_id.clone();
            let sender_run_id = sender_run_id.clone();
            let sender_name = sender_name.clone();
            let content = content.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO messages (
                        id, channel_type, channel_id, sender_run_id, sender_name,
                        content, created_at
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        id.as_str(),
                        channel_type.as_str(),
                        channel_id.as_deref(),
                        sender_run_id.as_deref(),
                        sender_name.as_str(),
                        content.as_str(),
                        ts
                    ],
                )
                .await?;
                load_message_by_id(conn, &id).await
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_insert_and_query_channel() {
        let db = migrated_db().await;

        let msg = insert_message_at_async(
            &db,
            &ChannelType::Project,
            Some("proj-1"),
            Some("run-1"),
            "builder-1",
            "taking src/api/",
            1,
        )
        .await
        .unwrap();

        assert_eq!(msg.sender_name, "builder-1");
        assert_eq!(msg.content, "taking src/api/");
        assert!(matches!(msg.channel_type, ChannelType::Project));

        let page = query_channel_async(
            &db,
            &ChannelType::Project,
            "proj-1",
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!((page.offset, page.total), (0, 1));
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].id, msg.id);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_cursor_pagination() {
        let db = migrated_db().await;

        let msg1 = insert_at(
            &db,
            &ChannelType::Issue,
            Some("CRN/1"),
            Some("run-1"),
            "builder-1",
            "first",
            1000,
        )
        .await;

        let _msg2 = insert_at(
            &db,
            &ChannelType::Issue,
            Some("CRN/1"),
            Some("run-2"),
            "builder-2",
            "second",
            2000,
        )
        .await;

        let msg3 = insert_at(
            &db,
            &ChannelType::Issue,
            Some("CRN/1"),
            Some("run-1"),
            "builder-1",
            "third",
            3000,
        )
        .await;

        let after_first = query_channel_async(
            &db,
            &ChannelType::Issue,
            "CRN/1",
            None,
            Some(&msg1.id),
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap()
        .messages;
        assert_eq!(after_first.len(), 2);
        assert_eq!(after_first[1].content, "third");

        let before_last = query_channel_async(
            &db,
            &ChannelType::Issue,
            "CRN/1",
            Some(&msg3.id),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap()
        .messages;
        assert_eq!(before_last.len(), 2);
        assert_eq!(before_last[0].content, "first");

        let adjacent = query_channel_async(
            &db,
            &ChannelType::Issue,
            "CRN/1",
            Some(&msg3.id),
            None,
            None,
            None,
            None,
            Some(1),
        )
        .await
        .unwrap();
        assert_eq!((adjacent.offset, adjacent.total), (1, 2));
        assert_eq!(adjacent.messages[0].content, "second");

        let rest = query_channel_async(
            &db,
            &ChannelType::Issue,
            "CRN/1",
            None,
            None,
            None,
            None,
            Some(1),
            Some(1),
        )
        .await
        .unwrap();
        assert_eq!((rest.offset, rest.total), (1, 3));
        assert_eq!(rest.messages.len(), 1);
        assert_eq!(rest.messages[0].content, "second");

        let newest = query_channel_async(
            &db,
            &ChannelType::Issue,
            "CRN/1",
            None,
            None,
            None,
            None,
            None,
            Some(2),
        )
        .await
        .unwrap();
        assert_eq!((newest.offset, newest.total), (1, 3));
        let contents: Vec<_> = newest.messages.iter().map(|m| m.content.as_str()).collect();
        assert_eq!(contents, ["second", "third"]);

        for (before, after) in [(Some("nope"), None), (None, Some("nope"))] {
            let error = query_channel_async(
                &db,
                &ChannelType::Issue,
                "CRN/1",
                before,
                after,
                None,
                None,
                None,
                Some(2),
            )
            .await
            .err()
            .expect("an unknown cursor is refused");
            assert!(error.contains("Message cursor 'nope' not found"), "{error}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_system_message() {
        let db = migrated_db().await;

        let msg = insert_message_at_async(
            &db,
            &ChannelType::Issue,
            Some("CRN/1"),
            Some("run-1"),
            "system",
            "builder-1 started",
            1,
        )
        .await
        .unwrap();

        assert_eq!(msg.sender_run_id.as_deref(), Some("run-1"));
        assert_eq!(msg.sender_name, "system");
    }

    fn direct(id: &str, recipients: &[(&str, &str)]) -> NewDirect {
        NewDirect {
            cause: cairn_domain::WakeCause::Addressed,
            id: id.to_string(),
            sender_run_id: Some("run-1".to_string()),
            sender_name: "builder-1".to_string(),
            content: "ready for handoff".to_string(),
            urgency: Some(DeliveryUrgency::Steer),
            created_at: 7,
            sender_client: None,
            recipients: recipients
                .iter()
                .map(|(job, run)| cairn_attention::direct::NewRecipient {
                    job_id: job.to_string(),
                    run_id_at_send: Some(run.to_string()),
                    wake: Some(cairn_domain::Wake::Wake),
                })
                .collect(),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_direct_is_stored_once_with_its_recipients_in_order() {
        let db = migrated_db().await;

        let msg = insert_direct_message(&db, direct("d1", &[("j2", "run-2"), ("j3", "run-3")]))
            .await
            .unwrap();

        assert!(matches!(msg.channel_type, ChannelType::Direct));
        let jobs: Vec<_> = msg
            .recipients
            .iter()
            .map(|recipient| {
                (
                    recipient.job_id.as_deref(),
                    recipient.run_id_at_send.as_deref(),
                    recipient.wake,
                )
            })
            .collect();
        assert_eq!(
            jobs,
            [
                (Some("j2"), Some("run-2"), Some(cairn_domain::Wake::Wake)),
                (Some("j3"), Some("run-3"), Some(cairn_domain::Wake::Wake)),
            ]
        );
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM messages", (), |row| row.i64(0))
                .await
                .unwrap(),
            1
        );

        let again = insert_direct_message(&db, direct("d1", &[("j2", "run-2"), ("j3", "run-3")]))
            .await
            .unwrap();
        assert_eq!(again.recipients.len(), 2);
        insert_direct_message(&db, direct("d1", &[("j2", "run-2")]))
            .await
            .unwrap_err();

        insert_message(&db, &ChannelType::Direct, None, None, "x", "no recipients").unwrap_err();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn same_second_messages_page_in_write_order() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at)
               VALUES('c','issue','CRN/1','a','first',1000),
                     ('a','issue','CRN/1','a','second',1000),
                     ('b','issue','CRN/1','a','third',1000),
                     ('z','issue','CRN/2','a','elsewhere',1000);",
        )
        .await
        .unwrap();
        let page =
            |before: Option<&'static str>, after: Option<&'static str>, limit: Option<i64>| {
                let db = &db;
                async move {
                    query_channel_async(
                        db,
                        &ChannelType::Issue,
                        "CRN/1",
                        before,
                        after,
                        None,
                        None,
                        None,
                        limit,
                    )
                    .await
                    .unwrap()
                    .messages
                    .into_iter()
                    .map(|message| message.content)
                    .collect::<Vec<_>>()
                }
            };

        assert_eq!(page(None, None, None).await, ["first", "second", "third"]);
        assert_eq!(page(None, Some("c"), None).await, ["second", "third"]);
        assert_eq!(page(None, None, Some(2)).await, ["second", "third"]);
        assert_eq!(page(Some("b"), None, Some(1)).await, ["second"]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_jobs_directs_merge_both_sides_once() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1),('other','p','running',1,1);
             INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at)
               VALUES('r1','j','p','crashed',1,1),('r2','j','p','live',2,2),('o1','other','p','live',1,1);
             INSERT INTO messages(id,channel_type,sender_run_id,sender_name,content,created_at) VALUES
               ('m1','direct','o1','peer','received',100),
               ('m2','direct','r2','me','sent',101),
               ('m3','direct','r1','me','to myself',102),
               ('m4','direct','o1','peer','not mine',103),
               ('m5','direct',NULL,'system','nudge',104),
               ('m6','issue','r1','me','not a direct',105);
             INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) VALUES
               ('m1',0,'other','o1',100),('m1',1,'j','r1',100),
               ('m2',0,'other','o1',101),
               ('m3',0,'j','r2',102),
               ('m4',0,'other','o1',103),
               ('m5',0,'j','r2',104);",
        )
        .await
        .unwrap();
        let contents = |messages: Vec<Message>| {
            messages
                .into_iter()
                .map(|message| message.content)
                .collect::<Vec<_>>()
        };

        let newest = query_directs_for_job_async(&db, "j", None, None, None, None)
            .await
            .unwrap();
        assert_eq!((newest.offset, newest.total), (0, 4));
        assert_eq!(
            newest.messages[0].recipients.len(),
            2,
            "a cc'd message carries every recipient"
        );
        assert_eq!(
            contents(newest.messages),
            ["received", "sent", "to myself", "nudge"]
        );

        let newest_two = query_directs_for_job_async(&db, "j", None, None, None, Some(2))
            .await
            .unwrap();
        assert_eq!((newest_two.offset, newest_two.total), (2, 4));
        assert_eq!(contents(newest_two.messages), ["to myself", "nudge"]);

        let oldest_two = query_directs_for_job_async(&db, "j", None, None, Some(0), Some(2))
            .await
            .unwrap();
        assert_eq!(contents(oldest_two.messages), ["received", "sent"]);

        let forward_two = query_directs_for_job_async(&db, "j", Some(101), None, None, Some(2))
            .await
            .unwrap();
        assert_eq!((forward_two.offset, forward_two.total), (0, 3));
        assert_eq!(contents(forward_two.messages), ["sent", "to myself"]);

        let forward_next = query_directs_for_job_async(&db, "j", Some(101), None, Some(2), Some(2))
            .await
            .unwrap();
        assert_eq!(contents(forward_next.messages), ["nudge"]);
        let bounded = query_directs_for_job_async(&db, "j", Some(101), Some(102), None, Some(1))
            .await
            .unwrap();
        assert_eq!((bounded.offset, bounded.total), (0, 2));
        assert_eq!(contents(bounded.messages), ["sent"]);
        let until_only = query_directs_for_job_async(&db, "j", None, Some(102), None, Some(2))
            .await
            .unwrap();
        assert_eq!((until_only.offset, until_only.total), (1, 3));
        assert_eq!(contents(until_only.messages), ["sent", "to myself"]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_channel_page_seeks_its_channel_in_index_order() {
        use cairn_db::turso::Value;
        let db = migrated_db().await;
        let mut binds = vec![Value::Text("issue".into()), Value::Text("CRN/1".into())];
        binds.extend([Value::Integer(1000), Value::Integer(7)]);
        binds.extend([
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Integer(50),
            Value::Integer(0),
        ]);
        for tail in [false, true] {
            let plan =
                crate::storage::query_plan(&db, &channel_page_sql(tail), binds.clone()).await;

            assert!(
                plan.contains("idx_messages_channel (channel_type=? AND channel_id=?)"),
                "the page must seek its one channel (tail {tail}):\n{plan}"
            );
            assert!(!crate::storage::plan_has_sort(&plan), "{plan}");
            assert!(!plan.contains("SCAN messages"), "{plan}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_jobs_received_directs_walk_its_recipient_rows_in_order() {
        use cairn_db::turso::Value;
        let db = migrated_db().await;
        for newest_first in [true, false] {
            let binds = vec![
                Value::Text("j".into()),
                Value::Null,
                Value::Null,
                Value::Integer(50),
            ];
            let plan = crate::storage::query_plan(
                &db,
                &directs_for_job_sql(DirectSide::Received, newest_first),
                binds,
            )
            .await;
            let recipients_first = plan
                .find("idx_message_recipients_job (recipient_job_id=?)")
                .unwrap_or_else(|| panic!("the job's recipient rows drive the read:\n{plan}"));
            let then_message = plan
                .find("SEARCH m USING INDEX sqlite_autoindex_messages_1 (id=?)")
                .or_else(|| plan.find("SEARCH m USING PRIMARY KEY"))
                .unwrap_or_else(|| panic!("each row fetches its message by key:\n{plan}"));
            assert!(recipients_first < then_message, "{plan}");
            assert!(!crate::storage::plan_has_sort(&plan), "{plan}");
            assert!(!plan.contains("idx_messages_channel_created"), "{plan}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_jobs_sent_directs_seek_each_of_its_runs() {
        use cairn_db::turso::Value;
        let db = migrated_db().await;
        for (side, seek) in [(
            DirectSide::Sent,
            "SEARCH m USING INDEX idx_messages_sender (sender_run_id=?)",
        )] {
            for newest_first in [true, false] {
                let binds = vec![
                    Value::Text("j".into()),
                    Value::Null,
                    Value::Null,
                    Value::Integer(50),
                ];
                let plan = crate::storage::query_plan(
                    &db,
                    &directs_for_job_sql(side, newest_first),
                    binds,
                )
                .await;
                let runs_first = plan
                    .find("SEARCH r USING INDEX idx_runs_job_id (job_id=?)")
                    .unwrap_or_else(|| panic!("the job's runs drive the read:\n{plan}"));
                let then_messages = plan
                    .find(seek)
                    .unwrap_or_else(|| panic!("each run seeks its own directs:\n{plan}"));
                assert!(runs_first < then_messages, "{plan}");
                assert!(!plan.contains("idx_messages_channel_created"), "{plan}");
            }
        }
    }
}
