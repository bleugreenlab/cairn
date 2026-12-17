//! Project and issue message resource readers.

use super::common::{lookup_project_by_key, parse_optional_i64_param, read_resource};
use cairn_core::internal::resource_support::query::find_query_value;

use cairn_common::query::QueryParam;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::paging::{record_end, ReadLimits, RecordPage};
use cairn_core::internal::storage::LocalDb;

/// The default page of a message stream.
const DEFAULT_MESSAGE_LIMIT: i64 = 50;
/// The most messages one page of a model's read holds; a larger `limit` reads
/// this many, and the page's footer names the next.
pub(super) const MAX_MESSAGE_LIMIT: i64 = 200;

// ============================================================================
// Message Resource Readers
// ============================================================================

/// A message stream read: the cursors and `since` choose which messages, and
/// `offset`/`limit` the page of them.
struct MessageQuery {
    before: Option<String>,
    after: Option<String>,
    since: Option<i64>,
    until: Option<i64>,
    offset: Option<usize>,
    limit: Option<i64>,
}

impl MessageQuery {
    /// The page size to read. A model's read takes the requested `limit` or
    /// the default, at most [`MAX_MESSAGE_LIMIT`]; a read from code takes the
    /// requested `limit` exactly, and every message without one (`None`).
    fn limit(&self, limits: ReadLimits) -> Option<i64> {
        match limits {
            ReadLimits::Paged => Some(
                self.limit
                    .unwrap_or(DEFAULT_MESSAGE_LIMIT)
                    .clamp(1, MAX_MESSAGE_LIMIT),
            ),
            ReadLimits::Whole => self.limit.map(|limit| limit.max(1)),
        }
    }
}

/// Parse a message resource's query params. Channels take the `before` and
/// `after` cursors; a node or task's direct stream does not.
fn parse_message_query(params: &[QueryParam], cursors: bool) -> Result<MessageQuery, String> {
    let accepted: &[&str] = if cursors {
        &["before", "after", "since", "until", "offset", "limit"]
    } else {
        &["since", "until", "offset", "limit"]
    };
    if let Some(unsupported) = params
        .iter()
        .find(|param| !accepted.contains(&param.key.as_str()))
    {
        let resource = if cursors { "message" } else { "node message" };
        return Err(format!(
            "Unsupported query parameter '{}' for {resource} resource",
            unsupported.key
        ));
    }
    let offset = parse_optional_i64_param(params, "offset")?
        .map(|offset| {
            usize::try_from(offset)
                .map_err(|_| format!("Invalid offset '{offset}' for a message resource"))
        })
        .transpose()?;

    Ok(MessageQuery {
        before: find_query_value(params, "before").map(|value| value.to_string()),
        after: find_query_value(params, "after").map(|value| value.to_string()),
        since: find_query_value(params, "since")
            .map(|raw| {
                cairn_core::internal::clock::parse_time_bound(
                    cairn_core::internal::clock::host(),
                    "since",
                    raw.trim(),
                    false,
                )
            })
            .transpose()?,
        until: find_query_value(params, "until")
            .map(|raw| {
                cairn_core::internal::clock::parse_time_bound(
                    cairn_core::internal::clock::host(),
                    "until",
                    raw.trim(),
                    true,
                )
            })
            .transpose()?,
        offset,
        limit: parse_optional_i64_param(params, "limit")?,
    })
}

/// A page of messages read off one stream, for the read view to continue in
/// messages.
fn message_page(
    body: String,
    unit_ends: Vec<usize>,
    offset: usize,
    limit: Option<i64>,
    total: usize,
) -> RecordPage {
    RecordPage {
        body,
        noun: "messages",
        offset,
        limit: limit.map(|limit| usize::try_from(limit).unwrap_or(0)),
        shown: unit_ends.len(),
        total: Some(total),
        more: false,
        prelude_lines: None,
        unit_ends: Some(unit_ends),
        continue_at: None,
    }
}

/// A page's count line: how many messages it holds, and which of the whole
/// stream when it holds fewer than all of them.
fn count_line(offset: usize, shown: usize, total: usize) -> String {
    if shown == 0 || shown == total {
        format!("{shown} message(s)\n\n")
    } else {
        format!(
            "messages {}\u{2013}{} of {total}\n\n",
            offset + 1,
            offset + shown
        )
    }
}

/// Append one line per message to `out`, returning where each ends (a
/// message's content may span lines).
fn push_messages(out: &mut String, messages: &[cairn_core::models::Message]) -> Vec<usize> {
    if messages.is_empty() {
        out.push_str("(no messages)");
        return Vec::new();
    }

    let mut ends = Vec::with_capacity(messages.len());
    for msg in messages {
        let ts = cairn_core::internal::clock::stamp_with_seconds(msg.created_at)
            .unwrap_or_else(|| msg.created_at.to_string());
        out.push_str(&format!("[{}] {}: {}\n", ts, msg.sender_name, msg.content));
        ends.push(record_end(out));
    }
    ends
}

/// The references block for what a page of messages cites, after the page.
/// One block for the page, so a URI several messages cite is explained once;
/// each message's own content is scanned, never its sender's address.
async fn references_after(orch: &Orchestrator, messages: &[cairn_core::models::Message]) -> String {
    let cited = messages
        .iter()
        .map(|msg| cairn_common::references::without_references_block(&msg.content))
        .collect::<Vec<_>>()
        .join("\n\n");
    match super::references::references_block(orch, &cited).await {
        Some(block) => format!("\n{block}\n"),
        None => String::new(),
    }
}

pub(super) async fn read_project_messages(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    project_messages_page(orch, db, project_key, params, limits)
        .await
        .map(|page| page.body)
}

/// One page of a project's board, oldest first. A model's read is bounded to
/// one page and its footer names the next; a read from code takes every
/// message unless it asks for fewer.
pub(super) async fn project_messages_page(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    // Validate project exists. The lookup's read releases before the channel
    // query, which runs on a blocking worker of its own.
    let key = project_key.to_owned();
    let project_ctx = read_resource(db, move |conn| {
        Box::pin(async move {
            lookup_project_by_key(conn, &key)
                .await
                .map_err(|_| format!("Project '{}' not found", key))
        })
    })
    .await?;

    let query = parse_message_query(params, true)?;
    let limit = query.limit(limits);
    let offset = query.offset.unwrap_or(0);
    let (messages, total) = cairn_core::messages::db::query_channel(
        db,
        &cairn_core::models::ChannelType::Project,
        &project_ctx.project_key,
        query.before.as_deref(),
        query.after.as_deref(),
        query.since,
        query.until,
        offset,
        limit,
    )
    .map_err(|e| format!("Failed to query messages: {}", e))?;
    let mut out = format!("# Messages — {}\n\n", project_ctx.project_key);
    out.push_str(&project_board_purpose(&project_ctx.project_key));
    out.push_str(&count_line(offset, messages.len(), total));
    let ends = push_messages(&mut out, &messages);
    out.push_str(&references_after(orch, &messages).await);
    Ok(message_page(out, ends, offset, limit, total))
}

/// What the project board is for, said on the board itself. Nothing routes a
/// project-channel message to a session, so a caller choosing between this
/// page and a live thread needs to know that before posting.
fn project_board_purpose(project_key: &str) -> String {
    let threads = cairn_uri::build_project_threads_uri(project_key);
    format!(
        "A project-wide board: a message appended here is stored for whoever reads this page, \
         and it wakes no agent. To reach a live session, append to a thread (listed at \
         [{threads}]({threads})) or to a node's `/messages`.\n\n"
    )
}

/// The citable address of a message read from `project_key`'s database: in
/// its first recipient's project when that recipient has an address.
fn cite_uri(msg: &cairn_core::models::Message, project_key: &str) -> String {
    cairn_attention::message_render::message_uri(msg)
        .unwrap_or_else(|| cairn_uri::build_message_uri(project_key, msg.number))
}

/// A direct message's line carries its citable address, its delivery urgency
/// (whether it woke its recipient or rode along is part of what was said), and,
/// when it went to several recipients, all of them in the order they were
/// named. Rows written before system directs recorded urgency show none.
/// Returns where each message ends in `out`.
fn push_direct_messages(
    out: &mut String,
    messages: &[cairn_core::models::Message],
    project_key: &str,
) -> Vec<usize> {
    if messages.is_empty() {
        out.push_str("(no messages)");
        return Vec::new();
    }

    let mut ends = Vec::with_capacity(messages.len());
    for msg in messages {
        let ts = cairn_core::internal::clock::stamp_with_seconds(msg.created_at)
            .unwrap_or_else(|| msg.created_at.to_string());
        let urgency = msg
            .urgency
            .map(|urgency| format!(" ({})", urgency.as_str()))
            .unwrap_or_default();
        let to = if msg.recipients.len() > 1 {
            let names = msg
                .recipients
                .iter()
                .map(|recipient| recipient.label())
                .collect::<Vec<_>>()
                .join(", ");
            format!(" to {names}")
        } else {
            String::new()
        };
        out.push_str(&format!(
            "[{ts} · {}] {}{urgency}{to}: {}\n",
            cite_uri(msg, project_key),
            msg.sender_name,
            msg.content
        ));
        ends.push(record_end(out));
    }
    ends
}

/// Whether a message belongs to `project_key`: a direct when one of its
/// recipients is a job of that project, a channel message when its channel
/// is the project, one of its issues, or one of its threads.
async fn message_in_project(
    db: &LocalDb,
    msg: &cairn_core::models::Message,
    project_key: &str,
) -> Result<bool, String> {
    use cairn_core::models::ChannelType;
    let key = cairn_uri::canonical_project(project_key);
    match msg.channel_type {
        ChannelType::Direct => {
            let jobs: Vec<String> = msg
                .recipients
                .iter()
                .filter_map(|recipient| recipient.job_id.clone())
                .collect();
            for job in jobs {
                let project = db
                    .query_opt_text(
                        "SELECT p.key FROM jobs j
                           LEFT JOIN issues i ON i.id = j.issue_id
                           JOIN projects p ON p.id = COALESCE(i.project_id, j.project_id)
                          WHERE j.id = ?1",
                        (job,),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                if project.is_some_and(|project| cairn_uri::canonical_project(&project) == key) {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        ChannelType::Project => Ok(msg
            .channel_id
            .as_deref()
            .is_some_and(|channel| cairn_uri::canonical_project(channel) == key)),
        ChannelType::Issue => Ok(msg
            .channel_id
            .as_deref()
            .and_then(|channel| channel.split_once('/'))
            .is_some_and(|(project, _)| cairn_uri::canonical_project(project) == key)),
        ChannelType::Thread => {
            let Some(thread_id) = msg.channel_id.clone() else {
                return Ok(false);
            };
            let project = db
                .query_opt_text(
                    "SELECT p.key FROM threads t JOIN projects p ON p.id = t.project_id WHERE t.id = ?1",
                    (thread_id,),
                )
                .await
                .map_err(|error| error.to_string())?;
            Ok(project.is_some_and(|project| cairn_uri::canonical_project(&project) == key))
        }
    }
}

/// Read one stored message by its citable address: who sent it, when, at what
/// urgency, every recipient in position order with the wake its own mutes
/// left it, and the content with what it cites.
pub(super) async fn read_project_message(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    id: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    use cairn_db::storage::address_numbers::{resolve, with_legacy_line, Numbered};
    let received = cairn_uri::CairnResource::ProjectMessage {
        project: project_key.to_string(),
        id: id.to_string(),
    }
    .to_uri();
    if let Some(param) = params.first() {
        return Err(format!(
            "Unsupported query parameter '{}' for {received}",
            param.key
        ));
    }
    let not_found = || format!("Message {received} not found.");
    let resolved = match resolve(db, Numbered::Message, None, id).await {
        Ok(Some(resolved)) => resolved,
        Ok(None) => return Err(not_found()),
        Err(error) => return Err(format!("Failed to read {received}: {error}")),
    };
    let uri = cairn_uri::build_message_uri(project_key, resolved.number);
    let msg = match cairn_core::messages::db::get_message_by_id_async(db, &resolved.id).await {
        Ok(Some(msg)) => msg,
        Ok(None) => return Err(not_found()),
        Err(error) => return Err(format!("Failed to read {uri}: {error}")),
    };
    match message_in_project(db, &msg, project_key).await {
        Ok(true) => {}
        Ok(false) => return Err(not_found()),
        Err(error) => return Err(format!("Failed to read {uri}: {error}")),
    }
    let ts = cairn_core::internal::clock::stamp_with_seconds(msg.created_at)
        .unwrap_or_else(|| msg.created_at.to_string());
    let mut out = format!("# Message — {uri}\n\n");
    out.push_str(&format!("- From: {}\n- Sent: {ts}\n", msg.sender_name));
    if let Some(urgency) = msg.urgency {
        out.push_str(&format!("- Urgency: {}\n", urgency.as_str()));
    }
    if msg.recipients.is_empty() {
        let channel = msg.channel_id.as_deref().unwrap_or("none");
        out.push_str(&format!("- Channel: {} {channel}\n", msg.channel_type));
    } else {
        out.push_str("- To:\n");
        for (position, recipient) in msg.recipients.iter().enumerate() {
            let wake = recipient
                .wake
                .map(|wake| format!(" ({})", wake.as_str()))
                .unwrap_or_default();
            out.push_str(&format!(
                "  {}. {}{wake}\n",
                position + 1,
                recipient.label()
            ));
        }
    }
    out.push_str(&format!("\n{}\n", msg.content));
    out.push_str(&references_after(orch, std::slice::from_ref(&msg)).await);
    Ok(with_legacy_line(&resolved, &received, &uri, out))
}

/// Read the direct-message stream for a node, thread, or sub-agent task.
/// Symmetric with the `/messages` append target: `task_name = None` reads the
/// home's own direct messages, `Some` reads a sub-task's. Returns the direct
/// messages where the resolved job is sender or recipient across all of its
/// runs, oldest first, windowed as [`cairn_core::messages::db::query_directs_for_job`]
/// describes.
#[allow(clippy::too_many_arguments)]
pub(super) async fn read_node_messages(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    node_messages_page(
        orch,
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        params,
        limits,
    )
    .await
    .map(|page| page.body)
}

/// One page of a node or task's direct stream. Without `since` or `offset`
/// it is the newest `limit` messages (the whole stream when the read takes no
/// `limit`), and the page says where that window sits in the whole stream so
/// the earlier messages stay in reach.
#[allow(clippy::too_many_arguments)]
pub(super) async fn node_messages_page(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    let query = parse_message_query(params, false)?;
    let limit = query.limit(limits);

    let job_id =
        cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
            db,
            project_key,
            number,
            exec_seq,
            node_name,
            task_name,
        )
        .await?;

    let page = cairn_core::messages::db::query_directs_for_job(
        db,
        &job_id,
        query.since,
        query.until,
        query.offset,
        limit,
    )
    .map_err(|e| format!("Failed to query messages: {}", e))?;
    let home = cairn_uri::build_node_uri(project_key, number, exec_seq, node_name);
    let label = match task_name {
        Some(task) => format!("{home}/task/{task}"),
        None => home,
    };
    let mut out = format!("# Messages \u{2014} {}\n\n", label);
    if query.since.is_none() && query.offset.is_none() && page.offset > 0 {
        out.push_str(&format!(
            "{} message(s), the newest of {}; `offset=0` reads from the oldest\n\n",
            page.messages.len(),
            page.total
        ));
    } else {
        out.push_str(&count_line(page.offset, page.messages.len(), page.total));
    }
    let ends = push_direct_messages(&mut out, &page.messages, project_key);
    out.push_str(&references_after(orch, &page.messages).await);
    Ok(message_page(out, ends, page.offset, limit, page.total))
}

pub(super) async fn read_issue_messages(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    issue_messages_page(orch, db, project_key, number, params, limits)
        .await
        .map(|page| page.body)
}

/// One page of an issue's channel, oldest first.
pub(super) async fn issue_messages_page(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    // Use KEY/NUMBER as channel_id (matches how messages are stored)
    let issue_key = format!("{}/{}", project_key, number);

    let query = parse_message_query(params, true)?;
    let limit = query.limit(limits);
    let offset = query.offset.unwrap_or(0);
    let (messages, total) = cairn_core::messages::db::query_channel(
        db,
        &cairn_core::models::ChannelType::Issue,
        &issue_key,
        query.before.as_deref(),
        query.after.as_deref(),
        query.since,
        query.until,
        offset,
        limit,
    )
    .map_err(|e| format!("Failed to query messages: {}", e))?;
    let mut out = format!("# Messages — {}/{}\n\n", project_key, number);
    out.push_str(&count_line(offset, messages.len(), total));
    let ends = push_messages(&mut out, &messages);
    out.push_str(&references_after(orch, &messages).await);
    Ok(message_page(out, ends, offset, limit, total))
}

#[cfg(test)]
mod tests {
    use super::{node_messages_page, read_node_messages, ReadLimits, MAX_MESSAGE_LIMIT};

    #[tokio::test(flavor = "current_thread")]
    async fn message_time_bounds_filter_before_counting_and_paging() {
        use cairn_common::query::QueryParam;
        let db = cairn_core::internal::storage::migrated_test_db("message-time-bounds.db").await;
        let start = cairn_core::internal::clock::parse_time_bound(
            cairn_core::internal::clock::host(),
            "since",
            "2026-12-04",
            false,
        )
        .unwrap();
        let end = cairn_core::internal::clock::parse_time_bound(
            cairn_core::internal::clock::host(),
            "until",
            "2026-12-04",
            true,
        )
        .unwrap();
        for (id, at) in [
            ("before", start - 1),
            ("first", start),
            ("last", end),
            ("after", end + 1),
        ] {
            db.execute(
                "INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at) VALUES(?1,'project','p','sender',?1,?2)",
                (id, at),
            ).await.unwrap();
        }
        for (since, until) in [
            ("2026-12-04".to_string(), "2026-12-04".to_string()),
            (start.to_string(), end.to_string()),
            (
                chrono::DateTime::from_timestamp(start, 0)
                    .unwrap()
                    .to_rfc3339(),
                chrono::DateTime::from_timestamp(end, 0)
                    .unwrap()
                    .to_rfc3339(),
            ),
        ] {
            let params = [
                QueryParam {
                    key: "since".into(),
                    value: since,
                },
                QueryParam {
                    key: "until".into(),
                    value: until,
                },
            ];
            for cursors in [true, false] {
                let query = super::parse_message_query(&params, cursors).unwrap();
                assert_eq!((query.since, query.until), (Some(start), Some(end)));
            }
            let query = super::parse_message_query(&params, true).unwrap();
            let (messages, total) = cairn_core::messages::db::query_channel(
                &db,
                &cairn_core::models::ChannelType::Project,
                "p",
                None,
                None,
                query.since,
                query.until,
                1,
                Some(1),
            )
            .unwrap();
            assert_eq!(total, 2);
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].content, "last");
        }
        for key in ["since", "until"] {
            let refusal = super::parse_message_query(
                &[QueryParam {
                    key: key.into(),
                    value: "yesterday".into(),
                }],
                false,
            )
            .err()
            .unwrap();
            assert!(
                refusal.contains(&format!("Invalid {key} 'yesterday'")),
                "{refusal}"
            );
        }
    }

    /// A thread's `/messages` is its session's direct stream across every run
    /// the session has had, newest window first, each line with its urgency,
    /// headed by the thread's own address.
    #[tokio::test(flavor = "current_thread")]
    async fn a_threads_messages_show_its_newest_directs_across_runs_with_urgency() {
        let db = cairn_core::internal::storage::migrated_test_db("thread-node-messages.db").await;
        let mut script = String::from(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','ux',1,1);
             INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at) VALUES('j','p','t','running','thread',1,1);
             INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at) VALUES('r1','j','p','crashed',1,1);
             INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at) VALUES('r2','j','p','live',2,2);",
        );
        // Sixty older directs to the first run: more than one default page.
        for i in 0..60 {
            script.push_str(&format!(
                "INSERT INTO messages(id,channel_type,sender_name,content,created_at,urgency) \
                 VALUES('old-{i}','direct','cairn://p/p/peer','history {i:02}',{at},'steer');
                 INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) \
                 VALUES('old-{i}',0,'j','r1',{at});",
                at = 100 + i
            ));
        }
        db.execute_script(&script).await.unwrap();
        db.write(|conn| {
            Box::pin(async move {
                cairn_attention::direct::insert_system_direct_push_conn(
                    conn,
                    "j",
                    "r1",
                    "a passive verdict",
                    cairn_core::messages::queued::DeliveryUrgency::Passive,
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let orch = crate::test_support::test_orchestrator(db);
        let db = &orch.db.local;
        let page = node_messages_page(&orch, db, "p", 0, 0, "ux", None, &[], ReadLimits::Paged)
            .await
            .unwrap();
        assert_eq!(
            (page.offset, page.shown, page.total),
            (11, 50, Some(61)),
            "the newest page says where it sits in the whole stream"
        );
        let read = page.body;
        let whole = read_node_messages(&orch, db, "p", 0, 0, "ux", None, &[], ReadLimits::Whole)
            .await
            .unwrap();
        assert!(whole.contains("history 00"), "{whole}");
        assert!(whole.contains("history 59"), "{whole}");
        assert!(
            read.contains("50 message(s), the newest of 61; `offset=0` reads from the oldest"),
            "{read}"
        );

        assert!(
            read.contains("system (passive): a passive verdict"),
            "{read}"
        );
        assert!(read.contains("(steer): history 59"), "{read}");
        assert!(
            !read.contains("history 00"),
            "the oldest fall outside the window: {read}"
        );
        let newest = read.find("a passive verdict").unwrap();
        assert!(
            read.find("history 59").unwrap() < newest,
            "oldest first within the window"
        );

        let forward = read_node_messages(
            &orch,
            db,
            "p",
            0,
            0,
            "ux",
            None,
            &[cairn_common::query::QueryParam {
                key: "since".into(),
                value: "100".into(),
            }],
            ReadLimits::Paged,
        )
        .await
        .unwrap();
        assert!(
            forward.contains("history 00"),
            "`since` reads forward: {forward}"
        );

        // A model's page is held to the maximum, counted, so its footer can
        // name the rest.
        let window = |offset: &str, limit: &str| {
            vec![
                cairn_common::query::QueryParam {
                    key: "offset".into(),
                    value: offset.into(),
                },
                cairn_common::query::QueryParam {
                    key: "limit".into(),
                    value: limit.into(),
                },
            ]
        };
        let held = node_messages_page(
            &orch,
            db,
            "p",
            0,
            0,
            "ux",
            None,
            &window("0", "500"),
            ReadLimits::Paged,
        )
        .await
        .unwrap();
        assert_eq!(
            (held.offset, held.limit, held.total),
            (0, Some(MAX_MESSAGE_LIMIT as usize), Some(61))
        );

        // A read from code takes exactly the window it asks for.
        let oldest = node_messages_page(
            &orch,
            db,
            "p",
            0,
            0,
            "ux",
            None,
            &window("0", "3"),
            ReadLimits::Whole,
        )
        .await
        .unwrap();
        assert_eq!(
            (oldest.offset, oldest.limit, oldest.total),
            (0, Some(3), Some(61))
        );
        assert_eq!(oldest.unit_ends.as_deref().map(<[usize]>::len), Some(3));
        assert!(oldest.body.contains("history 02"), "{}", oldest.body);
        assert!(!oldest.body.contains("history 03"), "{}", oldest.body);
    }
}
