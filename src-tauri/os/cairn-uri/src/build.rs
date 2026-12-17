//! `build_*` URI constructors and the `CairnResource::to_uri` serializer.

use super::types::{AttachmentRef, AttachmentScopeRef, CairnResource, ThreadHome, PROJECT_SCOPE};

impl crate::OutputOwner {
    pub fn uri(&self) -> String {
        let parent = self.parent().to_uri();
        match self.item() {
            Some(item) => format!("{parent}/items/{item}/output"),
            None => format!("{parent}/output"),
        }
    }
}

pub fn canonical_project(project: impl AsRef<str>) -> String {
    project.as_ref().to_lowercase()
}

/// Canonicalize the project segment of a `cairn://p/...` identity while
/// preserving every other byte. Identity keys may embed a URI behind a prefix
/// (for example `review:cairn://p/PROJECT/42`), so parsing only a standalone URI
/// is insufficient at storage boundaries.
pub fn canonicalize_uri_identity(value: &str) -> String {
    const MARKER: &str = "cairn://p/";
    let Some(marker_start) = value.find(MARKER) else {
        return value.to_string();
    };
    let project_start = marker_start + MARKER.len();
    let project_end = value[project_start..]
        .find('/')
        .map(|offset| project_start + offset)
        .unwrap_or(value.len());
    format!(
        "{}{}{}",
        &value[..project_start],
        canonical_project(&value[project_start..project_end]),
        &value[project_end..]
    )
}

/// Percent-encode one path segment that carries caller data (a database table
/// name or a primary-key value). Everything outside the RFC 3986 unreserved set
/// is escaped, so `/`, `?`, `%` and spaces can never change the address's shape.
/// [`decode_path_segment`] is its exact inverse.
pub fn encode_path_segment(segment: &str) -> String {
    crate::percent::encode_component(segment)
}

/// Decode a segment written by [`encode_path_segment`]. A malformed escape or
/// non-UTF-8 result is an error naming the segment.
pub fn decode_path_segment(segment: &str) -> Result<String, String> {
    crate::percent::decode_component(segment)
}

/// `{db_root}/{table}`: one table's row collection under a database root,
/// `cairn://db` or a thread's `cairn://p/P/NAME/db`.
pub fn build_db_table_uri(db_root: &str, table: &str) -> String {
    format!("{db_root}/{}", encode_path_segment(table))
}

/// `{db_root}/{table}/{pk}`: one row, by single-column primary key.
pub fn build_db_row_uri(db_root: &str, table: &str, pk: &str) -> String {
    format!(
        "{}/{}",
        build_db_table_uri(db_root, table),
        encode_path_segment(pk)
    )
}

/// Whether a path segment is a storage id: a UUID (8-4-4-4-12 hex) or a run of
/// sixteen or more hex characters. No canonical address renders one (cairn/3143,
/// `docs/agent-facing-identifiers.md`): a resource whose segment would
/// otherwise be a storage id declares a short handle instead. Legacy links
/// still carry them, so parsing accepts them and labels shorten them.
pub fn is_storage_id_segment(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    let uuid = bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        });
    let mut run = 0usize;
    let long_hex = bytes.iter().any(|byte| {
        run = if byte.is_ascii_hexdigit() { run + 1 } else { 0 };
        run >= 16
    });
    uuid || long_hex
}

/// One check ledger row: `cairn://p/{project}/check-observations/{n}`, by the
/// number it took within its project when it was recorded.
pub fn build_project_check_observation_uri(project: &str, number: u64) -> String {
    check_observation_path(project, number)
}

// One path function per numbered shape, shared by its typed builder (which
// takes the number) and `to_uri` (which renders whatever segment it parsed).
fn check_observation_path(project: &str, segment: impl std::fmt::Display) -> String {
    format!(
        "{}/check-observations/{segment}",
        build_project_uri(project)
    )
}

fn check_request_path(project: &str, segment: impl std::fmt::Display) -> String {
    format!("{}/check-requests/{segment}", build_project_uri(project))
}

fn message_path(project: &str, segment: impl std::fmt::Display) -> String {
    format!("{}/{segment}", build_project_messages_uri(project))
}

fn operator_message_path(segment: impl std::fmt::Display) -> String {
    format!("cairn://operator/messages/{segment}")
}

fn request_path(segment: impl std::fmt::Display) -> String {
    format!("cairn://requests/{segment}")
}

fn task_batch_path(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    segment: impl std::fmt::Display,
) -> String {
    format!(
        "{}/{segment}",
        build_task_batches_uri(project, number, exec_seq, node_id, task_name)
    )
}

/// One check request: `cairn://p/{project}/check-requests/{n}`, by the number
/// it took within its project when it was filed.
pub fn build_project_check_request_uri(project: &str, number: u64) -> String {
    check_request_path(project, number)
}

/// One run batch's lifecycle, looked up by any id it was called by. An input
/// address: a batch is cited at its numbered `batches/{n}` handle.
pub fn build_project_request_uri(project: &str, id: &str) -> String {
    format!("{}/requests/{id}", build_project_uri(project))
}

pub fn build_project_uri(project: &str) -> String {
    format!("cairn://{}/{}", PROJECT_SCOPE, canonical_project(project))
}

/// The scope prefix an attachment address hangs off: an issue's number, a
/// thread's name, or nothing at all for the project scope.
fn attachment_scope_prefix(project: &str, scope: &AttachmentScopeRef) -> String {
    let base = build_project_uri(project);
    match scope {
        AttachmentScopeRef::Issue(number) => format!("{base}/{number}"),
        AttachmentScopeRef::Thread(home) => build_thread_uri(project, home),
        AttachmentScopeRef::Project => base,
    }
}

/// One attachment address under `segment` (`images` or `attachments`).
fn build_attachment_member_uri(project: &str, segment: &str, reference: &AttachmentRef) -> String {
    match reference {
        AttachmentRef::Scoped { scope, ordinal } => {
            format!(
                "{}/{segment}/{ordinal}",
                attachment_scope_prefix(project, scope)
            )
        }
        // The hash IS the content-store key, so the permalink resolves without a
        // reference row and is only ever spelled at project scope.
        AttachmentRef::Hash(hash) => format!("{}/{segment}/{hash}", build_project_uri(project)),
    }
}

/// The public URI for a stored image, in whichever form addresses it.
///
/// The friendly forms carry their own scope, so they render as themselves
/// everywhere; only the legacy hash form needs a display substitute.
pub fn build_project_image_uri(project: &str, reference: &AttachmentRef) -> String {
    build_attachment_member_uri(project, "images", reference)
}

/// The collection of images minted in one scope. Its members are exactly
/// `‹this›/1..N`, so an agent can construct a member address from the collection
/// and vice versa without a lookup.
pub fn build_project_images_uri(project: &str, scope: &AttachmentScopeRef) -> String {
    format!("{}/images", attachment_scope_prefix(project, scope))
}

/// The general address of one durable attachment, whatever kind it holds.
pub fn build_project_attachment_uri(project: &str, reference: &AttachmentRef) -> String {
    build_attachment_member_uri(project, "attachments", reference)
}

/// Every attachment minted in one scope, images and files in one sequence.
pub fn build_project_attachments_uri(project: &str, scope: &AttachmentScopeRef) -> String {
    format!("{}/attachments", attachment_scope_prefix(project, scope))
}

/// The friendly URI for an image minted inside an issue's world.
pub fn build_issue_image_uri(project: &str, number: i32, ordinal: i32) -> String {
    build_project_image_uri(
        project,
        &AttachmentRef::Scoped {
            scope: AttachmentScopeRef::Issue(number),
            ordinal,
        },
    )
}

/// The friendly URI for an image minted with no issue or thread context.
pub fn build_project_image_ordinal_uri(project: &str, ordinal: i32) -> String {
    build_project_image_uri(
        project,
        &AttachmentRef::Scoped {
            scope: AttachmentScopeRef::Project,
            ordinal,
        },
    )
}

/// The permalink URI for a stored image addressed by its content hash. Only
/// immutable history writes this form; nothing mints it.
pub fn build_project_image_hash_uri(project: &str, hash: &str) -> String {
    build_project_image_uri(project, &AttachmentRef::Hash(hash.to_string()))
}

pub fn build_project_check_results_uri(project: &str, revision: &str) -> String {
    format!("{}/check-results/{}", build_project_uri(project), revision)
}

/// `cairn://p/{project}/vcs/{op}` for one store-served source-control operation
/// (`diff`, `ancestry`, `log`, `blame`).
pub fn build_project_vcs_uri(project: &str, op: &str) -> String {
    format!("{}/vcs/{}", build_project_uri(project), op)
}

pub fn build_project_threads_uri(project: &str) -> String {
    format!("{}/threads", build_project_uri(project))
}

pub fn build_thread_uri(project: &str, home: &ThreadHome) -> String {
    format!("{}/{}", build_project_uri(project), home.path())
}

/// The canonical home URI for a sub-agent task a thread's session spawned.
///
/// A thread addresses its descendants the way an issue node addresses its own:
/// the task hangs beneath its parent as `/task/{segment}`, on the thread address
/// rather than an issue coordinate. This is the form the thread read surface
/// already resolves, by the task's `parent_job_id` and `uri_segment`.
pub fn build_thread_task_uri(project: &str, home: &ThreadHome, task_segment: &str) -> String {
    format!("{}/task/{}", build_thread_uri(project, home), task_segment)
}

/// A top-level thread's child-thread collection: `{thread}/threads`.
pub fn build_thread_children_uri(project: &str, home: &ThreadHome) -> String {
    format!("{}/threads", build_thread_uri(project, home))
}

pub fn build_thread_queue_uri(project: &str, home: &ThreadHome) -> String {
    format!("{}/queue", build_thread_uri(project, home))
}

pub fn build_project_issues_uri(project: &str) -> String {
    format!("{}/issues", build_project_uri(project))
}

/// One project's own slice of the post corpus — where a project-scoped post's
/// rendered scope points.
pub fn build_post_comment_uri(post_id: i64, comment_id: i64) -> String {
    format!("cairn://posts/{post_id}/comments/{comment_id}")
}

pub fn build_project_posts_uri(project: &str) -> String {
    format!("{}/posts", build_project_uri(project))
}

/// A project's tenets collection.
pub fn build_project_tenets_uri(project: &str) -> String {
    format!("{}/tenets", build_project_uri(project))
}

/// One tenet, by number (canonical) or migrated slug (alias).
pub fn build_project_tenet_uri(project: &str, key: &str) -> String {
    format!("{}/{key}", build_project_tenets_uri(project))
}

/// A project's page index: every promoted thread-owned page.
pub fn build_project_camps_uri(project: &str) -> String {
    format!("{}/camps", build_project_uri(project))
}

pub fn build_project_camp_uri(project: &str, slug: &str) -> String {
    format!("{}/{slug}", build_project_camps_uri(project))
}

pub fn build_project_camp_members_uri(project: &str, slug: &str) -> String {
    format!("{}/members", build_project_camp_uri(project, slug))
}

pub fn build_project_camp_posts_uri(project: &str, slug: &str) -> String {
    format!("{}/posts", build_project_camp_uri(project, slug))
}

pub fn build_project_pages_uri(project: &str) -> String {
    format!("{}/pages", build_project_uri(project))
}

/// One project's code map — the data source the workspace map surface lays out.
pub fn build_project_codemap_uri(project: &str) -> String {
    format!("{}/codemap", build_project_uri(project))
}

pub fn build_project_queue_uri(project: &str) -> String {
    format!("{}/queue", build_project_uri(project))
}

pub fn build_project_map_uri(project: &str) -> String {
    format!("{}/map", build_project_uri(project))
}

pub fn build_project_home_uri(project: &str) -> String {
    format!("{}/home", build_project_uri(project))
}

/// A project's merged headlines.
pub fn build_project_headlines_uri(project: &str) -> String {
    format!("{}/headlines", build_project_uri(project))
}

/// A project's standing resource notices.
pub fn build_project_notices_uri(project: &str) -> String {
    format!("{}/notices", build_project_uri(project))
}

pub fn build_issue_uri(project: &str, number: i32) -> String {
    format!("{}/{}", build_project_uri(project), number)
}

pub fn build_project_messages_uri(project: &str) -> String {
    format!("{}/messages", build_project_uri(project))
}

/// One stored message: `cairn://p/{project}/messages/{n}`, by the number it
/// took in the database that holds the project's messages.
pub fn build_message_uri(project: &str, number: u64) -> String {
    message_path(project, number)
}

/// One message to the operator: `cairn://operator/messages/{n}`.
pub fn build_operator_message_uri(number: u64) -> String {
    operator_message_path(number)
}

/// One operator request: `cairn://requests/{n}`.
pub fn build_request_uri(number: u64) -> String {
    request_path(number)
}

pub fn build_issue_messages_uri(project: &str, number: i32) -> String {
    format!("{}/messages", build_issue_uri(project, number))
}

pub(crate) fn build_issue_comments_uri(project: &str, number: i32) -> String {
    format!("{}/comments", build_issue_uri(project, number))
}

pub fn build_issue_comment_uri(project: &str, number: i32, comment_seq: i32) -> String {
    format!(
        "{}/{}",
        build_issue_comments_uri(project, number),
        comment_seq
    )
}

fn build_node_messages_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "messages")
}

fn build_node_progress_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "progress")
}

fn build_task_messages_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "messages")
}

fn build_issue_changed_uri(project: &str, number: i32) -> String {
    format!("{}/changed", build_issue_uri(project, number))
}

pub fn build_issue_preview_uri(project: &str, number: i32) -> String {
    format!("{}/preview", build_issue_uri(project, number))
}

pub fn build_project_previews_uri(project: &str) -> String {
    format!("{}/previews", build_project_uri(project))
}

pub fn build_project_pull_requests_uri(project: &str) -> String {
    format!("{}/pull-requests", build_project_uri(project))
}

pub fn build_project_metrics_uri(project: &str) -> String {
    format!("{}/metrics", build_project_uri(project))
}

pub fn build_project_metric_uri(project: &str, name: &str) -> String {
    format!(
        "{}/{}",
        build_project_metrics_uri(project),
        encode_path_segment(name)
    )
}

pub fn build_issue_executions_uri(project: &str, number: i32) -> String {
    format!("{}/executions", build_issue_uri(project, number))
}

pub fn build_issue_execution_uri(project: &str, number: i32, exec_seq: i32) -> String {
    format!(
        "{}/{}",
        build_issue_executions_uri(project, number),
        exec_seq
    )
}

/// Who owns the node coordinate a URI is being built from.
///
/// An execution node is addressed by `{issue}/{exec_seq}/{segment}`. A thread's
/// session job has neither an issue nor an execution, yet it owns the same
/// job-scoped resource families a node does — todos, tasks, terminals, wakes,
/// artifacts. Those families therefore carry the reserved `(0, 0, thread-name)`
/// coordinate, which [`NodeAddress::new`] is the one place that recognizes and
/// reads as the thread's [`ThreadHome`].
///
/// The sentinel is safe because it is unspellable: every numeric segment of a
/// parsed node URI goes through `parse_positive_i32`, so no URI a caller can
/// write ever produces `(0, 0)`. `thread_coordinate_is_unspellable` pins that.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeAddress<'a> {
    Node {
        number: i32,
        exec_seq: i32,
        node_id: &'a str,
    },
    Thread {
        home: ThreadHome,
    },
}

impl<'a> NodeAddress<'a> {
    /// Read a raw node coordinate as the address it actually names.
    ///
    /// This is the single interpretation of the reserved coordinate. Every node
    /// and task sub-resource URI composes from [`build_node_uri`], which routes
    /// through here, so a thread-owned resource renders at its thread address
    /// rather than leaking `cairn://p/PROJECT/0/0/thread-name/...`.
    pub fn new(number: i32, exec_seq: i32, node_id: &'a str) -> Self {
        if number == 0 && exec_seq == 0 {
            // A malformed coordinate stays an unresolvable home of its own
            // text, never the parent its prefix names.
            return Self::Thread {
                home: ThreadHome::from_session_coordinate(node_id)
                    .unwrap_or_else(|| ThreadHome::top(node_id)),
            };
        }
        Self::Node {
            number,
            exec_seq,
            node_id,
        }
    }

    /// The canonical base URI this address renders as.
    pub fn render(&self, project: &str) -> String {
        match self {
            Self::Node {
                number,
                exec_seq,
                node_id,
            } => format!(
                "{}/{}/{}",
                build_issue_uri(project, *number),
                exec_seq,
                node_id
            ),
            Self::Thread { home } => build_thread_uri(project, home),
        }
    }
}

pub fn build_node_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    NodeAddress::new(number, exec_seq, node_id).render(project)
}

fn build_node_subresource_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    resource: &str,
) -> String {
    format!(
        "{}/{}",
        build_node_uri(project, number, exec_seq, node_id),
        resource
    )
}

fn build_node_segmented_resource_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    resource: &str,
    segment: &str,
) -> String {
    format!(
        "{}/{}",
        build_node_subresource_uri(project, number, exec_seq, node_id, resource),
        segment
    )
}

fn build_task_subresource_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    resource: &str,
) -> String {
    format!(
        "{}/task/{}/{}",
        build_node_uri(project, number, exec_seq, node_id),
        task_name,
        resource
    )
}

/// Canonical base URI for a job, used as its run home (`cairn:~`).
///
/// A top-level node job is `.../{seq}/{segment}`. A sub-agent task job nests
/// under its parent node as `.../{seq}/{parent}/task/{segment}` — matching the
/// shape every task sub-resource builder uses (artifact/chat/todos). Pass the
/// task's own `uri_segment` as `segment` and the parent node's `uri_segment` as
/// `parent_segment`; `None` parent means a top-level node.
pub fn build_job_base_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    segment: &str,
    parent_segment: Option<&str>,
) -> String {
    match parent_segment {
        Some(parent) => format!(
            "{}/task/{}",
            build_node_uri(project, number, exec_seq, parent),
            segment
        ),
        None => build_node_uri(project, number, exec_seq, segment),
    }
}

pub fn build_node_chat_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "chat")
}

/// Build a node transcript TURN URI (`.../{node}/chat/turn/{n}`). `turn_seq` is
/// `turns.sequence` within the node's primary session — the only session the
/// turn coordinate addresses.
pub fn build_node_chat_turn_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    turn_seq: i32,
) -> String {
    format!(
        "{}/turn/{}",
        build_node_chat_uri(project, number, exec_seq, node_id),
        turn_seq
    )
}

pub fn build_node_artifact_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_artifact_uri_named(project, number, exec_seq, node_id, None)
}

/// Build a node artifact URI. `name: Some("plan")` emits `.../{node}/plan`;
/// `None` emits the generic `.../{node}/artifact` alias.
pub fn build_node_artifact_uri_named(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    name: Option<&str>,
) -> String {
    build_node_subresource_uri(
        project,
        number,
        exec_seq,
        node_id,
        name.unwrap_or("artifact"),
    )
}

fn build_node_diff_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "diff")
}

pub fn build_node_preview_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "preview")
}

pub fn build_node_metrics_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "metrics")
}

pub fn build_node_terminal_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    slug: &str,
) -> String {
    build_node_segmented_resource_uri(project, number, exec_seq, node_id, "terminal", slug)
}

fn build_node_repl_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    slug: &str,
) -> String {
    build_node_segmented_resource_uri(project, number, exec_seq, node_id, "repl", slug)
}

pub fn build_task_terminal_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    slug: &str,
) -> String {
    format!(
        "{}/{}",
        build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "terminal"),
        slug
    )
}

pub fn build_task_chat_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "chat")
}

/// Build a task transcript TURN URI (`.../task/{task}/chat/turn/{n}`), the task
/// sibling of [`build_node_chat_turn_uri`].
pub fn build_task_chat_turn_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    turn_seq: i32,
) -> String {
    format!(
        "{}/turn/{}",
        build_task_chat_uri(project, number, exec_seq, node_id, task_name),
        turn_seq
    )
}

pub fn build_task_artifact_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_artifact_uri_named(project, number, exec_seq, node_id, task_name, None)
}

/// Build a task artifact URI. `name: Some("plan")` emits
/// `.../task/{task}/plan`; `None` emits the generic `.../task/{task}/artifact`.
pub fn build_task_artifact_uri_named(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    name: Option<&str>,
) -> String {
    build_task_subresource_uri(
        project,
        number,
        exec_seq,
        node_id,
        task_name,
        name.unwrap_or("artifact"),
    )
}

pub fn build_job_todos_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> String {
    match task_name {
        Some(task_name) => {
            build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "todos")
        }
        None => build_node_subresource_uri(project, number, exec_seq, node_id, "todos"),
    }
}

/// The search of the home a node/task coordinate names; a thread's renders at
/// the thread address.
pub fn build_job_search_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> String {
    match task_name {
        Some(task_name) => {
            build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "search")
        }
        None => build_node_subresource_uri(project, number, exec_seq, node_id, "search"),
    }
}

/// The searches a home's run made. Composes like [`build_job_search_uri`].
pub fn build_node_searches_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> String {
    match task_name {
        Some(task_name) => {
            build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "searches")
        }
        None => build_node_subresource_uri(project, number, exec_seq, node_id, "searches"),
    }
}

/// One kept search's address.
pub fn build_stored_search_uri(id: i64) -> String {
    format!("cairn://searches/{id}")
}

pub fn build_project_search_uri(project: &str) -> String {
    format!("{}/search", build_project_uri(project))
}

/// The feed of the home a node/task coordinate names. Composes through
/// [`build_node_uri`], so a thread's feed renders at the thread address.
pub fn build_home_feed_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> String {
    match task_name {
        Some(task_name) => {
            build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "feed")
        }
        None => build_node_subresource_uri(project, number, exec_seq, node_id, "feed"),
    }
}

/// The tasks collection of the job a node/task coordinate names.
pub fn build_job_tasks_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> String {
    match task_name {
        Some(task_name) => {
            build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "tasks")
        }
        None => build_node_subresource_uri(project, number, exec_seq, node_id, "tasks"),
    }
}

fn build_node_calls_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "calls")
}

pub fn build_node_wakes_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "wakes")
}

pub fn build_node_checks_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "checks")
}

pub fn build_node_check_requests_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "checks/requests")
}

pub fn build_node_batches_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "batches")
}

/// One run batch: `.../batches/{n}`, by the number it took within the node's
/// job when it was called.
pub fn build_node_batch_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    batch: u64,
) -> String {
    build_node_segmented_resource_uri(
        project,
        number,
        exec_seq,
        node_id,
        "batches",
        &batch.to_string(),
    )
}

pub fn build_task_batches_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "batches")
}

/// One run batch: `.../task/{task}/batches/{n}`, by the number it took within
/// the task's job when it was called.
pub fn build_task_batch_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    batch: u64,
) -> String {
    task_batch_path(project, number, exec_seq, node_id, task_name, batch)
}

/// One write outcome: `.../{node}/writes/{write_id}`, by the opaque id the
/// write's answer named (see [`crate::is_valid_write_id`]).
pub fn build_node_write_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    write_id: &str,
) -> String {
    build_node_segmented_resource_uri(project, number, exec_seq, node_id, "writes", write_id)
}

/// One write outcome of a sub-agent task:
/// `.../{node}/task/{task}/writes/{write_id}`.
pub fn build_task_write_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    write_id: &str,
) -> String {
    format!(
        "{}/{write_id}",
        build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "writes")
    )
}

pub fn build_task_checks_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "checks")
}

pub fn build_task_check_requests_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_subresource_uri(
        project,
        number,
        exec_seq,
        node_id,
        task_name,
        "checks/requests",
    )
}

fn build_node_questions_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "questions")
}

pub fn build_node_question_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    segment: &str,
) -> String {
    build_node_segmented_resource_uri(project, number, exec_seq, node_id, "questions", segment)
}

fn build_node_permissions_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "permissions")
}

pub fn build_node_permission_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    segment: &str,
) -> String {
    build_node_segmented_resource_uri(project, number, exec_seq, node_id, "permissions", segment)
}

fn build_task_permissions_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "permissions")
}

pub fn build_task_permission_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    segment: &str,
) -> String {
    format!(
        "{}/{}",
        build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "permissions"),
        segment
    )
}

fn build_task_questions_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
) -> String {
    build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "questions")
}

pub fn build_task_question_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    segment: &str,
) -> String {
    format!(
        "{}/{}",
        build_task_questions_uri(project, number, exec_seq, node_id, task_name),
        segment
    )
}

pub fn build_project_terminal_uri(project: &str, slug: &str) -> String {
    format!("{}/terminal/{}", build_project_uri(project), slug)
}

pub fn build_node_browser_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    slug: &str,
) -> String {
    build_node_segmented_resource_uri(project, number, exec_seq, node_id, "browser", slug)
}

pub fn build_task_browser_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    slug: &str,
) -> String {
    format!(
        "{}/{}",
        build_task_subresource_uri(project, number, exec_seq, node_id, task_name, "browser"),
        slug
    )
}

fn build_project_browser_uri(project: &str, slug: &str) -> String {
    format!("{}/browser/{}", build_project_uri(project), slug)
}

pub fn build_project_browser_network_request_uri(
    project: &str,
    slug: &str,
    request_id: &str,
) -> String {
    format!(
        "{}/network/{}",
        build_project_browser_uri(project, slug),
        request_id
    )
}

pub fn build_node_browser_network_request_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    slug: &str,
    request_id: &str,
) -> String {
    format!(
        "{}/network/{}",
        build_node_browser_uri(project, number, exec_seq, node_id, slug),
        request_id
    )
}

pub fn build_task_browser_network_request_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: &str,
    slug: &str,
    request_id: &str,
) -> String {
    format!(
        "{}/network/{}",
        build_task_browser_uri(project, number, exec_seq, node_id, task_name, slug),
        request_id
    )
}

fn append_path(base: String, path: &[String]) -> String {
    if path.is_empty() {
        base
    } else {
        format!("{}/{}", base, path.join("/"))
    }
}

pub fn build_bug_uri() -> String {
    "cairn://bug".to_string()
}

/// Address the read-only ledger belonging to this install.
pub fn build_rebuilds_uri() -> String {
    "cairn://rebuilds".to_string()
}

pub fn build_rebuild_uri(id: &str) -> String {
    format!("cairn://rebuilds/{id}")
}

pub fn build_reporters_uri() -> String {
    "cairn://reporters".to_string()
}

pub fn build_reporter_uri(name: &str) -> String {
    format!("cairn://reporters/{name}")
}

pub fn build_packs_uri() -> String {
    "cairn://packs".to_string()
}

pub fn build_pack_uri(pack_id: &str) -> String {
    format!("cairn://packs/{pack_id}")
}

/// `cairn://packs/<pack>/<kind>/<name>`: one pack's own version of an item.
pub fn build_pack_item_uri(pack_id: &str, kind: crate::LibraryKind, name: &str) -> String {
    format!("{}/{}/{name}", build_pack_uri(pack_id), kind.dir())
}

pub fn build_skills_uri() -> String {
    "cairn://skills".to_string()
}

pub fn build_skill_uri(skill_id: &str, path: &[String]) -> String {
    append_path(format!("cairn://skills/{}", skill_id), path)
}

pub fn build_project_skills_uri(project: &str) -> String {
    format!("{}/skills", build_project_uri(project))
}

pub fn build_project_references_uri(project: &str) -> String {
    format!("{}/references", build_project_uri(project))
}

pub fn build_project_reference_uri(project: &str, name: &str) -> String {
    format!("{}/references/{}", build_project_uri(project), name)
}

pub fn build_project_skill_uri(project: &str, skill_id: &str, path: &[String]) -> String {
    append_path(
        format!("{}/skills/{}", build_project_uri(project), skill_id),
        path,
    )
}

fn build_labels_uri() -> String {
    "cairn://labels".to_string()
}

pub fn build_label_uri(label_id: &str) -> String {
    format!("cairn://labels/{}", label_id)
}

fn build_node_symbols_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    symbol: Option<&str>,
) -> String {
    let base = build_node_subresource_uri(project, number, exec_seq, node_id, "symbols");
    match symbol {
        Some(symbol) => format!("{base}/{symbol}"),
        None => base,
    }
}

fn build_project_symbols_uri(project: &str, symbol: Option<&str>) -> String {
    let base = format!("{}/symbols", build_project_uri(project));
    match symbol {
        Some(symbol) => format!("{base}/{symbol}"),
        None => base,
    }
}

/// Build a node eras collection URI (`.../{node}/eras`). Public: the resource
/// renderer builds member links from the same coordinate the parser accepts,
/// rather than hand-formatting a duplicate of this string.
pub fn build_node_eras_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "eras")
}

pub fn build_node_era_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    era_seq: i32,
) -> String {
    format!(
        "{}/{}",
        build_node_eras_uri(project, number, exec_seq, node_id),
        era_seq
    )
}

/// The pages a node or thread owns (`.../{node}/pages`, `.../{thread}/pages`).
pub fn build_node_pages_uri(project: &str, number: i32, exec_seq: i32, node_id: &str) -> String {
    build_node_subresource_uri(project, number, exec_seq, node_id, "pages")
}

/// One page's canonical address. On a thread this is
/// `cairn://p/{project}/{thread}/pages/{name}`.
pub fn build_node_page_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    name: &str,
) -> String {
    format!(
        "{}/{name}",
        build_node_pages_uri(project, number, exec_seq, node_id)
    )
}

/// One page's call log.
pub fn build_node_page_log_uri(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    name: &str,
) -> String {
    format!(
        "{}/log",
        build_node_page_uri(project, number, exec_seq, node_id, name)
    )
}

fn build_recipes_uri() -> String {
    "cairn://recipes".to_string()
}

pub fn build_recipe_uri(recipe_id: &str) -> String {
    format!("cairn://recipes/{}", recipe_id)
}

fn build_project_recipes_uri(project: &str) -> String {
    format!("{}/recipes", build_project_uri(project))
}

pub fn build_project_recipe_uri(project: &str, recipe_id: &str) -> String {
    format!("{}/recipes/{}", build_project_uri(project), recipe_id)
}

fn build_workflows_uri() -> String {
    "cairn://workflows".to_string()
}

pub fn build_workflow_uri(workflow_id: &str) -> String {
    format!("cairn://workflows/{}", workflow_id)
}

fn build_project_workflows_uri(project: &str) -> String {
    format!("{}/workflows", build_project_uri(project))
}

pub fn build_project_workflow_uri(project: &str, workflow_id: &str) -> String {
    format!("{}/workflows/{}", build_project_uri(project), workflow_id)
}

pub fn build_project_services_uri(project: &str) -> String {
    format!("{}/services", build_project_uri(project))
}

pub fn build_project_service_uri(project: &str, service: &str) -> String {
    format!("{}/{service}", build_project_services_uri(project))
}

pub fn build_project_service_status_uri(project: &str, service: &str) -> String {
    format!("{}/status", build_project_service_uri(project, service))
}

pub fn build_project_service_log_uri(project: &str, service: &str) -> String {
    format!("{}/log", build_project_service_uri(project, service))
}

/// The project's publish action and publication ledger (`cairn://p/{project}/publish`).
pub fn build_project_publish_uri(project: &str) -> String {
    format!("{}/publish", build_project_uri(project))
}

pub fn build_project_publication_uri(project: &str, id: &str) -> String {
    format!("{}/{id}", build_project_publish_uri(project))
}

pub fn build_project_publication_leg_log_uri(
    project: &str,
    id: &str,
    target: &str,
    leg: &str,
) -> String {
    format!(
        "{}/{target}/{leg}/log",
        build_project_publication_uri(project, id)
    )
}

/// The services a thread owns (`cairn://p/{project}/{thread}/services`).
pub fn build_thread_services_uri(project: &str, home: &ThreadHome) -> String {
    format!("{}/services", build_thread_uri(project, home))
}

/// The metrics a thread owns, a filtered view of the project's collection.
pub fn build_thread_metrics_uri(project: &str, home: &ThreadHome) -> String {
    format!("{}/metrics", build_thread_uri(project, home))
}

fn build_thread_questions_uri(project: &str, home: &ThreadHome) -> String {
    format!("{}/questions", build_thread_uri(project, home))
}

/// One thread-owned service, and the home its runs act under.
pub fn build_thread_service_uri(project: &str, home: &ThreadHome, service: &str) -> String {
    format!("{}/{service}", build_thread_services_uri(project, home))
}

pub fn build_thread_service_status_uri(project: &str, home: &ThreadHome, service: &str) -> String {
    format!(
        "{}/status",
        build_thread_service_uri(project, home, service)
    )
}

pub fn build_thread_service_log_uri(project: &str, home: &ThreadHome, service: &str) -> String {
    format!("{}/log", build_thread_service_uri(project, home, service))
}

pub fn build_routes_uri() -> String {
    "cairn://routes".into()
}
pub fn build_route_uri(id: &str) -> String {
    format!("cairn://routes/{id}")
}
pub fn build_route_history_uri(id: &str) -> String {
    format!("{}/history", build_route_uri(id))
}
pub fn build_route_history_entry_uri(id: &str, seq: i64) -> String {
    format!("{}/{seq}", build_route_history_uri(id))
}
pub fn build_project_routes_uri(project: &str) -> String {
    format!("{}/routes", build_project_uri(project))
}
pub fn build_project_route_uri(project: &str, id: &str) -> String {
    format!("{}/{id}", build_project_routes_uri(project))
}
/// A project's view of the durable fact log.
pub fn build_project_events_uri(project: &str) -> String {
    format!("{}/events", build_project_uri(project))
}
pub fn build_project_event_feedback_uri(project: &str) -> String {
    format!("{}/feedback", build_project_events_uri(project))
}
pub fn build_project_event_uri(project: &str, id: i64) -> String {
    format!("{}/{id}", build_project_events_uri(project))
}
pub fn build_project_event_endpoints_uri(project: &str) -> String {
    format!("{}/endpoints", build_project_events_uri(project))
}
pub fn build_project_event_endpoint_uri(project: &str, name: &str) -> String {
    format!("{}/{name}", build_project_event_endpoints_uri(project))
}
pub fn build_project_event_delivery_uri(project: &str, name: &str, id: i64) -> String {
    format!(
        "{}/deliveries/{id}",
        build_project_event_endpoint_uri(project, name)
    )
}
/// The workspace view of the fact log: every row, including project-less ones.
/// It lives in the routes family because the log is the route system's fact
/// stream; `events` is therefore a reserved route id.
pub fn build_workspace_events_uri() -> String {
    build_route_uri("events")
}
pub fn build_workspace_event_uri(id: i64) -> String {
    format!("{}/{id}", build_workspace_events_uri())
}
pub fn build_project_route_history_uri(project: &str, id: &str) -> String {
    format!("{}/history", build_project_route_uri(project, id))
}
pub fn build_project_route_history_entry_uri(project: &str, id: &str, seq: i64) -> String {
    format!("{}/{seq}", build_project_route_history_uri(project, id))
}

pub fn build_responses_uri() -> String {
    "cairn://responses".to_string()
}
pub fn build_response_uri(response_id: &str) -> String {
    format!("cairn://responses/{response_id}")
}
pub fn build_response_history_uri(response_id: &str) -> String {
    format!("{}/history", build_response_uri(response_id))
}
pub fn build_response_history_entry_uri(response_id: &str, seq: i64) -> String {
    format!("{}/{seq}", build_response_history_uri(response_id))
}
pub fn build_project_responses_uri(project: &str) -> String {
    format!("{}/responses", build_project_uri(project))
}
pub fn build_project_response_uri(project: &str, response_id: &str) -> String {
    format!("{}/{response_id}", build_project_responses_uri(project))
}
pub fn build_project_response_history_uri(project: &str, response_id: &str) -> String {
    format!(
        "{}/history",
        build_project_response_uri(project, response_id)
    )
}
pub fn build_project_response_history_entry_uri(
    project: &str,
    response_id: &str,
    seq: i64,
) -> String {
    format!(
        "{}/{seq}",
        build_project_response_history_uri(project, response_id)
    )
}

fn build_agents_uri() -> String {
    "cairn://agents".to_string()
}

pub fn build_agent_uri(agent_id: &str) -> String {
    format!("cairn://agents/{}", agent_id)
}

fn build_project_agents_uri(project: &str) -> String {
    format!("{}/agents", build_project_uri(project))
}

pub fn build_project_agent_uri(project: &str, agent_id: &str) -> String {
    format!("{}/agents/{}", build_project_uri(project), agent_id)
}

fn build_actions_uri() -> String {
    "cairn://actions".to_string()
}

pub fn build_action_uri(action_id: &str) -> String {
    format!("cairn://actions/{}", action_id)
}

fn build_project_actions_uri(project: &str) -> String {
    format!("{}/actions", build_project_uri(project))
}

pub fn build_project_action_uri(project: &str, action_id: &str) -> String {
    format!("{}/actions/{}", build_project_uri(project), action_id)
}

fn build_settings_uri() -> String {
    "cairn://settings".to_string()
}

fn build_projects_uri() -> String {
    "cairn://projects".to_string()
}

fn build_project_settings_uri(project: &str) -> String {
    format!("{}/settings", build_project_uri(project))
}

impl CairnResource {
    pub fn to_uri(&self) -> String {
        match self {
            Self::Project { project } => build_project_uri(project),
            Self::ProjectIssues { project } => build_project_issues_uri(project),
            Self::Posts => "cairn://posts".to_string(),
            Self::Post { id } => format!("cairn://posts/{id}"),
            Self::PostComment {
                post_id,
                comment_id,
            } => build_post_comment_uri(*post_id, *comment_id),
            Self::ProjectPosts { project } => build_project_posts_uri(project),
            Self::ProjectTenets { project } => build_project_tenets_uri(project),
            Self::ProjectTenet { project, key } => build_project_tenet_uri(project, key),
            Self::ProjectCamps { project } => build_project_camps_uri(project),
            Self::ProjectCamp { project, slug } => build_project_camp_uri(project, slug),
            Self::ProjectCampMembers { project, slug } => {
                build_project_camp_members_uri(project, slug)
            }
            Self::ProjectCampPosts { project, slug } => build_project_camp_posts_uri(project, slug),
            Self::ProjectPages { project } => build_project_pages_uri(project),
            Self::ProjectCodemap { project } => build_project_codemap_uri(project),
            Self::ProjectQueue { project } => build_project_queue_uri(project),
            Self::ProjectMap { project } => build_project_map_uri(project),
            Self::ProjectHome { project } => build_project_home_uri(project),
            Self::ProjectHeadlines { project } => build_project_headlines_uri(project),
            Self::ProjectNotices { project } => build_project_notices_uri(project),
            Self::ProjectCheckResults { project, revision } => {
                build_project_check_results_uri(project, revision)
            }
            Self::ProjectVcsDiff { project } => build_project_vcs_uri(project, "diff"),
            Self::ProjectVcsAncestry { project } => build_project_vcs_uri(project, "ancestry"),
            Self::ProjectVcsLog { project } => build_project_vcs_uri(project, "log"),
            Self::ProjectVcsBlame { project } => build_project_vcs_uri(project, "blame"),
            // A parsed address renders the segment it was given; a minted one
            // goes through the typed builders, which take the number.
            Self::ProjectCheckObservation { project, handle } => {
                check_observation_path(project, handle)
            }
            Self::ProjectCheckRequest { project, id } => check_request_path(project, id),
            Self::ProjectRequest { project, id } => build_project_request_uri(project, id),
            Self::ProjectImages { project, scope } => build_project_images_uri(project, scope),
            Self::ProjectImage { project, reference } => {
                build_project_image_uri(project, reference)
            }
            Self::ProjectAttachments { project, scope } => {
                build_project_attachments_uri(project, scope)
            }
            Self::ProjectAttachment { project, reference } => {
                build_project_attachment_uri(project, reference)
            }
            Self::Issue { project, number } => build_issue_uri(project, *number),
            Self::ProjectThreads { project } => build_project_threads_uri(project),
            Self::Thread {
                project,
                home,
                path,
            } => {
                let mut uri = build_thread_uri(project, home);
                for segment in path {
                    uri.push('/');
                    uri.push_str(segment);
                }
                uri
            }
            Self::ThreadChildren { project, home } => build_thread_children_uri(project, home),
            Self::ThreadQueue { project, home } => build_thread_queue_uri(project, home),
            Self::ThreadDb { project, home } => {
                format!("{}/db", build_thread_uri(project, home))
            }
            Self::ThreadDbSchema { project, home } => {
                format!("{}/db/schema", build_thread_uri(project, home))
            }
            Self::ThreadDbTable {
                project,
                home,
                table,
            } => build_db_table_uri(&format!("{}/db", build_thread_uri(project, home)), table),
            Self::ThreadDbRow {
                project,
                home,
                table,
                pk,
            } => build_db_row_uri(
                &format!("{}/db", build_thread_uri(project, home)),
                table,
                pk,
            ),
            Self::ThreadServices { project, home } => build_thread_services_uri(project, home),
            Self::ThreadMetrics { project, home } => build_thread_metrics_uri(project, home),
            Self::ThreadQuestions { project, home } => build_thread_questions_uri(project, home),
            Self::ThreadQuestion {
                project,
                home,
                segment,
            } => format!("{}/{segment}", build_thread_questions_uri(project, home)),
            Self::ThreadService {
                project,
                home,
                service,
            } => build_thread_service_uri(project, home, service),
            Self::ThreadServiceStatus {
                project,
                home,
                service,
            } => build_thread_service_status_uri(project, home, service),
            Self::ThreadServiceLog {
                project,
                home,
                service,
            } => build_thread_service_log_uri(project, home, service),
            Self::Node {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_uri(project, *number, *exec_seq, node_id),
            Self::NodeChat {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_chat_uri(project, *number, *exec_seq, node_id),
            Self::NodeChatRaw {
                project,
                number,
                exec_seq,
                node_id,
            } => format!(
                "{}/raw",
                build_node_chat_uri(project, *number, *exec_seq, node_id)
            ),
            Self::NodeChatTurn {
                project,
                number,
                exec_seq,
                node_id,
                turn_seq,
            } => build_node_chat_turn_uri(project, *number, *exec_seq, node_id, *turn_seq),
            Self::NodeChatEvent {
                project,
                number,
                exec_seq,
                node_id,
                run_seq,
                event_seq,
            } => format!(
                "{}/{}/{}",
                build_node_chat_uri(project, *number, *exec_seq, node_id),
                run_seq,
                event_seq
            ),
            Self::NodeArtifact {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => {
                build_node_artifact_uri_named(project, *number, *exec_seq, node_id, name.as_deref())
            }
            Self::NodeTerminal {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => build_node_terminal_uri(project, *number, *exec_seq, node_id, slug),
            Self::NodeRepl {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => build_node_repl_uri(project, *number, *exec_seq, node_id, slug),
            Self::TaskTerminal {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
            } => build_task_terminal_uri(project, *number, *exec_seq, node_id, task_name, slug),
            Self::NodeBrowser {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => build_node_browser_uri(project, *number, *exec_seq, node_id, slug),
            Self::NodeBrowserNetworkRequest {
                project,
                number,
                exec_seq,
                node_id,
                slug,
                request_id,
            } => build_node_browser_network_request_uri(
                project, *number, *exec_seq, node_id, slug, request_id,
            ),
            Self::TaskBrowser {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
            } => build_task_browser_uri(project, *number, *exec_seq, node_id, task_name, slug),
            Self::TaskBrowserNetworkRequest {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
                request_id,
            } => build_task_browser_network_request_uri(
                project, *number, *exec_seq, node_id, task_name, slug, request_id,
            ),
            Self::Task {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_job_base_uri(project, *number, *exec_seq, task_name, Some(node_id)),
            Self::TaskChat {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_task_chat_uri(project, *number, *exec_seq, node_id, task_name),
            Self::TaskChatRaw {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => format!(
                "{}/raw",
                build_task_chat_uri(project, *number, *exec_seq, node_id, task_name)
            ),
            Self::TaskChatTurn {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                turn_seq,
            } => {
                build_task_chat_turn_uri(project, *number, *exec_seq, node_id, task_name, *turn_seq)
            }
            Self::TaskChatEvent {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                run_seq,
                event_seq,
            } => format!(
                "{}/{}/{}",
                build_task_chat_uri(project, *number, *exec_seq, node_id, task_name),
                run_seq,
                event_seq
            ),
            Self::TaskArtifact {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                name,
            } => build_task_artifact_uri_named(
                project,
                *number,
                *exec_seq,
                node_id,
                task_name,
                name.as_deref(),
            ),
            Self::JobTodos {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_job_todos_uri(project, *number, *exec_seq, node_id, task_name.as_deref()),
            Self::JobSearch {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_job_search_uri(project, *number, *exec_seq, node_id, task_name.as_deref()),
            Self::NodeSearches {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => {
                build_node_searches_uri(project, *number, *exec_seq, node_id, task_name.as_deref())
            }
            Self::HomeFeed {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_home_feed_uri(project, *number, *exec_seq, node_id, task_name.as_deref()),
            Self::NodeTasks {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_job_tasks_uri(project, *number, *exec_seq, node_id, task_name.as_deref()),
            Self::NodeCalls {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_calls_uri(project, *number, *exec_seq, node_id),
            Self::NodeWakes {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_wakes_uri(project, *number, *exec_seq, node_id),
            Self::NodeChecks {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_checks_uri(project, *number, *exec_seq, node_id),
            Self::NodeCheckRequests {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_check_requests_uri(project, *number, *exec_seq, node_id),
            Self::NodeBatches {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_batches_uri(project, *number, *exec_seq, node_id),
            Self::NodeBatch {
                project,
                number,
                exec_seq,
                node_id,
                request_id,
            } => build_node_segmented_resource_uri(
                project, *number, *exec_seq, node_id, "batches", request_id,
            ),
            Self::TaskBatches {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_task_batches_uri(project, *number, *exec_seq, node_id, task_name),
            Self::TaskBatch {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                request_id,
            } => task_batch_path(project, *number, *exec_seq, node_id, task_name, request_id),
            Self::NodeWrite {
                project,
                number,
                exec_seq,
                node_id,
                write_id,
            } => build_node_write_uri(project, *number, *exec_seq, node_id, write_id),
            Self::TaskWrite {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                write_id,
            } => build_task_write_uri(project, *number, *exec_seq, node_id, task_name, write_id),
            Self::TaskChecks {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_task_checks_uri(project, *number, *exec_seq, node_id, task_name),
            Self::TaskCheckRequests {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_task_check_requests_uri(project, *number, *exec_seq, node_id, task_name),
            Self::NodeQuestions {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_questions_uri(project, *number, *exec_seq, node_id),
            Self::NodeQuestion {
                project,
                number,
                exec_seq,
                node_id,
                segment,
            } => build_node_question_uri(project, *number, *exec_seq, node_id, segment),
            Self::NodePermissions {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_permissions_uri(project, *number, *exec_seq, node_id),
            Self::NodePermission {
                project,
                number,
                exec_seq,
                node_id,
                segment,
            } => build_node_permission_uri(project, *number, *exec_seq, node_id, segment),
            Self::TaskPermissions {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_task_permissions_uri(project, *number, *exec_seq, node_id, task_name),
            Self::TaskPermission {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                segment,
            } => {
                build_task_permission_uri(project, *number, *exec_seq, node_id, task_name, segment)
            }
            Self::TaskQuestions {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_task_questions_uri(project, *number, *exec_seq, node_id, task_name),
            Self::TaskQuestion {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                segment,
            } => build_task_question_uri(project, *number, *exec_seq, node_id, task_name, segment),
            Self::NodeMessages {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_messages_uri(project, *number, *exec_seq, node_id),
            Self::NodeProgress {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_progress_uri(project, *number, *exec_seq, node_id),
            Self::TaskMessages {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => build_task_messages_uri(project, *number, *exec_seq, node_id, task_name),
            Self::ProjectMessages { project } => build_project_messages_uri(project),
            Self::ProjectMessage { project, id } => message_path(project, id),
            Self::IssueMessages { project, number } => build_issue_messages_uri(project, *number),
            Self::Changed { project, number } => build_issue_changed_uri(project, *number),
            Self::IssueExecutions { project, number } => {
                build_issue_executions_uri(project, *number)
            }
            Self::IssueComments { project, number } => build_issue_comments_uri(project, *number),
            Self::IssueComment {
                project,
                number,
                comment_seq,
            } => build_issue_comment_uri(project, *number, *comment_seq),
            Self::IssueExecution {
                project,
                number,
                exec_seq,
            } => build_issue_execution_uri(project, *number, *exec_seq),
            Self::NodeDiff {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_diff_uri(project, *number, *exec_seq, node_id),
            Self::NodeRebase {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_subresource_uri(project, *number, *exec_seq, node_id, "rebase"),
            Self::NodePreview {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_preview_uri(project, *number, *exec_seq, node_id),
            Self::IssuePreview { project, number } => build_issue_preview_uri(project, *number),
            Self::ProjectPreviews { project } => build_project_previews_uri(project),
            Self::ProjectPullRequests { project } => build_project_pull_requests_uri(project),
            Self::ProjectMetrics { project } => build_project_metrics_uri(project),
            Self::ProjectMetric { project, name } => build_project_metric_uri(project, name),
            Self::NodeMetrics {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_metrics_uri(project, *number, *exec_seq, node_id),
            Self::ExecutionOutput { owner } => owner.uri(),
            Self::ProjectTerminal { project, slug } => build_project_terminal_uri(project, slug),
            Self::ProjectBrowser { project, slug } => build_project_browser_uri(project, slug),
            Self::ProjectBrowserNetworkRequest {
                project,
                slug,
                request_id,
            } => build_project_browser_network_request_uri(project, slug, request_id),
            Self::NodeSymbols {
                project,
                number,
                exec_seq,
                node_id,
                symbol,
            } => build_node_symbols_uri(project, *number, *exec_seq, node_id, symbol.as_deref()),
            Self::ProjectSymbols { project, symbol } => {
                build_project_symbols_uri(project, symbol.as_deref())
            }
            Self::Db => "cairn://db".to_string(),
            Self::DbTable { table } => build_db_table_uri("cairn://db", table),
            Self::DbRow { table, pk } => build_db_row_uri("cairn://db", table, pk),
            Self::Dev => "cairn://dev".to_string(),
            Self::DevDb => "cairn://dev/db".to_string(),
            Self::DevPid => "cairn://dev/pid".to_string(),
            Self::DevLaunchTicket => "cairn://dev/launch-ticket".to_string(),
            Self::Logs => "cairn://logs".to_string(),
            Self::Channels => "cairn://channels".to_string(),
            Self::ChannelsProvider { provider } => format!("cairn://channels/{provider}"),
            Self::ChannelsConversation { provider, path } => {
                let mut uri = format!("cairn://channels/{provider}");
                for segment in path {
                    uri.push('/');
                    uri.push_str(&encode_path_segment(segment));
                }
                uri
            }
            Self::ProjectEventFeedback { project } => build_project_event_feedback_uri(project),
            Self::Operator => "cairn://operator".to_string(),
            Self::OperatorMessage { id } => operator_message_path(id),
            Self::Executors => "cairn://executors".to_string(),
            Self::Requests => "cairn://requests".to_string(),
            Self::Request { id } => request_path(id),
            Self::Grants => "cairn://grants".to_string(),
            Self::Grant { id } => format!("cairn://grants/{id}"),
            Self::Models => "cairn://models".to_string(),
            Self::ModelsCatalog => "cairn://models/catalog".to_string(),
            Self::ModelsDecide => "cairn://models/decide".to_string(),
            Self::ModelsEmbed => "cairn://models/embed".to_string(),
            Self::ModelsComplete => "cairn://models/complete".to_string(),
            Self::ModelsImage => "cairn://models/image".to_string(),
            Self::ModelsSpeak => "cairn://models/speak".to_string(),
            Self::ModelsAccounts => "cairn://models/accounts".to_string(),
            Self::ModelsAccount { id } => format!("cairn://models/accounts/{id}"),
            Self::ModelsUsage => "cairn://models/usage".to_string(),
            Self::ModelsSpend => "cairn://models/spend".to_string(),
            Self::ModelsLadder => "cairn://models/ladder".to_string(),
            Self::ModelsSelection => "cairn://models/selection".to_string(),
            Self::ModelsEmbeddings => "cairn://models/embeddings".to_string(),
            Self::ModelsSessions => "cairn://models/sessions".to_string(),
            Self::ModelsSession { id } => format!("cairn://models/sessions/{id}"),
            Self::ModelsClients => "cairn://models/clients".to_string(),
            Self::ModelsClient { id } => format!("cairn://models/clients/{id}"),
            Self::ModelsClientMessages { id } => format!("cairn://models/clients/{id}/messages"),
            Self::Inference => "cairn://inference".to_string(),
            Self::InferenceProfiles => "cairn://inference/profiles".to_string(),
            Self::InferenceDeployments => "cairn://inference/deployments".to_string(),
            Self::InferenceDeployment { id } => format!("cairn://inference/deployments/{id}"),
            Self::InferencePools => "cairn://inference/pools".to_string(),
            Self::InferenceRequests => "cairn://inference/requests".to_string(),
            Self::InferenceModels => "cairn://inference/models".to_string(),
            Self::InferenceModel { name } => format!("cairn://inference/models/{name}"),
            Self::InferenceProfile { id } => format!("cairn://inference/profiles/{id}"),
            Self::InferenceVerifications => "cairn://inference/verifications".to_string(),
            Self::InferenceVerification { id } => format!("cairn://inference/verifications/{id}"),
            Self::InferenceModelFiles { name } => format!("cairn://inference/models/{name}/files"),
            Self::InferencePoolHardware { pool } => {
                format!("cairn://inference/pools/{pool}/hardware")
            }
            Self::InferenceFit => "cairn://inference/fit".to_string(),
            Self::InferenceTemplates => "cairn://inference/templates".to_string(),
            Self::InferenceTemplate { id } => format!("cairn://inference/templates/{id}"),
            Self::InferenceGenerations => "cairn://inference/generations".to_string(),
            Self::InferenceGeneration { id } => format!("cairn://inference/generations/{id}"),
            Self::InferenceRuns => "cairn://inference/runs".to_string(),
            Self::InferenceRun { id } => format!("cairn://inference/runs/{id}"),
            Self::Executor { name } => format!("cairn://executors/{name}"),
            Self::ExecutorLease { name } => format!("cairn://executors/{name}/lease"),
            Self::Bug => "cairn://bug".to_string(),
            Self::Rebuilds => build_rebuilds_uri(),
            Self::Rebuild { id } => build_rebuild_uri(id),
            Self::Reporters => build_reporters_uri(),
            Self::Reporter { name } => build_reporter_uri(name),
            Self::Help => "cairn://help".to_string(),
            Self::SearchWeb => "cairn://search/web".to_string(),
            Self::ProjectSearch { project } => build_project_search_uri(project),
            Self::WorkspaceSearch => "cairn://search".to_string(),
            Self::StoredSearch { id } => build_stored_search_uri(*id),
            Self::Searches => "cairn://searches".to_string(),
            Self::Mcp { server, resource } => {
                let mut s = "cairn://mcp".to_string();
                if let Some(server) = server {
                    s.push('/');
                    s.push_str(server);
                    if let Some(resource) = resource {
                        s.push('/');
                        s.push_str(resource);
                    }
                }
                s
            }
            Self::Packs => build_packs_uri(),
            Self::Pack { pack_id } => build_pack_uri(pack_id),
            Self::PackItem {
                pack_id,
                item_kind,
                name,
            } => build_pack_item_uri(pack_id, *item_kind, name),
            Self::Skills => build_skills_uri(),
            Self::Skill { skill_id, path } => build_skill_uri(skill_id, path),
            Self::ProjectSkills { project } => build_project_skills_uri(project),
            Self::ProjectSkill {
                project,
                skill_id,
                path,
            } => build_project_skill_uri(project, skill_id, path),
            Self::ProjectReferences { project } => build_project_references_uri(project),
            Self::ProjectReference { project, name } => build_project_reference_uri(project, name),
            Self::Labels => build_labels_uri(),
            Self::Label { label_id } => build_label_uri(label_id),
            Self::NodeEras {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_eras_uri(project, *number, *exec_seq, node_id),
            Self::NodeEra {
                project,
                number,
                exec_seq,
                node_id,
                era_seq,
            } => build_node_era_uri(project, *number, *exec_seq, node_id, *era_seq),
            Self::NodePages {
                project,
                number,
                exec_seq,
                node_id,
            } => build_node_pages_uri(project, *number, *exec_seq, node_id),
            Self::NodePage {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => build_node_page_uri(project, *number, *exec_seq, node_id, name),
            Self::NodePageLog {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => build_node_page_log_uri(project, *number, *exec_seq, node_id, name),
            Self::Recipes => build_recipes_uri(),
            Self::Recipe { recipe_id } => build_recipe_uri(recipe_id),
            Self::ProjectRecipes { project } => build_project_recipes_uri(project),
            Self::ProjectRecipe { project, recipe_id } => {
                build_project_recipe_uri(project, recipe_id)
            }
            Self::Workflows => build_workflows_uri(),
            Self::Workflow { workflow_id } => build_workflow_uri(workflow_id),
            Self::ProjectWorkflows { project } => build_project_workflows_uri(project),
            Self::ProjectWorkflow {
                project,
                workflow_id,
            } => build_project_workflow_uri(project, workflow_id),
            Self::ProjectServices { project } => build_project_services_uri(project),
            Self::ProjectService { project, service } => {
                build_project_service_uri(project, service)
            }
            Self::ProjectServiceStatus { project, service } => {
                build_project_service_status_uri(project, service)
            }
            Self::ProjectServiceLog { project, service } => {
                build_project_service_log_uri(project, service)
            }
            Self::ProjectPublish { project } => build_project_publish_uri(project),
            Self::ProjectPublication { project, id } => build_project_publication_uri(project, id),
            Self::ProjectPublicationLegLog {
                project,
                id,
                target,
                leg,
            } => build_project_publication_leg_log_uri(project, id, target, leg),
            Self::Routes => build_routes_uri(),
            Self::Route { route_id } => build_route_uri(route_id),
            Self::RouteHistory { route_id } => build_route_history_uri(route_id),
            Self::RouteHistoryEntry { route_id, seq } => {
                build_route_history_entry_uri(route_id, *seq)
            }
            Self::ProjectRoutes { project } => build_project_routes_uri(project),
            Self::ProjectRoute { project, route_id } => build_project_route_uri(project, route_id),
            Self::ProjectRouteHistory { project, route_id } => {
                build_project_route_history_uri(project, route_id)
            }
            Self::ProjectRouteHistoryEntry {
                project,
                route_id,
                seq,
            } => build_project_route_history_entry_uri(project, route_id, *seq),
            Self::ProjectEvents { project } => build_project_events_uri(project),
            Self::ProjectEvent { project, id } => build_project_event_uri(project, *id),
            Self::ProjectEventEndpoints { project } => build_project_event_endpoints_uri(project),
            Self::ProjectEventEndpoint { project, name } => {
                build_project_event_endpoint_uri(project, name)
            }
            Self::ProjectEventDelivery { project, name, id } => {
                build_project_event_delivery_uri(project, name, *id)
            }
            Self::WorkspaceEvents => build_workspace_events_uri(),
            Self::WorkspaceEvent { id } => build_workspace_event_uri(*id),
            Self::Responses => build_responses_uri(),
            Self::Response { response_id } => build_response_uri(response_id),
            Self::ResponseHistory { response_id } => build_response_history_uri(response_id),
            Self::ResponseHistoryEntry { response_id, seq } => {
                build_response_history_entry_uri(response_id, *seq)
            }
            Self::ProjectResponses { project } => build_project_responses_uri(project),
            Self::ProjectResponse {
                project,
                response_id,
            } => build_project_response_uri(project, response_id),
            Self::ProjectResponseHistory {
                project,
                response_id,
            } => build_project_response_history_uri(project, response_id),
            Self::ProjectResponseHistoryEntry {
                project,
                response_id,
                seq,
            } => build_project_response_history_entry_uri(project, response_id, *seq),
            Self::Agents => build_agents_uri(),
            Self::Agent { agent_id } => build_agent_uri(agent_id),
            Self::ProjectAgents { project } => build_project_agents_uri(project),
            Self::ProjectAgent { project, agent_id } => build_project_agent_uri(project, agent_id),
            Self::Actions => build_actions_uri(),
            Self::Action { action_id } => build_action_uri(action_id),
            Self::ProjectActions { project } => build_project_actions_uri(project),
            Self::ProjectAction { project, action_id } => {
                build_project_action_uri(project, action_id)
            }
            Self::Settings => build_settings_uri(),
            Self::Projects => build_projects_uri(),
            Self::ProjectSettings { project } => build_project_settings_uri(project),
        }
    }
}

/// Build a transcript event under a job home, using the same grammar as readers.
pub fn build_transcript_event_uri(home: &str, run_seq: i32, event_seq: i32) -> Option<String> {
    let home = crate::delegate_thread_descendant(crate::parse_uri(home)?).ok()?;
    match &home {
        CairnResource::Node { .. } | CairnResource::Task { .. } => {}
        CairnResource::Thread { path, .. } if path.is_empty() => {}
        _ => return None,
    }
    crate::parse_transcript_event_uri(&format!("{}/chat/{run_seq}/{event_seq}", home.to_uri()))
        .map(|event| event.to_uri())
}
