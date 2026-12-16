//! The URI data model: scheme constants, the `CairnResource` enum, and the
//! data-free `kind()` discriminant.

use crate::ResourceKind;

pub(crate) const PROJECT_SCOPE: &str = "p";

/// Default browser slug when a browser URI omits an explicit `/SLUG` (e.g. the
/// agent's `cairn:~/browser`). Keeps the shared browser a single canonical
/// session; explicit slugs address additional browsers.
pub const DEFAULT_BROWSER_SLUG: &str = "default";

/// Reserved trailing segments under a node (or task) that name a specific
/// resource rather than an artifact type. A trailing segment NOT in this set is
/// interpreted as a type-named artifact (`.../{node}/plan`). This is the single
/// source of truth shared by the URI parser and cairn-cmd's `cairn:~/<name>`
/// resolution so e.g. `cairn:~/chat` can never be misread as an artifact write.
pub const RESERVED_NODE_SEGMENTS: &[&str] = &[
    "attachments",
    "chat",
    "artifact",
    "changed",
    "diff",
    "todos",
    "eras",
    "feed",
    "tasks",
    // Parsed by its own node arm; unlisted, `…/task/{name}/calls` read as an
    // artifact type-name instead of being answered as a collection.
    "calls",
    "wakes",
    "checks",
    "batches",
    "writes",
    "questions",
    "question",
    // A sub-resource the parser handles with its own arms, ordered ahead of the
    // artifact catch-all — so parsing was correct without it, and its absence
    // here was invisible until a second reader consulted this list as the whole
    // keyword set and let `permissions` through as an artifact type-name.
    "permissions",
    "terminal",
    "repl",
    "browser",
    "task",
    "messages",
    "progress",
    "annotations",
    "symbols",
    "search",
    "searches",
    "rebase",
    "preview",
    "db",
    "metrics",
    // Retired surfaces (tenet 1313): reserved so an address under them is
    // refused with the service shape that replaced them, never read as an
    // artifact type-name.
    "procedures",
    "automations",
    "pages",
    "services",
];

/// True when `segment` is a reserved node/task sub-resource keyword (see
/// [`RESERVED_NODE_SEGMENTS`]) and therefore not a valid artifact type-name.
pub fn is_reserved_node_segment(segment: &str) -> bool {
    RESERVED_NODE_SEGMENTS.contains(&segment)
}

/// Whether `id` may name one write outcome (`.../writes/{id}`): a single
/// opaque segment of 1 to 128 characters from `[A-Za-z0-9_-]`, the alphabet
/// of a minted UUID and of a provider tool-use id (`toolu_01AbC`, `call_abc`).
/// The id is never parsed for structure.
pub fn is_valid_write_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

/// What joins the generations of a task path.
///
/// A sub-agent task may delegate a task of its own, and that grandchild is
/// addressed beneath its parent exactly as any task is beneath its owner:
/// `…/{node}/task/{child}/task/{grandchild}`. A task's segment is unique only
/// among its siblings, so a nested task cannot be addressed flat under the
/// node. Every task-scoped variant therefore carries the whole chain in its
/// `task_name` as a TASK PATH — `child/task/grandchild` — so each builder that
/// renders `…/task/{task_name}` emits the nested address with no case of its
/// own, and the parser folds the chain back into one value. A direct child's
/// task path is just its segment.
pub const TASK_PATH_SEPARATOR: &str = "/task/";

/// The generations of a task path, outermost first: `a/task/b` yields `a`, `b`.
pub fn task_path_segments(task_path: &str) -> impl Iterator<Item = &str> {
    task_path.split(TASK_PATH_SEPARATOR)
}

/// The task path of `child` delegated by the task at `parent`.
pub fn join_task_path(parent: &str, child: &str) -> String {
    format!("{parent}{TASK_PATH_SEPARATOR}{child}")
}

/// Fold a nested task chain into one task path.
///
/// `segments[first]` is the first generation's segment, just after a `task`
/// keyword. While the next two segments are `task, <name>`, the chain goes one
/// generation deeper. Returns the folded path and the index of the first
/// segment after it, or `None` when there is no second generation (a direct
/// child needs no folding). A trailing lone `task` is not a generation: it is
/// left for the caller's grammar to refuse.
pub(crate) fn fold_task_path(segments: &[&str], first: usize) -> Option<(String, usize)> {
    let mut last = first;
    while last + 2 < segments.len() && segments[last + 1] == "task" {
        last += 2;
    }
    (last > first).then(|| (segments[first..=last].join("/"), last + 1))
}

/// One question's coordinates, from a `NodeQuestion`, a `TaskQuestion` or a
/// `ThreadQuestion` (see [`CairnResource::as_question`]). `task_name` is `Some`
/// when a sub-agent task beneath `node_id` asked it. A thread's question has
/// no stored node id to borrow: its `node_id` is the session coordinate,
/// computed from the thread's home.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuestionAddress<'a> {
    pub project: &'a str,
    pub number: i32,
    pub exec_seq: i32,
    pub node_id: std::borrow::Cow<'a, str>,
    pub task_name: Option<&'a str>,
    pub segment: &'a str,
}

/// How a stored image is addressed.
///
/// The sha256 that keys the blob in the content store is the image's *storage
/// identity*: it is what makes dedup and integrity verification work, and it
/// stays. It is not the image's public address. A content hash in front of a
/// reader says nothing about where the image came from, so a public URI instead
/// names a short ordinal scoped to where the image entered the system, and a
/// reference row maps that ordinal to the blob.
///
/// [`AttachmentRef::Scoped`] is the friendly form; every new mint produces one.
/// [`AttachmentRef::Hash`] is the original form, burned into transcripts and
/// message bodies that cannot be rewritten. It resolves forever as a permalink
/// and is never minted again.
///
/// One vocabulary serves both address families. `images/{n}` and
/// `attachments/{n}` are two spellings of one row: the first resolves only a row
/// whose stored kind is an image, the second resolves any of them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum AttachmentRef {
    /// `cairn://p/{PROJECT}/‹scope›/{images|attachments}/{ordinal}` — the
    /// friendly form, an ordinal inside the scope the object entered through.
    Scoped {
        scope: AttachmentScopeRef,
        ordinal: i32,
    },
    /// `cairn://p/{PROJECT}/{images|attachments}/{sha256}` — immutable history
    /// only. The hash IS the content-store key, so this resolves with no
    /// reference row and therefore carries no scope.
    Hash(String),
}

/// Where an attachment's ordinal namespace lives: the conversation it entered
/// through.
///
/// An issue and a thread each have durable identity and their own dense ordinal
/// sequence. `Project` is the residual case — a chat that belongs to neither, or a paste into an issue that
/// does not exist yet.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum AttachmentScopeRef {
    Issue(i32),
    /// The thread's stable name, which is what its URI carries; the record
    /// stores the thread id behind it.
    Thread(ThreadHome),
    Project,
}

/// Where a thread lives in the address space: the home its URI, its
/// attachments, and every resource it owns hang beneath.
///
/// A home is a top-level thread (`cairn://p/P/{name}`) or a child thread one
/// level beneath one (`cairn://p/P/{name}/{child}`, tenet 1510). It is carried
/// as this typed value, never as a slash-joined string, so every constructor of
/// a thread-scoped address states which thread it means.
///
/// There is deliberately no accessor that returns one bare name for every
/// home: a lookup keyed by a single name silently drops the child. A caller
/// reads both parts ([`Self::parts`]), asks for a top-level name it is
/// prepared to have refused ([`Self::top_level`]), or resolves the home to the
/// thread's id through the one typed resolver on the storage side.
///
/// With the `serde` feature a home is `{"name": <top-level segment>, "child":
/// <child segment> | null}`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ThreadHome {
    /// The top-level thread: the thread itself, or a child's parent.
    name: String,
    /// The child thread beneath `name`, when the home is a child's.
    child: Option<String>,
}

/// What joins a child home's two names in its session coordinate (see
/// [`ThreadHome::session_coordinate`]). Two facts make the joined form
/// unreachable from an address: `validate_thread_name` refuses `:` in either
/// name, and the `(0, 0)` coordinate it rides in comes from no parse, because
/// every issue and execution segment of a node URI goes through
/// `parse_positive_i32`.
const SESSION_COORDINATE_JOIN: char = ':';

impl ThreadHome {
    /// The home of the top-level thread `name`.
    ///
    /// `name` is a thread's stored or parsed name and is not validated again
    /// here: the parser admits a segment only through
    /// [`crate::thread_name::validate_thread_name`], and thread creation
    /// refuses a name that fails it.
    pub fn top(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            child: None,
        }
    }

    /// The home of child thread `child` beneath top-level thread `parent`,
    /// from a stored pair. Like [`Self::top`] it trusts names the store
    /// admitted; [`Self::parse_child`] is the validating form.
    pub fn nested(parent: impl Into<String>, child: impl Into<String>) -> Self {
        Self {
            name: parent.into(),
            child: Some(child.into()),
        }
    }

    /// The home of child `child` beneath `parent`, refusing a child name a
    /// thread could not take or that collides with a thread sub-address
    /// ([`crate::thread_name::validate_child_thread_name`]).
    pub fn parse_child(parent: &str, child: &str) -> Result<Self, String> {
        crate::thread_name::validate_thread_name(parent)?;
        crate::thread_name::validate_child_thread_name(child)?;
        Ok(Self::nested(parent, child))
    }

    /// The top-level segment and the child segment, in address order. Both
    /// parts, so a caller that keys anything on them has to say what it does
    /// with a child.
    pub fn parts(&self) -> (&str, Option<&str>) {
        (&self.name, self.child.as_deref())
    }

    /// The name of a top-level home, or `None` for a child's. For owners that
    /// exist only at top level, which refuse a child by construction.
    pub fn top_level(&self) -> Option<&str> {
        self.child.is_none().then_some(self.name.as_str())
    }

    /// The child segment, when the home is a child's.
    pub fn child(&self) -> Option<&str> {
        self.child.as_deref()
    }

    /// Whether this is a child thread's home.
    pub fn is_child(&self) -> bool {
        self.child.is_some()
    }

    /// The parent's home, when this is a child's.
    pub fn parent_home(&self) -> Option<ThreadHome> {
        self.child.as_ref().map(|_| Self::top(self.name.clone()))
    }

    /// The thread's own name: a top-level thread's name, or a child's leaf.
    /// Display only: it does not identify a child, whose leaf is unique only
    /// beneath its parent.
    pub fn own_name(&self) -> &str {
        self.child.as_deref().unwrap_or(&self.name)
    }

    /// The home's path beneath its project, as an address spells it and as a
    /// label names it: `name` or `parent/child`. The one place a home renders.
    pub fn path(&self) -> String {
        match &self.child {
            Some(child) => format!("{}/{child}", self.name),
            None => self.name.clone(),
        }
    }

    /// The `node_id` of this home's reserved `(0, 0, node_id)` session
    /// coordinate (see [`crate::NodeAddress`]). A top-level home's is its
    /// name, as it always was; a child's joins parent and child with
    /// [`SESSION_COORDINATE_JOIN`]. Only [`Self::from_session_coordinate`]
    /// reads it back. It is never rendered, labelled, routed or persisted.
    pub fn session_coordinate(&self) -> String {
        match &self.child {
            Some(child) => format!("{}{SESSION_COORDINATE_JOIN}{child}", self.name),
            None => self.name.clone(),
        }
    }

    /// The home a `(0, 0, node_id)` session coordinate names. A coordinate
    /// without the join is a top-level home, unvalidated as
    /// [`Self::top`] is. One with it is a child's only when there is exactly
    /// one join and both halves pass validation; anything else is `None`,
    /// never quietly the parent.
    pub(crate) fn from_session_coordinate(node_id: &str) -> Option<Self> {
        let Some((parent, child)) = node_id.split_once(SESSION_COORDINATE_JOIN) else {
            return Some(Self::top(node_id));
        };
        Self::parse_child(parent, child).ok()
    }
}

/// The typed owner of one retained execution output. Batch item numbers refer
/// to the original command list, including commands that do not start a process.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(tag = "kind", rename_all = "kebab-case")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum OutputOwner {
    ProjectTerminal {
        project: String,
        slug: String,
    },
    NodeTerminal {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        slug: String,
    },
    TaskTerminal {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        slug: String,
    },
    NodeBatchItem {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        request_id: String,
        // The TypeScript schema emits a number; the Rust URI parser checks the u32 range.
        #[cfg_attr(feature = "schema", schemars(with = "i64"))]
        item: u32,
    },
    TaskBatchItem {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        request_id: String,
        // The TypeScript schema emits a number; the Rust URI parser checks the u32 range.
        #[cfg_attr(feature = "schema", schemars(with = "i64"))]
        item: u32,
    },
}

impl OutputOwner {
    pub fn for_terminal(terminal: &CairnResource) -> Option<Self> {
        match terminal {
            CairnResource::ProjectTerminal { project, slug } => Some(Self::ProjectTerminal {
                project: project.clone(),
                slug: slug.clone(),
            }),
            CairnResource::NodeTerminal {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => Some(Self::NodeTerminal {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                slug: slug.clone(),
            }),
            CairnResource::TaskTerminal {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
            } => Some(Self::TaskTerminal {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                task_name: task_name.clone(),
                slug: slug.clone(),
            }),
            _ => None,
        }
    }

    pub fn for_batch_item(
        owner_home: &CairnResource,
        request_id: String,
        item: u32,
    ) -> Option<Self> {
        match owner_home {
            CairnResource::Node {
                project,
                number,
                exec_seq,
                node_id,
            } => Some(Self::NodeBatchItem {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                request_id,
                item,
            }),
            CairnResource::Task {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            } => Some(Self::TaskBatchItem {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                task_name: task_name.clone(),
                request_id,
                item,
            }),
            CairnResource::Thread {
                project,
                home,
                path,
            } if path.is_empty() => Some(Self::NodeBatchItem {
                project: project.clone(),
                number: 0,
                exec_seq: 0,
                node_id: home.session_coordinate(),
                request_id,
                item,
            }),
            CairnResource::Thread { .. } => Self::for_batch_item(
                &crate::delegate_thread_descendant(owner_home.clone())
                    .ok()
                    .filter(|resource| match resource {
                        CairnResource::Task { .. } => true,
                        CairnResource::Thread { path, .. } => path.is_empty(),
                        _ => false,
                    })?,
                request_id,
                item,
            ),
            _ => None,
        }
    }

    pub(crate) fn parent(&self) -> CairnResource {
        match self {
            Self::ProjectTerminal { project, slug } => CairnResource::ProjectTerminal {
                project: project.clone(),
                slug: slug.clone(),
            },
            Self::NodeTerminal {
                project,
                number,
                exec_seq,
                node_id,
                slug,
            } => CairnResource::NodeTerminal {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                slug: slug.clone(),
            },
            Self::TaskTerminal {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                slug,
            } => CairnResource::TaskTerminal {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                task_name: task_name.clone(),
                slug: slug.clone(),
            },
            Self::NodeBatchItem {
                project,
                number,
                exec_seq,
                node_id,
                request_id,
                ..
            } => CairnResource::NodeBatch {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                request_id: request_id.clone(),
            },
            Self::TaskBatchItem {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                request_id,
                ..
            } => CairnResource::TaskBatch {
                project: project.clone(),
                number: *number,
                exec_seq: *exec_seq,
                node_id: node_id.clone(),
                task_name: task_name.clone(),
                request_id: request_id.clone(),
            },
        }
    }

    pub(crate) fn item(&self) -> Option<u32> {
        match self {
            Self::NodeBatchItem { item, .. } | Self::TaskBatchItem { item, .. } => Some(*item),
            _ => None,
        }
    }
}

/// With the `serde` feature, a resource is the object
/// `{"kind": <ResourceKind slug>, ...fields}`: serde's kebab-case of a variant
/// name is exactly [`crate::ResourceKind::slug`], which `cairn-uri-wasm` pins.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(tag = "kind", rename_all = "kebab-case")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum CairnResource {
    ExecutionOutput {
        owner: OutputOwner,
    },
    Project {
        project: String,
    },
    ProjectCheckObservation {
        project: String,
        handle: String,
    },
    /// One durable check request (`check_requests`), by its id.
    ProjectCheckRequest {
        project: String,
        id: String,
    },
    /// One request's lifecycle, by any id it was called by: a run-batch
    /// request id, tool call id, run id, wait id, placement entry or attempt
    /// id, or check request id.
    ProjectRequest {
        project: String,
        id: String,
    },
    ProjectIssues {
        project: String,
    },
    Posts,
    Post {
        id: i64,
    },
    /// One comment on a post. A citation of the comment, never a wake
    /// destination.
    PostComment {
        post_id: i64,
        comment_id: i64,
    },
    ProjectPosts {
        project: String,
    },
    /// A project's tenets: the questions its threads put to the operator and
    /// the verdicts given.
    ProjectTenets {
        project: String,
    },
    /// One tenet, addressed by its number or, for a tenet migrated from a
    /// thread's rulings, by its slug. A slug is an alias: the tenet's
    /// canonical address is its number.
    ProjectTenet {
        project: String,
        key: String,
    },
    /// A project's camps: base camp first, then the active camps, then the
    /// archived ones, which stay readable.
    ProjectCamps {
        project: String,
    },
    /// One camp by slug (`base` is the project's base camp): its members and
    /// its conversation.
    ProjectCamp {
        project: String,
        slug: String,
    },
    /// A camp's members, where a member adds another or leaves.
    ProjectCampMembers {
        project: String,
        slug: String,
    },
    /// A camp's posts, newest first; a member posts to the camp here.
    ProjectCampPosts {
        project: String,
        slug: String,
    },
    /// A project's promoted pages: the latest version of each thread-owned page
    /// whose owning thread set `promoted`.
    ProjectPages {
        project: String,
    },
    /// One project's code map: the base tree's source inventory, the import
    /// graph over it, and per-file churn.
    ProjectCodemap {
        project: String,
    },
    /// A bounded textual projection of code shape, activity, and fleet.
    ProjectMap {
        project: String,
    },
    /// This runner's run queue: every issue execution it wants to run,
    /// running ones included, in order, with what each is doing. Addressed from
    /// a project, whose issue numbers a write resolves.
    ProjectQueue {
        project: String,
    },
    /// A bounded merged conversation projection across a project's threads.
    ProjectHome {
        project: String,
    },
    /// The live headlines of every active thread in a project, each marked
    /// new or seen against the operator's read cursor on its thread.
    ProjectHeadlines {
        project: String,
    },
    /// Standing resource notices published by project threads or the operator.
    ProjectNotices {
        project: String,
    },
    /// Immutable check observations addressed by a revision coordinate.
    ProjectCheckResults {
        project: String,
        revision: String,
    },
    /// The diff between two revisions, served from the store with no checkout.
    ProjectVcsDiff {
        project: String,
    },
    /// How two revisions relate: fork point, containment, ahead and behind.
    ProjectVcsAncestry {
        project: String,
    },
    /// History over a revision range, optionally restricted to a path.
    ProjectVcsLog {
        project: String,
    },
    /// Line-by-line attribution of one file at a revision.
    ProjectVcsBlame {
        project: String,
    },
    /// Every stored image minted in one scope, in ordinal order.
    ///
    /// The ordinal in an image address is a navigable index, not decoration:
    /// seeing `images/5` tells an agent four siblings exist and lets it
    /// construct their addresses directly. This collection is what makes that
    /// guess checkable — and enumerable when the guess is not worth making.
    ProjectImages {
        project: String,
        scope: AttachmentScopeRef,
    },
    ProjectImage {
        project: String,
        reference: AttachmentRef,
    },
    /// Every attachment minted in one scope — images and files alike, in one
    /// ordinal sequence.
    ProjectAttachments {
        project: String,
        scope: AttachmentScopeRef,
    },
    /// One durable uploaded object, addressed by its scope and ordinal. Renders
    /// according to its MEASURED media type, and can be materialized into the
    /// reading run's own cell when a tool needs a filesystem path.
    ProjectAttachment {
        project: String,
        reference: AttachmentRef,
    },
    Issue {
        project: String,
        number: i32,
    },
    ProjectThreads {
        project: String,
    },
    /// A first-class thread and an optional session-relative sub-resource path.
    Thread {
        project: String,
        home: ThreadHome,
        path: Vec<String>,
    },
    /// A top-level thread's child threads (tenet 1510): read to list them,
    /// appended to create one. A child thread has none.
    ThreadChildren {
        project: String,
        home: ThreadHome,
    },
    /// The thread's slice of the run queue: its children's entries, in queue
    /// order.
    ThreadQueue {
        project: String,
        home: ThreadHome,
    },
    /// Durable SQL state owned by a thread, not by one of its ephemeral sessions.
    ThreadDb {
        project: String,
        home: ThreadHome,
    },
    /// Generated SQL source for every object in a thread database.
    ThreadDbSchema {
        project: String,
        home: ThreadHome,
    },
    /// The rows of one table in a thread database. `table` is the decoded
    /// path segment; `schema` is reserved and never names a table here.
    ThreadDbTable {
        project: String,
        home: ThreadHome,
        table: String,
    },
    /// One row of a thread database table, addressed by its single-column
    /// primary key. `pk` is the decoded text of the path segment.
    ThreadDbRow {
        project: String,
        home: ThreadHome,
        table: String,
        pk: String,
    },
    /// The services a thread owns: processes the runner supervises from
    /// packages the thread wrote, rather than from the repository.
    ThreadServices {
        project: String,
        home: ThreadHome,
    },
    /// The metrics a thread owns: a view of the project's metrics collection
    /// filtered to this thread's. A thread's tasks see their thread's metrics.
    ThreadMetrics {
        project: String,
        #[cfg_attr(feature = "serde", serde(rename = "name"))]
        home: ThreadHome,
    },
    /// One thread-owned service, which is also the acting home of its runs.
    ThreadService {
        project: String,
        home: ThreadHome,
        service: String,
    },
    /// A thread-owned service's compact live status.
    ThreadServiceStatus {
        project: String,
        home: ThreadHome,
        service: String,
    },
    /// A thread-owned service's lifecycle, stderr, and call log.
    ThreadServiceLog {
        project: String,
        home: ThreadHome,
        service: String,
    },
    /// The questions a thread's session asked. Stored and answered as the
    /// session job's, at the reserved `(0, 0, session-coordinate)` node
    /// coordinate (see [`CairnResource::as_question`]); addressed, and
    /// advertised, at the thread's own address.
    ThreadQuestions {
        project: String,
        home: ThreadHome,
    },
    /// One question a thread's session asked.
    ThreadQuestion {
        project: String,
        home: ThreadHome,
        segment: String,
    },
    Node {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    NodeChat {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    NodeChatRaw {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    NodeChatTurn {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        turn_seq: i32,
    },
    NodeChatEvent {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        run_seq: i32,
        event_seq: i32,
    },
    NodeArtifact {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        /// The artifact's type-name segment (`.../{node}/plan`). `None` is the
        /// generic `.../{node}/artifact` alias, kept for back-compat reads.
        name: Option<String>,
    },
    NodeSymbols {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        symbol: Option<String>,
    },
    ProjectSymbols {
        project: String,
        symbol: Option<String>,
    },
    NodeTerminal {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        slug: String,
    },
    /// A node's stateful REPL session (`.../{node}/repl/{slug}`). The live
    /// eval-server process is held in the orchestrator's in-memory
    /// `ReplState`; there is no durable row, so it is node-scoped only and does
    /// not survive a host restart.
    NodeRepl {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        slug: String,
    },
    TaskTerminal {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        slug: String,
    },
    NodeBrowser {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        slug: String,
    },
    NodeBrowserNetworkRequest {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        slug: String,
        request_id: String,
    },
    TaskBrowser {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        slug: String,
    },
    TaskBrowserNetworkRequest {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        slug: String,
        request_id: String,
    },
    /// A sub-agent task job's base (`.../{node}/task/{name}`). The task analogue
    /// of `Node` — a job is a job. `node_id` is the parent node; `task_name` is
    /// the task's own segment.
    Task {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    TaskChat {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    TaskChatRaw {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    TaskChatTurn {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        turn_seq: i32,
    },
    TaskChatEvent {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        run_seq: i32,
        event_seq: i32,
    },
    TaskArtifact {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        /// The artifact's type-name segment. `None` is the generic
        /// `.../task/{name}/artifact` alias, kept for back-compat reads.
        name: Option<String>,
    },
    /// Todos owned by a job (node or sub-agent task).
    ///
    /// `task_name: None` addresses a node job's todos; `Some(name)` addresses a
    /// sub-agent task job's todos. A job is a job — both URI shapes resolve here.
    JobTodos {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: Option<String>,
    },
    /// Search scoped to the home a job coordinate names: an issue node (or a
    /// task beneath it) searches its issue; a thread session, addressed at the
    /// reserved `(0, 0, thread-name)` coordinate, searches its thread.
    JobSearch {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: Option<String>,
    },
    /// The searches a home's own run made, newest first: each a
    /// [`Self::StoredSearch`]. Addressed exactly as [`Self::JobSearch`] is.
    NodeSearches {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: Option<String>,
    },
    /// The unread post feed of one durable home, with its acknowledgement.
    ///
    /// Addressed exactly as [`Self::JobTodos`] is — `task_name: None` names the
    /// node (or thread session) itself, `Some(name)` a sub-agent task beneath
    /// it — because the address is a coordinate, not the cursor identity. The
    /// cursor a coordinate resolves to is DURABLE: a thread session resolves to
    /// its thread row, which outlives any one session, while every other node
    /// and task resolves to its own job. `cairn:~/feed` is how an agent reaches
    /// its own.
    HomeFeed {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: Option<String>,
    },
    /// Delegated sub-agent tasks owned by a job (collection).
    ///
    /// Addressed exactly as [`Self::JobTodos`] is: `task_name: None` is a node's
    /// (or thread session's) own collection, `Some(path)` a sub-agent task's,
    /// because a task may delegate too and the tasks it spawns nest beneath it
    /// (see [`TASK_PATH_SEPARATOR`]).
    NodeTasks {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: Option<String>,
    },
    /// Ephemeral agent calls owned by a node job (collection, CAIRN-2481).
    NodeCalls {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// Wake subscriptions owned by a node job (collection).
    NodeWakes {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// Turn-end project check results owned by a node job (collection).
    NodeChecks {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// The check requests a node job filed that are still open (collection):
    /// the set a `checks` wait `on:"settled"` at this address waits on.
    NodeCheckRequests {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// Run batches that outlived their calls, owned by a node job (collection).
    NodeBatches {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// One run batch that outlived its call, by request id.
    NodeBatch {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        request_id: String,
    },
    /// Detached run batches owned by a sub-agent task job.
    TaskBatches {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    /// One detached run batch owned by a sub-agent task job.
    TaskBatch {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        request_id: String,
    },
    /// The recorded outcome of one `write` call of a node job whose answer
    /// may not have reached it, by the id that answer named. Item-only: there
    /// is no collection of write outcomes.
    NodeWrite {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        write_id: String,
    },
    /// The recorded outcome of one `write` call of a sub-agent task job.
    TaskWrite {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        write_id: String,
    },
    /// Turn-end project check results owned by a sub-agent task job (collection).
    TaskChecks {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    /// The check requests a sub-agent task job filed that are still open.
    TaskCheckRequests {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    /// User questions asked by a node job (collection).
    NodeQuestions {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// A single user question addressed by its stored segment (e.g. `q-1`).
    NodeQuestion {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        segment: String,
    },
    /// Permission requests raised by a node job (collection): pending fence
    /// crossings and tool prompts plus their resolutions.
    NodePermissions {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// A single permission request addressed by its stored segment (e.g.
    /// `perm-1`); answerable with `{decision, scope}`.
    NodePermission {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        segment: String,
    },
    /// Permission requests raised by a sub-agent task job (collection): the task
    /// analogue of `NodePermissions`. `node_id` is the parent node, `task_name`
    /// the task's own segment.
    TaskPermissions {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    /// A single permission request raised by a sub-agent task job, addressed by
    /// its stored segment (e.g. `perm-1`); answerable with `{decision, scope}`.
    /// The task analogue of `NodePermission`.
    TaskPermission {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        segment: String,
    },
    /// User questions asked by a sub-agent task job (collection): the task
    /// analogue of `NodeQuestions`. `node_id` is the parent node, `task_name`
    /// the task's own segment.
    TaskQuestions {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    /// A single question asked by a sub-agent task job, addressed by its stored
    /// segment (e.g. `q-1`). The task analogue of `NodeQuestion`.
    TaskQuestion {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
        segment: String,
    },
    /// Messages addressed to a node job (collection). The canonical messaging
    /// target for a node, symmetric with project/issue `/messages`: append
    /// delivers a direct message to the node agent, and to every `cc`
    /// recipient as one stored message; read returns the node's
    /// direct-message stream. The bare-node append (`Node` + append) is kept
    /// as a backward-compatible alias.
    NodeMessages {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// Durable phase/log progress timeline for a workflow node (collection).
    /// Append records a typed entry (`kind` = `phase` | `log`, `text` = phase
    /// name or log message); read returns the chronological timeline. The
    /// harness `phase()`/`log()` verbs write here and the workflow monitoring
    /// panel renders it. Resolves from a workflow node's `cairn:~/progress`.
    NodeProgress {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// Messages addressed to a sub-agent task job (collection). The task
    /// analogue of `NodeMessages`, `cc` included; `node_id` is the parent node.
    TaskMessages {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        task_name: String,
    },
    ProjectMessages {
        project: String,
    },
    /// One stored message, addressed through the project whose database holds
    /// it. A direct message sent to several recipients is one message, and this
    /// is the address each recipient's envelope cites.
    ProjectMessage {
        project: String,
        id: String,
    },
    IssueMessages {
        project: String,
        number: i32,
    },
    Changed {
        project: String,
        number: i32,
    },
    /// Collection of executions for an issue. Appending starts a new execution.
    IssueExecutions {
        project: String,
        number: i32,
    },
    /// Collection of stored comments for an issue. Read-only here: posting a new
    /// comment stays on the issue-URI append (`cairn://p/PROJECT/NUMBER`). Each
    /// member is individually addressable for edit/delete via `IssueComment`.
    IssueComments {
        project: String,
        number: i32,
    },
    /// A single issue comment addressed by its stable, 1-based per-issue
    /// sequence (`/comments/N`). Supports `patch` (edit content) and `delete`.
    IssueComment {
        project: String,
        number: i32,
        comment_seq: i32,
    },
    /// A single execution's frozen snapshot (recipe + agent snapshots + skills).
    /// Read renders it; patch edits a named agent snapshot.
    IssueExecution {
        project: String,
        number: i32,
        exec_seq: i32,
    },
    NodeDiff {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// The active conflict resolution session for this node's branch.
    NodeRebase {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// The live preview of this node's branch (`cairn:~/preview`). A preview
    /// belongs to the branch, so a task's `cairn:~/preview` is its node's.
    NodePreview {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// The live preview of an issue's current branch.
    IssuePreview {
        project: String,
        number: i32,
    },
    /// Every preview a project has, live or as it last stood.
    ProjectPreviews {
        project: String,
    },
    /// The project's pull requests as Cairn's `merge_requests` ledger records
    /// them, newest opened first.
    ProjectPullRequests {
        project: String,
    },
    /// The project's metrics: named, owned numbers Cairn reads on a schedule.
    ProjectMetrics {
        project: String,
    },
    /// One project metric. `name` is a single opaque path segment that may
    /// carry dots and hyphens (`execution.queue-wait-p95`).
    ProjectMetric {
        project: String,
        name: String,
    },
    /// `metrics` under an issue node (or its task, which folds to the node).
    /// An issue node owns no metrics; this address exists so `cairn:~/metrics`
    /// from a node reads an explanation rather than an artifact named metrics.
    NodeMetrics {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    ProjectTerminal {
        project: String,
        slug: String,
    },
    ProjectBrowser {
        project: String,
        slug: String,
    },
    ProjectBrowserNetworkRequest {
        project: String,
        slug: String,
        request_id: String,
    },
    /// Installable resource packs: everything shipped plus everything installed.
    Packs,
    /// One resource pack, available or installed.
    Pack {
        pack_id: String,
    },
    /// One pack's own version of a library item, whether or not a nearer
    /// layer shadows it: `cairn://packs/{pack_id}/{kind dir}/{name}`. The
    /// field is `item_kind` because `kind` is the serde tag of this enum.
    PackItem {
        pack_id: String,
        item_kind: crate::LibraryKind,
        name: String,
    },
    /// Contextual skills collection (workspace + current project).
    Skills,
    /// Contextual skill package (resolves project-first, then workspace).
    Skill {
        skill_id: String,
        /// Remaining path segments under the skill package (e.g. ["SKILL.md"]).
        path: Vec<String>,
    },
    /// Explicit project skills collection.
    ProjectSkills {
        project: String,
    },
    /// Explicit project-scoped skill package.
    ProjectSkill {
        project: String,
        skill_id: String,
        path: Vec<String>,
    },
    /// Project references collection.
    ProjectReferences {
        project: String,
    },
    /// A single project reference addressed by name.
    ProjectReference {
        project: String,
        name: String,
    },
    /// Workspace labels collection.
    Labels,
    /// A single workspace label addressed by id.
    Label {
        label_id: String,
    },
    /// Persisted era summaries for a thread session (collection), newest
    /// first. An era is minted and summarized at thread-compaction fold time
    /// and never recomputed on read.
    NodeEras {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// A single persisted era addressed by its 1-based sequence within the job.
    NodeEra {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        era_seq: i32,
    },
    /// The pages a node or thread owns (collection). A thread's pages are its
    /// own; a page on an issue node is a draft that never reaches the index.
    NodePages {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
    },
    /// One page by name: a versioned `page` artifact stored as `pages/<name>`.
    NodePage {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        name: String,
    },
    /// A page's call log: what open frames of it read, refused, and reported.
    NodePageLog {
        project: String,
        number: i32,
        exec_seq: i32,
        node_id: String,
        name: String,
    },
    /// Contextual recipes collection (workspace + current project).
    Recipes,
    /// A single recipe addressed by id (resolves project-first, then workspace).
    Recipe {
        recipe_id: String,
    },
    /// Explicit project recipes collection.
    ProjectRecipes {
        project: String,
    },
    /// Explicit project-scoped recipe.
    ProjectRecipe {
        project: String,
        recipe_id: String,
    },
    /// Contextual workflows collection (workspace + current project).
    Workflows,
    /// A single workflow package addressed by id (resolves project-first, then
    /// workspace).
    Workflow {
        workflow_id: String,
    },
    /// Explicit project workflows collection.
    ProjectWorkflows {
        project: String,
    },
    /// Explicit project-scoped workflow package.
    ProjectWorkflow {
        project: String,
        workflow_id: String,
    },
    /// The project's declared services: supervised processes whose packages
    /// live under `.cairn/services/<name>/` on the base branch.
    ProjectServices {
        project: String,
    },
    /// One project service, which is also the acting home of its runs.
    ProjectService {
        project: String,
        service: String,
    },
    /// A service's compact live status.
    ProjectServiceStatus {
        project: String,
        service: String,
    },
    /// A service's lifecycle, stderr, and call log.
    ProjectServiceLog {
        project: String,
        service: String,
    },
    /// The project's publish action and publication ledger, newest first.
    ProjectPublish {
        project: String,
    },
    /// One publication: its targets by legs.
    ProjectPublication {
        project: String,
        id: String,
    },
    /// One publication leg's log.
    ProjectPublicationLegLog {
        project: String,
        id: String,
        target: String,
        leg: String,
    },
    /// Contextual routes collection (workspace + current project).
    Routes,
    Route {
        route_id: String,
    },
    RouteHistory {
        route_id: String,
    },
    RouteHistoryEntry {
        route_id: String,
        seq: i64,
    },
    ProjectRoutes {
        project: String,
    },
    ProjectRoute {
        project: String,
        route_id: String,
    },
    ProjectRouteHistory {
        project: String,
        route_id: String,
    },
    ProjectRouteHistoryEntry {
        project: String,
        route_id: String,
        seq: i64,
    },
    /// A project's rows in the durable fact log, newest first.
    ProjectEvents {
        project: String,
    },
    /// One fact log row, addressed through the project it belongs to.
    ProjectEvent {
        project: String,
        id: i64,
    },
    /// The ingress endpoints this install minted for a project: named
    /// publishers into the install's relay channel whose events become
    /// `ingress` fact log rows.
    ProjectEventEndpoints {
        project: String,
    },
    ProjectEventEndpoint {
        project: String,
        name: String,
    },
    /// One event an endpoint delivered: the canonical local record an
    /// `ingress` fact log row points at.
    ProjectEventDelivery {
        project: String,
        name: String,
        id: i64,
    },
    /// The workspace view of the fact log: every row, including those that
    /// belong to no project.
    WorkspaceEvents,
    /// Any one fact log row; the canonical address of a project-less row.
    WorkspaceEvent {
        id: i64,
    },
    /// Contextual responses collection (workspace + current project).
    Responses,
    /// A named response definition.
    Response {
        response_id: String,
    },
    /// Invocation history for a named response.
    ResponseHistory {
        response_id: String,
    },
    /// One durable response history entry.
    ResponseHistoryEntry {
        response_id: String,
        seq: i64,
    },
    /// Explicit project responses collection.
    ProjectResponses {
        project: String,
    },
    /// Explicit project-scoped response definition.
    ProjectResponse {
        project: String,
        response_id: String,
    },
    /// Explicit project response history entry history.
    ProjectResponseHistory {
        project: String,
        response_id: String,
    },
    /// One explicit project response history entry.
    ProjectResponseHistoryEntry {
        project: String,
        response_id: String,
        seq: i64,
    },
    /// Contextual agents collection (workspace + current project).
    Agents,
    /// A single agent addressed by id (resolves project-first, then workspace).
    Agent {
        agent_id: String,
    },
    /// Explicit project agents collection.
    ProjectAgents {
        project: String,
    },
    /// Explicit project-scoped agent.
    ProjectAgent {
        project: String,
        agent_id: String,
    },
    /// Contextual actions collection (workspace + current project).
    Actions,
    /// A single action addressed by id (resolves project-first, then workspace).
    Action {
        action_id: String,
    },
    /// Explicit project actions collection.
    ProjectActions {
        project: String,
    },
    /// Explicit project-scoped action.
    ProjectAction {
        project: String,
        action_id: String,
    },
    /// Workspace-global settings document. One resource with every section:
    /// app prefs, backends (+ read-only catalog/usage), git identities, provider
    /// accounts, keybinds, build services, and read-only GitHub status. Patch
    /// routes each present section key to its existing store.
    Settings,
    /// Projects collection: list all projects (read) and create one (write).
    Projects,
    /// Project-scoped configuration (commands, worktree populate, default
    /// branch, identity overrides, references).
    ProjectSettings {
        project: String,
    },
    /// Live local database read projection.
    Db,
    /// The rows of one table in the application database (read-only).
    DbTable {
        table: String,
    },
    /// One row of an application database table, by single-column primary
    /// key (read-only).
    DbRow {
        table: String,
        pk: String,
    },
    /// `cairn://dev` collection entrypoint: process-introspection tools for a
    /// running `dev:instance` you launched (lists running instances + sub-tools).
    Dev,
    /// `cairn://dev/db` — read-only SQL projection into a running `dev:instance`
    /// database, queried over that instance's own MCP callback server (it holds a
    /// process lock on its database file, so the host cannot open it directly).
    DevDb,
    /// `cairn://dev/pid` — the OS process id(s) of running `dev:instance`(s), each
    /// reported by the instance over its MCP callback server so a caller can
    /// target the process (e.g. with Axon) without shelling out.
    DevPid,
    /// Issues a run a one-time ticket for the dev-instance launch route.
    DevLaunchTicket,
    /// Read-only projection of the running app's JSONL log entries
    /// (URI parity with the in-app Logs viewer).
    Logs,
    /// The external-channel providers: each one's health, purpose, and operator
    /// presence.
    Channels,
    /// One provider's conversations the reader can reach. `provider` is
    /// `app`, `discord`, `imessage`, or `telegram`; `app` has no conversations
    /// and points at `cairn://operator`.
    ChannelsProvider {
        provider: String,
    },
    /// One conversation: its messages in both directions, and the send that
    /// appends to it. A Discord `path` is `[project]` (the project's ambient
    /// channel) or `[project, thread_or_issue]`; Telegram's is `[chat_id]` and
    /// iMessage's `[handle]`. Segments are percent-decoded.
    ChannelsConversation {
        provider: String,
        path: Vec<String>,
    },
    /// Decision-route feedback for events in one project.
    ProjectEventFeedback {
        project: String,
    },
    /// The operator as a recipient: his channels with their purpose lines, his
    /// presence and last-seen, and the reader's own messages to him.
    Operator,
    /// One message addressed to the operator, by its id.
    OperatorMessage {
        id: String,
    },
    /// Workspace-level fleet collection: every enrolled executor by public name.
    ///
    /// Machines are machine-scoped rather than project-scoped, so the family
    /// sits beside `cairn://skills` at the workspace root rather than under a
    /// project.
    Executors,
    /// One enrolled executor addressed by its public name.
    Executor {
        name: String,
    },
    /// The whole-machine lease on one executor: who holds it, its state and
    /// expiry, and the acquire, renew and release actions.
    ExecutorLease {
        name: String,
    },
    /// Every journaled authority grant in this workspace, plus the recent
    /// authorization decisions that cite them.
    Grants,
    /// This install's durable requests for operator acceptance.
    Requests,
    /// One request identity, retained across attempts and cohorts.
    Request {
        id: String,
    },
    /// One authority grant by id, with the decisions it authorized.
    Grant {
        id: String,
    },
    /// The cairn-models facet's index: one line per `cairn://models/*` resource.
    Models,
    /// Providers, their discovered models, and how tiers bind to them.
    ModelsCatalog,
    /// The `decide` verb's door: a `run` target that answers typed questions
    /// with the model the caller names.
    ModelsDecide,
    /// The `embed` verb's door: a `run` target that embeds texts with the
    /// model the caller names.
    ModelsEmbed,
    /// The `complete` verb's door: a `run` target that sends one completion
    /// to the model the caller names.
    ModelsComplete,
    /// The `image` verb's door: a `run` target that draws with the model the
    /// caller names, else the workspace's `imageModel`.
    ModelsImage,
    /// The `speak` verb's door: a `run` target that speaks one clip with the
    /// model the caller names, else the workspace's `speechModel`.
    ModelsSpeak,
    /// Every provider account, with its live usage windows and no secret.
    ModelsAccounts,
    /// One provider account by id.
    ModelsAccount {
        id: String,
    },
    /// Pooled capacity per installed provider (the provider card).
    ModelsUsage,
    /// Spend for a window attributed to threads through the parent edges.
    ModelsSpend,
    /// The workspace's pools, bands, and capability ladder.
    ModelsLadder,
    /// What an allotment would select now: a preview, nothing stored.
    ModelsSelection,
    /// The workspace's embedding model and how far history is embedded in it.
    ModelsEmbeddings,
    /// Every live model session on this host.
    ModelsSessions,
    /// One live model session, by session id or run id.
    ModelsSession {
        id: String,
    },
    /// The served API's client keys: who may call Cairn's OpenAI-compatible
    /// API from outside, and whether each may use remote providers.
    ModelsClients,
    /// One served-API client, by its immutable id.
    ModelsClient {
        id: String,
    },
    /// A served-API client's inbox: the replies sent to it and the messages
    /// it sent, which it reads or watches since it has no session to wake.
    ModelsClientMessages {
        id: String,
    },
    /// The cairn-inference facet's index: the bginf link's status and one line
    /// per `cairn://inference/*` collection.
    Inference,
    /// How each model is run.
    InferenceProfiles,
    /// Profiles placed on named machines.
    InferenceDeployments,
    /// One deployment: its phase as Cairn controls it, its machines and their
    /// holds, and its measured loads. Patched to start or stop it.
    InferenceDeployment {
        id: String,
    },
    /// The pools placement detects, the models resident on each, and each
    /// pool's warm model, idle window and pins.
    InferencePools,
    /// Placement's queue of model requests.
    InferenceRequests,
    /// Models by their Hugging Face name, with the facts their config states.
    InferenceModels,
    /// One model (`<owner>/<name>`): its facts, its profiles and each one's
    /// latest verification per pool.
    InferenceModel {
        name: String,
    },
    /// One profile, patched to verify it on a pool.
    InferenceProfile {
        id: String,
    },
    /// Every verification of a profile on a pool, newest first.
    InferenceVerifications,
    /// One verification: its stage, outcome and what it measured.
    InferenceVerification {
        id: String,
    },
    /// A model's repositories' files sorted into weight sources, projectors
    /// and draft heads: a profile-generating agent's facts.
    InferenceModelFiles {
        name: String,
    },
    /// A detected pool's hardware, exactly as the fit arithmetic reads it.
    InferencePoolHardware {
        pool: String,
    },
    /// Whether a model's weight source fits a pool, on how many machines and
    /// with how much context.
    InferenceFit,
    /// The shipped engine templates, starting points for a profile.
    InferenceTemplates,
    /// One template made into a whole starting profile.
    InferenceTemplate {
        id: String,
    },
    /// The profile generations started from Settings > Inference.
    InferenceGenerations,
    /// One generation: its state, phase, waiting question and outcome.
    InferenceGeneration {
        id: String,
    },
    /// The operator's runs of a model on a pool, newest first.
    InferenceRuns,
    /// One run: its stage and the generation, approval, verification,
    /// deployment and request it links.
    InferenceRun {
        id: i64,
    },
    /// Global bug report sink.
    Bug,
    /// Private per-install rebuild ledger (read-only).
    Rebuilds,
    /// One rebuild's ingested phases, facts, outcome and ingestion faults.
    /// A journal's presence is not proof of request authorization or success.
    Rebuild {
        id: String,
    },
    /// The machine notice senders that wake threads in their own name rather
    /// than the operator's (the main-cadence check reporter, jj branch
    /// recovery, the default-branch watch).
    Reporters,
    /// One reporter, addressed by its fixed lowercase name. A thread mutes a
    /// reporter by this address the same way it mutes any other peer.
    Reporter {
        name: String,
    },
    /// Self-describing help page: URI grammar + read catalog + mutation matrix.
    Help,
    /// Web search via the active typed web-search provider. The query rides in
    /// the `?q=` projection (`cairn://search/web?q=...`); the read returns a
    /// normalized ranked list of title · url · snippet rows.
    SearchWeb,
    /// Ranked full-text (`?q=`) and read-only SQL (`?sql=`) search over one
    /// project's indexed corpus.
    ProjectSearch {
        project: String,
    },
    /// The same search across every project (`?project=KEY` narrows it).
    WorkspaceSearch,
    /// One kept search (`cairn://searches/<id>`): its query, scope, time and
    /// ranked result addresses as they were when it ran.
    StoredSearch {
        id: i64,
    },
    /// Every kept search, newest first.
    Searches,
    /// External MCP gateway family.
    ///
    /// - `cairn://mcp` → `{ server: None, resource: None }` (list servers)
    /// - `cairn://mcp/<server>` → `{ server: Some, resource: None }` (list tools/resources)
    /// - `cairn://mcp/<server>/<tool-or-resource>` → `{ server: Some, resource: Some }`
    ///
    /// `resource` is the raw tail (a tool name for `run`, or an external
    /// resource URI for `read`) kept intact — it may contain `/` and `://`.
    Mcp {
        server: Option<String>,
        resource: Option<String>,
    },
}

impl CairnResource {
    /// Data-free discriminant used to key the resource contract table
    /// (gate dispatch + affordance rendering).
    pub fn kind(&self) -> ResourceKind {
        match self {
            Self::Settings => ResourceKind::Settings,
            Self::Projects => ResourceKind::Projects,
            Self::ProjectSettings { .. } => ResourceKind::ProjectSettings,
            Self::Project { .. } => ResourceKind::Project,
            Self::ProjectIssues { .. } => ResourceKind::ProjectIssues,
            Self::Posts => ResourceKind::Posts,
            Self::Post { .. } => ResourceKind::Post,
            Self::PostComment { .. } => ResourceKind::PostComment,
            Self::ProjectPosts { .. } => ResourceKind::ProjectPosts,
            Self::ProjectTenets { .. } => ResourceKind::ProjectTenets,
            Self::ProjectTenet { .. } => ResourceKind::ProjectTenet,
            Self::ProjectCamps { .. } => ResourceKind::ProjectCamps,
            Self::ProjectCamp { .. } => ResourceKind::ProjectCamp,
            Self::ProjectCampMembers { .. } => ResourceKind::ProjectCampMembers,
            Self::ProjectCampPosts { .. } => ResourceKind::ProjectCampPosts,
            Self::ProjectPages { .. } => ResourceKind::ProjectPages,
            Self::ProjectCodemap { .. } => ResourceKind::ProjectCodemap,
            Self::ProjectMap { .. } => ResourceKind::ProjectMap,
            Self::ProjectQueue { .. } => ResourceKind::ProjectQueue,
            Self::ProjectHome { .. } => ResourceKind::ProjectHome,
            Self::ProjectHeadlines { .. } => ResourceKind::ProjectHeadlines,
            Self::ProjectNotices { .. } => ResourceKind::ProjectNotices,
            Self::ProjectCheckResults { .. } => ResourceKind::ProjectCheckResults,
            Self::ProjectVcsDiff { .. } => ResourceKind::ProjectVcsDiff,
            Self::ProjectVcsAncestry { .. } => ResourceKind::ProjectVcsAncestry,
            Self::ProjectVcsLog { .. } => ResourceKind::ProjectVcsLog,
            Self::ProjectVcsBlame { .. } => ResourceKind::ProjectVcsBlame,
            Self::ProjectCheckObservation { .. } => ResourceKind::ProjectCheckObservation,
            Self::ProjectCheckRequest { .. } => ResourceKind::ProjectCheckRequest,
            Self::ProjectRequest { .. } => ResourceKind::ProjectRequest,
            Self::ProjectImage { .. } => ResourceKind::ProjectImage,
            Self::ProjectImages { .. } => ResourceKind::ProjectImages,
            Self::ProjectAttachment { .. } => ResourceKind::ProjectAttachment,
            Self::ProjectAttachments { .. } => ResourceKind::ProjectAttachments,
            Self::ProjectMessages { .. } => ResourceKind::ProjectMessages,
            Self::ProjectMessage { .. } => ResourceKind::ProjectMessage,
            Self::ExecutionOutput { .. } => ResourceKind::ExecutionOutput,
            Self::ProjectTerminal { .. } => ResourceKind::ProjectTerminal,
            Self::ProjectBrowser { .. } => ResourceKind::ProjectBrowser,
            Self::ProjectBrowserNetworkRequest { .. } => ResourceKind::ProjectBrowserNetworkRequest,
            Self::ProjectPreviews { .. } => ResourceKind::ProjectPreviews,
            Self::ProjectPullRequests { .. } => ResourceKind::ProjectPullRequests,
            Self::IssuePreview { .. } => ResourceKind::IssuePreview,
            Self::NodePreview { .. } => ResourceKind::NodePreview,
            Self::ProjectMetrics { .. } => ResourceKind::ProjectMetrics,
            Self::ProjectMetric { .. } => ResourceKind::ProjectMetric,
            Self::NodeMetrics { .. } => ResourceKind::NodeMetrics,
            Self::Issue { .. } => ResourceKind::Issue,
            Self::ProjectThreads { .. } => ResourceKind::ProjectThreads,
            Self::Thread { .. } => ResourceKind::Thread,
            Self::ThreadChildren { .. } => ResourceKind::ThreadChildren,
            Self::ThreadQueue { .. } => ResourceKind::ThreadQueue,
            Self::ThreadDb { .. } => ResourceKind::ThreadDb,
            Self::ThreadDbSchema { .. } => ResourceKind::ThreadDbSchema,
            Self::ThreadDbTable { .. } => ResourceKind::ThreadDbTable,
            Self::ThreadDbRow { .. } => ResourceKind::ThreadDbRow,
            Self::ThreadServices { .. } => ResourceKind::ThreadServices,
            Self::ThreadMetrics { .. } => ResourceKind::ThreadMetrics,
            Self::ThreadService { .. } => ResourceKind::ThreadService,
            Self::ThreadServiceStatus { .. } => ResourceKind::ThreadServiceStatus,
            Self::ThreadServiceLog { .. } => ResourceKind::ThreadServiceLog,
            Self::ThreadQuestions { .. } => ResourceKind::ThreadQuestions,
            Self::ThreadQuestion { .. } => ResourceKind::ThreadQuestion,
            Self::Changed { .. } => ResourceKind::Changed,
            Self::IssueExecutions { .. } => ResourceKind::IssueExecutions,
            Self::IssueExecution { .. } => ResourceKind::IssueExecution,
            Self::IssueMessages { .. } => ResourceKind::IssueMessages,
            Self::IssueComments { .. } => ResourceKind::IssueComments,
            Self::IssueComment { .. } => ResourceKind::IssueComment,
            Self::NodeMessages { .. } => ResourceKind::NodeMessages,
            Self::NodeProgress { .. } => ResourceKind::NodeProgress,
            Self::TaskMessages { .. } => ResourceKind::TaskMessages,
            Self::Node { .. } => ResourceKind::Node,
            Self::NodeChat { .. } => ResourceKind::NodeChat,
            Self::NodeChatRaw { .. } => ResourceKind::NodeChatRaw,
            Self::NodeChatTurn { .. } => ResourceKind::NodeChatTurn,
            Self::NodeChatEvent { .. } => ResourceKind::NodeChatEvent,
            Self::NodeArtifact { .. } => ResourceKind::NodeArtifact,
            Self::NodeDiff { .. } => ResourceKind::NodeDiff,
            Self::NodeRebase { .. } => ResourceKind::NodeRebase,
            Self::NodeTerminal { .. } => ResourceKind::NodeTerminal,
            Self::NodeRepl { .. } => ResourceKind::NodeRepl,
            Self::TaskTerminal { .. } => ResourceKind::TaskTerminal,
            Self::NodeBrowser { .. } => ResourceKind::NodeBrowser,
            Self::NodeBrowserNetworkRequest { .. } => ResourceKind::NodeBrowserNetworkRequest,
            Self::TaskBrowser { .. } => ResourceKind::TaskBrowser,
            Self::TaskBrowserNetworkRequest { .. } => ResourceKind::TaskBrowserNetworkRequest,
            Self::Task { .. } => ResourceKind::Task,
            Self::TaskChat { .. } => ResourceKind::TaskChat,
            Self::TaskChatRaw { .. } => ResourceKind::TaskChatRaw,
            Self::TaskChatTurn { .. } => ResourceKind::TaskChatTurn,
            Self::TaskChatEvent { .. } => ResourceKind::TaskChatEvent,
            Self::TaskArtifact { .. } => ResourceKind::TaskArtifact,
            Self::JobTodos { .. } => ResourceKind::JobTodos,
            Self::JobSearch { .. } => ResourceKind::JobSearch,
            Self::NodeSearches { .. } => ResourceKind::NodeSearches,
            Self::HomeFeed { .. } => ResourceKind::HomeFeed,
            Self::NodeTasks { .. } => ResourceKind::NodeTasks,
            Self::NodeCalls { .. } => ResourceKind::NodeCalls,
            Self::NodeWakes { .. } => ResourceKind::NodeWakes,
            Self::NodeChecks { .. } => ResourceKind::NodeChecks,
            Self::NodeCheckRequests { .. } => ResourceKind::NodeCheckRequests,
            Self::NodeBatches { .. } => ResourceKind::NodeBatches,
            Self::NodeBatch { .. } => ResourceKind::NodeBatch,
            Self::TaskBatches { .. } => ResourceKind::TaskBatches,
            Self::TaskBatch { .. } => ResourceKind::TaskBatch,
            Self::NodeWrite { .. } => ResourceKind::NodeWrite,
            Self::TaskWrite { .. } => ResourceKind::TaskWrite,
            Self::TaskChecks { .. } => ResourceKind::TaskChecks,
            Self::TaskCheckRequests { .. } => ResourceKind::TaskCheckRequests,
            Self::NodeQuestions { .. } => ResourceKind::NodeQuestions,
            Self::NodeQuestion { .. } => ResourceKind::NodeQuestion,
            Self::NodePermissions { .. } => ResourceKind::NodePermissions,
            Self::NodePermission { .. } => ResourceKind::NodePermission,
            Self::TaskPermissions { .. } => ResourceKind::TaskPermissions,
            Self::TaskPermission { .. } => ResourceKind::TaskPermission,
            Self::TaskQuestions { .. } => ResourceKind::TaskQuestions,
            Self::TaskQuestion { .. } => ResourceKind::TaskQuestion,
            Self::Db => ResourceKind::Db,
            Self::DbTable { .. } => ResourceKind::DbTable,
            Self::DbRow { .. } => ResourceKind::DbRow,
            Self::Dev => ResourceKind::Dev,
            Self::DevDb => ResourceKind::DevDb,
            Self::DevPid => ResourceKind::DevPid,
            Self::DevLaunchTicket => ResourceKind::DevLaunchTicket,
            Self::Logs => ResourceKind::Logs,
            Self::Channels => ResourceKind::Channels,
            Self::ChannelsProvider { .. } => ResourceKind::ChannelsProvider,
            Self::ChannelsConversation { .. } => ResourceKind::ChannelsConversation,
            Self::ProjectEventFeedback { .. } => ResourceKind::ProjectEventFeedback,
            Self::Operator => ResourceKind::Operator,
            Self::OperatorMessage { .. } => ResourceKind::OperatorMessage,
            Self::Executors => ResourceKind::Executors,
            Self::Executor { .. } => ResourceKind::Executor,
            Self::ExecutorLease { .. } => ResourceKind::ExecutorLease,
            Self::Requests => ResourceKind::Requests,
            Self::Request { .. } => ResourceKind::Request,
            Self::Grants => ResourceKind::Grants,
            Self::Grant { .. } => ResourceKind::Grant,
            Self::Models => ResourceKind::Models,
            Self::ModelsCatalog => ResourceKind::ModelsCatalog,
            Self::ModelsDecide => ResourceKind::ModelsDecide,
            Self::ModelsEmbed => ResourceKind::ModelsEmbed,
            Self::ModelsComplete => ResourceKind::ModelsComplete,
            Self::ModelsImage => ResourceKind::ModelsImage,
            Self::ModelsSpeak => ResourceKind::ModelsSpeak,
            Self::ModelsAccounts => ResourceKind::ModelsAccounts,
            Self::ModelsAccount { .. } => ResourceKind::ModelsAccount,
            Self::ModelsUsage => ResourceKind::ModelsUsage,
            Self::ModelsSpend => ResourceKind::ModelsSpend,
            Self::ModelsLadder => ResourceKind::ModelsLadder,
            Self::ModelsSelection => ResourceKind::ModelsSelection,
            Self::ModelsEmbeddings => ResourceKind::ModelsEmbeddings,
            Self::ModelsSessions => ResourceKind::ModelsSessions,
            Self::ModelsSession { .. } => ResourceKind::ModelsSession,
            Self::ModelsClients => ResourceKind::ModelsClients,
            Self::ModelsClient { .. } => ResourceKind::ModelsClient,
            Self::ModelsClientMessages { .. } => ResourceKind::ModelsClientMessages,
            Self::Inference => ResourceKind::Inference,
            Self::InferenceProfiles => ResourceKind::InferenceProfiles,
            Self::InferenceDeployments => ResourceKind::InferenceDeployments,
            Self::InferenceDeployment { .. } => ResourceKind::InferenceDeployment,
            Self::InferencePools => ResourceKind::InferencePools,
            Self::InferenceRequests => ResourceKind::InferenceRequests,
            Self::InferenceModels => ResourceKind::InferenceModels,
            Self::InferenceModel { .. } => ResourceKind::InferenceModel,
            Self::InferenceProfile { .. } => ResourceKind::InferenceProfile,
            Self::InferenceVerifications => ResourceKind::InferenceVerifications,
            Self::InferenceVerification { .. } => ResourceKind::InferenceVerification,
            Self::InferenceModelFiles { .. } => ResourceKind::InferenceModelFiles,
            Self::InferencePoolHardware { .. } => ResourceKind::InferencePoolHardware,
            Self::InferenceFit => ResourceKind::InferenceFit,
            Self::InferenceTemplates => ResourceKind::InferenceTemplates,
            Self::InferenceTemplate { .. } => ResourceKind::InferenceTemplate,
            Self::InferenceGenerations => ResourceKind::InferenceGenerations,
            Self::InferenceGeneration { .. } => ResourceKind::InferenceGeneration,
            Self::InferenceRuns => ResourceKind::InferenceRuns,
            Self::InferenceRun { .. } => ResourceKind::InferenceRun,
            Self::Bug => ResourceKind::Bug,
            Self::Rebuilds => ResourceKind::Rebuilds,
            Self::Rebuild { .. } => ResourceKind::Rebuild,
            Self::Reporters => ResourceKind::Reporters,
            Self::Reporter { .. } => ResourceKind::Reporter,
            Self::Help => ResourceKind::Help,
            Self::SearchWeb => ResourceKind::SearchWeb,
            Self::ProjectSearch { .. } => ResourceKind::ProjectSearch,
            Self::WorkspaceSearch => ResourceKind::WorkspaceSearch,
            Self::StoredSearch { .. } => ResourceKind::StoredSearch,
            Self::Searches => ResourceKind::Searches,
            Self::Mcp { .. } => ResourceKind::Mcp,
            Self::Packs => ResourceKind::Packs,
            Self::Pack { .. } => ResourceKind::Pack,
            Self::PackItem { .. } => ResourceKind::PackItem,
            Self::Skills => ResourceKind::Skills,
            Self::Skill { .. } => ResourceKind::Skill,
            Self::ProjectSkills { .. } => ResourceKind::ProjectSkills,
            Self::ProjectSkill { .. } => ResourceKind::ProjectSkill,
            Self::ProjectReferences { .. } => ResourceKind::ProjectReferences,
            Self::ProjectReference { .. } => ResourceKind::ProjectReference,
            Self::Labels => ResourceKind::Labels,
            Self::Label { .. } => ResourceKind::Label,
            Self::NodeEras { .. } => ResourceKind::NodeEras,
            Self::NodeEra { .. } => ResourceKind::NodeEra,
            Self::NodePages { .. } => ResourceKind::NodePages,
            Self::NodePage { .. } => ResourceKind::NodePage,
            Self::NodePageLog { .. } => ResourceKind::NodePageLog,
            Self::Recipes => ResourceKind::Recipes,
            Self::Recipe { .. } => ResourceKind::Recipe,
            Self::ProjectRecipes { .. } => ResourceKind::ProjectRecipes,
            Self::ProjectRecipe { .. } => ResourceKind::ProjectRecipe,
            Self::Workflows => ResourceKind::Workflows,
            Self::Workflow { .. } => ResourceKind::Workflow,
            Self::ProjectWorkflows { .. } => ResourceKind::ProjectWorkflows,
            Self::ProjectWorkflow { .. } => ResourceKind::ProjectWorkflow,
            Self::ProjectServices { .. } => ResourceKind::ProjectServices,
            Self::ProjectService { .. } => ResourceKind::ProjectService,
            Self::ProjectServiceStatus { .. } => ResourceKind::ProjectServiceStatus,
            Self::ProjectServiceLog { .. } => ResourceKind::ProjectServiceLog,
            Self::ProjectPublish { .. } => ResourceKind::ProjectPublish,
            Self::ProjectPublication { .. } => ResourceKind::ProjectPublication,
            Self::ProjectPublicationLegLog { .. } => ResourceKind::ProjectPublicationLegLog,
            Self::Routes => ResourceKind::Routes,
            Self::Route { .. } => ResourceKind::Route,
            Self::RouteHistory { .. } => ResourceKind::RouteHistory,
            Self::RouteHistoryEntry { .. } => ResourceKind::RouteHistoryEntry,
            Self::ProjectRoutes { .. } => ResourceKind::ProjectRoutes,
            Self::ProjectRoute { .. } => ResourceKind::ProjectRoute,
            Self::ProjectRouteHistory { .. } => ResourceKind::ProjectRouteHistory,
            Self::ProjectRouteHistoryEntry { .. } => ResourceKind::ProjectRouteHistoryEntry,
            Self::ProjectEvents { .. } => ResourceKind::ProjectEvents,
            Self::ProjectEvent { .. } => ResourceKind::ProjectEvent,
            Self::ProjectEventEndpoints { .. } => ResourceKind::ProjectEventEndpoints,
            Self::ProjectEventEndpoint { .. } => ResourceKind::ProjectEventEndpoint,
            Self::ProjectEventDelivery { .. } => ResourceKind::ProjectEventDelivery,
            Self::WorkspaceEvents => ResourceKind::WorkspaceEvents,
            Self::WorkspaceEvent { .. } => ResourceKind::WorkspaceEvent,
            Self::Responses => ResourceKind::Responses,
            Self::Response { .. } => ResourceKind::Response,
            Self::ResponseHistory { .. } => ResourceKind::ResponseHistory,
            Self::ResponseHistoryEntry { .. } => ResourceKind::ResponseHistoryEntry,
            Self::ProjectResponses { .. } => ResourceKind::ProjectResponses,
            Self::ProjectResponse { .. } => ResourceKind::ProjectResponse,
            Self::ProjectResponseHistory { .. } => ResourceKind::ProjectResponseHistory,
            Self::ProjectResponseHistoryEntry { .. } => ResourceKind::ProjectResponseHistoryEntry,
            Self::Agents => ResourceKind::Agents,
            Self::Agent { .. } => ResourceKind::Agent,
            Self::ProjectAgents { .. } => ResourceKind::ProjectAgents,
            Self::ProjectAgent { .. } => ResourceKind::ProjectAgent,
            Self::Actions => ResourceKind::Actions,
            Self::Action { .. } => ResourceKind::Action,
            Self::ProjectActions { .. } => ResourceKind::ProjectActions,
            Self::ProjectAction { .. } => ResourceKind::ProjectAction,
            Self::NodeSymbols { .. } => ResourceKind::NodeSymbols,
            Self::ProjectSymbols { .. } => ResourceKind::ProjectSymbols,
        }
    }
}
