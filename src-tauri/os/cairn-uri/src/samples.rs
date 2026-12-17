//! One canonical sample of every [`CairnResource`] variant, and what parsing
//! its own canonical URI owes it.
//!
//! `to_uri` and `parse_uri` are two halves of one grammar, and nothing but a
//! test holds them together. A hand-written list of families cannot fail when a
//! case is MISSING, so for fifteen days `build.rs` rendered
//! `procedures/<name>` that `parse.rs` read back as an anonymous thread path,
//! and every procedure invocation and scheduled automation silently died
//! (CAIRN-4725). The list had no arm for it because nobody wrote one.
//!
//! This table is exhaustive BY CONSTRUCTION: the macro that builds it also
//! emits a `match` over every variant, so adding a `CairnResource` without a
//! sample here fails to compile, naming the variant it is missing. What each
//! sample asserts is [`RoundTrip`].

use super::types::{AttachmentRef, AttachmentScopeRef, CairnResource, OutputOwner, ThreadHome};

/// Who reads a variant's canonical URI back into the variant.
///
/// Both halves are round-trip guarantees; they differ only in how many readers
/// the trip goes through, and that difference is the deliberate ownership
/// boundary between the parser and the thread resolver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundTrip {
    /// The common parser is the whole reader: `parse_uri(x.to_uri()) == x`.
    Parser,
    /// A thread sub-resource. The parser deliberately stops every thread URI
    /// at `CairnResource::Thread { path }` and hands the path on intact;
    /// [`crate::delegate_thread_descendant`] is the single reader that names
    /// the variant. So the guarantee is
    /// `delegate(parse_uri(x.to_uri())) == x`, and
    /// `thread::tests::every_resource_variant_survives_its_own_uri` is where it
    /// is pinned.
    ///
    /// One resolver for thread sub-paths: a `procedures` or `db` arm added to
    /// the parser would be a second implementation of what a thread
    /// sub-path means, free to drift from the one read and write dispatch use.
    ThreadResolver,
}

/// A variant, an instance of it, and the round-trip contract it answers to.
#[derive(Debug, Clone)]
pub struct ResourceSample {
    pub resource: CairnResource,
    pub round_trip: RoundTrip,
}

macro_rules! resource_samples {
    ($($variant:ident { $($field:ident : $value:expr),* $(,)? } => $round_trip:ident),+ $(,)?) => {
        /// Every `CairnResource` variant, once, with a canonical instance.
        ///
        /// Total over the enum: see the compile-time guard below.
        pub fn every_resource_variant() -> Vec<ResourceSample> {
            vec![$(
                ResourceSample {
                    resource: CairnResource::$variant { $($field: $value),* },
                    round_trip: RoundTrip::$round_trip,
                }
            ),+]
        }

        /// The exhaustiveness guard. It is never called; its only job is to be
        /// a `match` over every variant the table names, so a variant the table
        /// omits is a non-exhaustive-patterns error pointing straight at the
        /// list above.
        #[allow(dead_code)]
        fn every_variant_is_sampled(resource: &CairnResource) {
            match resource {
                $(CairnResource::$variant { .. } => ()),+
            }
        }
    };
}

/// Additional execution output shapes for node, task, and thread owners.
pub fn execution_output_variants() -> Vec<ResourceSample> {
    [
        (
            OutputOwner::NodeTerminal {
                project: project(),
                number: 42,
                exec_seq: 1,
                node_id: "builder".into(),
                slug: "smoke".into(),
            },
            RoundTrip::Parser,
        ),
        (
            OutputOwner::TaskTerminal {
                project: project(),
                number: 42,
                exec_seq: 1,
                node_id: "builder".into(),
                task_name: "review".into(),
                slug: "build".into(),
            },
            RoundTrip::Parser,
        ),
        (
            OutputOwner::NodeBatchItem {
                project: project(),
                number: 42,
                exec_seq: 1,
                node_id: "builder".into(),
                request_id: "run-123".into(),
                item: 0,
            },
            RoundTrip::Parser,
        ),
        (
            OutputOwner::TaskBatchItem {
                project: project(),
                number: 42,
                exec_seq: 1,
                node_id: "builder".into(),
                task_name: "review".into(),
                request_id: "run-123".into(),
                item: 0,
            },
            RoundTrip::Parser,
        ),
        (
            OutputOwner::NodeTerminal {
                project: project(),
                number: 0,
                exec_seq: 0,
                node_id: "uri-parity".into(),
                slug: "build".into(),
            },
            RoundTrip::ThreadResolver,
        ),
        (
            OutputOwner::TaskTerminal {
                project: project(),
                number: 0,
                exec_seq: 0,
                node_id: "uri-parity".into(),
                task_name: "review".into(),
                slug: "build".into(),
            },
            RoundTrip::ThreadResolver,
        ),
        (
            OutputOwner::NodeBatchItem {
                project: project(),
                number: 0,
                exec_seq: 0,
                node_id: "uri-parity".into(),
                request_id: "run-123".into(),
                item: 0,
            },
            RoundTrip::ThreadResolver,
        ),
        (
            OutputOwner::TaskBatchItem {
                project: project(),
                number: 0,
                exec_seq: 0,
                node_id: "uri-parity".into(),
                task_name: "review".into(),
                request_id: "run-123".into(),
                item: 0,
            },
            RoundTrip::ThreadResolver,
        ),
    ]
    .into_iter()
    .map(|(owner, round_trip)| ResourceSample {
        resource: CairnResource::ExecutionOutput { owner },
        round_trip,
    })
    .collect()
}

/// Further instances of variants whose fixed words are a closed vocabulary,
/// one per word, so a reader that learns the grammar from samples (the
/// refusal) knows every word at that place and not only the sample's. A pack
/// item's `<kind>` segment is one of the [`crate::LibraryKind`] plurals.
///
/// A node's own tasks collection and a nested task (a task path two
/// generations deep, see [`crate::TASK_PATH_SEPARATOR`]) are further shapes
/// of variants the table samples once.
pub fn vocabulary_instances() -> Vec<CairnResource> {
    let nested = format!("{}/task/probe", task());
    crate::LibraryKind::ALL
        .into_iter()
        .map(|item_kind| CairnResource::PackItem {
            pack_id: "core".to_string(),
            item_kind,
            name: "build".to_string(),
        })
        .chain([
            CairnResource::NodeTasks {
                project: project(),
                number: 42,
                exec_seq: 2,
                node_id: node(),
                task_name: None,
            },
            CairnResource::Task {
                project: project(),
                number: 42,
                exec_seq: 2,
                node_id: node(),
                task_name: nested.clone(),
            },
            CairnResource::NodeTasks {
                project: project(),
                number: 42,
                exec_seq: 2,
                node_id: node(),
                task_name: Some(nested),
            },
        ])
        .chain(
            execution_output_variants()
                .into_iter()
                .map(|sample| sample.resource),
        )
        .collect()
}

fn project() -> String {
    "cairn".to_string()
}

fn thread() -> ThreadHome {
    ThreadHome::top("design-review")
}

fn node() -> String {
    "builder".to_string()
}

fn task() -> String {
    "review-rust".to_string()
}

/// A content-store key, in the 64-hex shape the permalink form validates.
fn content_hash() -> String {
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_string()
}

resource_samples! {
    // ---- Project scope ----
    Project { project: project() } => Parser,
    Projects {} => Parser,
    ProjectSettings { project: project() } => Parser,
    ProjectIssues { project: project() } => Parser,
    ProjectThreads { project: project() } => Parser,
    ProjectMessages { project: project() } => Parser,
    ProjectMessage { project: project(), id: "12".to_string() } => Parser,
    ProjectPosts { project: project() } => Parser,
    ProjectTenets { project: project() } => Parser,
    ProjectTenet { project: project(), key: "3".to_string() } => Parser,
    ProjectCamps { project: project() } => Parser,
    ProjectCamp { project: project(), slug: "rebuild".to_string() } => Parser,
    ProjectCampMembers { project: project(), slug: "base".to_string() } => Parser,
    ProjectCampPosts { project: project(), slug: "rebuild".to_string() } => Parser,
    ProjectPages { project: project() } => Parser,
    ProjectCodemap { project: project() } => Parser,
    ProjectQueue { project: project() } => Parser,
    ProjectMap { project: project() } => Parser,
    ProjectHome { project: project() } => Parser,
    ProjectHeadlines { project: project() } => Parser,
    ProjectNotices { project: project() } => Parser,
    ProjectCheckResults { project: project(), revision: "main".to_string() } => Parser,
    ProjectVcsDiff { project: project() } => Parser,
    ProjectVcsAncestry { project: project() } => Parser,
    ProjectVcsLog { project: project() } => Parser,
    ProjectVcsBlame { project: project() } => Parser,
    ProjectCheckObservation { project: project(), handle: "rust-tests@main".to_string() } => Parser,
    ProjectCheckRequest { project: project(), id: "12".to_string() } => Parser,
    // An input address that looks a batch up by any id it was called by.
    ProjectRequest { project: project(), id: "toolu_01AbCdEfGh".to_string() } => Parser,
    ProjectTerminal { project: project(), slug: "build".to_string() } => Parser,
    ExecutionOutput { owner: OutputOwner::ProjectTerminal { project: project(), slug: "build".into() } } => Parser,
    ProjectBrowser { project: project(), slug: "default".to_string() } => Parser,
    ProjectBrowserNetworkRequest {
        project: project(),
        slug: "default".to_string(),
        request_id: "req-1".to_string(),
    } => Parser,
    ProjectPreviews { project: project() } => Parser,
    ProjectPullRequests { project: project() } => Parser,
    ProjectMetrics { project: project() } => Parser,
    ProjectMetric { project: project(), name: "execution.queue-wait-p95".to_string() } => Parser,
    ProjectSymbols { project: project(), symbol: Some("build_widget".to_string()) } => Parser,
    ProjectReferences { project: project() } => Parser,
    ProjectReference { project: project(), name: "ast-grep".to_string() } => Parser,

    // ---- Attachments: both address forms, both ordinal scopes ----
    ProjectImages { project: project(), scope: AttachmentScopeRef::Issue(42) } => Parser,
    ProjectImage { project: project(), reference: AttachmentRef::Hash(content_hash()) } => Parser,
    ProjectAttachments { project: project(), scope: AttachmentScopeRef::Thread(thread()) } => Parser,
    ProjectAttachment {
        project: project(),
        reference: AttachmentRef::Scoped { scope: AttachmentScopeRef::Project, ordinal: 3 },
    } => Parser,

    // ---- Issues ----
    Issue { project: project(), number: 42 } => Parser,
    IssueMessages { project: project(), number: 42 } => Parser,
    IssueComments { project: project(), number: 42 } => Parser,
    IssueComment { project: project(), number: 42, comment_seq: 3 } => Parser,
    IssueExecutions { project: project(), number: 42 } => Parser,
    IssueExecution { project: project(), number: 42, exec_seq: 2 } => Parser,
    Changed { project: project(), number: 42 } => Parser,
    IssuePreview { project: project(), number: 42 } => Parser,

    // ---- Threads ----
    // The thread itself is the parser's; everything beneath it is the thread
    // resolver's, and `Thread { path }` is the handoff both agree on.
    Thread { project: project(), home: thread(), path: Vec::new() } => Parser,
    ThreadChildren { project: project(), home: thread() } => ThreadResolver,
    ThreadQueue { project: project(), home: thread() } => ThreadResolver,
    ThreadDb { project: project(), home: thread() } => ThreadResolver,
    ThreadDbSchema { project: project(), home: thread() } => ThreadResolver,
    ThreadDbTable { project: project(), home: thread(), table: "attempt log".to_string() } => ThreadResolver,
    // A pk that needs encoding: a space and a `/` must survive the trip.
    ThreadDbRow {
        project: project(),
        home: thread(),
        table: "attempts".to_string(),
        pk: "a b/c".to_string(),
    } => ThreadResolver,
    ThreadServices { project: project(), home: thread() } => ThreadResolver,
    ThreadMetrics { project: project(), home: thread() } => ThreadResolver,
    ThreadService { project: project(), home: thread(), service: "tutor".to_string() } => ThreadResolver,
    ThreadServiceStatus { project: project(), home: thread(), service: "tutor".to_string() } => ThreadResolver,
    ThreadServiceLog { project: project(), home: thread(), service: "tutor".to_string() } => ThreadResolver,
    ThreadQuestions { project: project(), home: thread() } => ThreadResolver,
    ThreadQuestion { project: project(), home: thread(), segment: "q-1".to_string() } => ThreadResolver,

    // ---- Node jobs ----
    Node { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeChat { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeChatRaw { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeChatTurn {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        turn_seq: 3,
    } => Parser,
    NodeChatEvent {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        run_seq: 1,
        event_seq: 7,
    } => Parser,
    NodeArtifact {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        name: Some("plan".to_string()),
    } => Parser,
    NodeDiff { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeRebase { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodePreview { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeMetrics { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeMessages { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeProgress { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeTasks {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: Some(task()),
    } => Parser,
    NodeCalls { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeWakes { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeChecks { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeCheckRequests { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeBatches { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeBatch {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        request_id: "3".to_string(),
    } => Parser,
    TaskBatches { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: "task-1".to_string() } => Parser,
    TaskBatch { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: "task-1".to_string(), request_id: "3".to_string() } => Parser,
    NodeWrite {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        write_id: "toolu_01AbC".to_string(),
    } => Parser,
    TaskWrite { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: "task-1".to_string(), write_id: "call_abc-1".to_string() } => Parser,
    NodeQuestions { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeQuestion {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        segment: "q-1".to_string(),
    } => Parser,
    NodePermissions { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodePermission {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        segment: "perm-1".to_string(),
    } => Parser,
    NodeEras { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodeEra {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        era_seq: 7,
    } => Parser,
    NodePages { project: project(), number: 42, exec_seq: 2, node_id: node() } => Parser,
    NodePage {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        name: "release-board".to_string(),
    } => Parser,
    NodePageLog {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        name: "release-board".to_string(),
    } => Parser,
    NodeSymbols {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        symbol: Some("build_widget".to_string()),
    } => Parser,
    NodeTerminal {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        slug: "smoke".to_string(),
    } => Parser,
    NodeRepl {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        slug: "analysis".to_string(),
    } => Parser,
    NodeBrowser {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        slug: "default".to_string(),
    } => Parser,
    NodeBrowserNetworkRequest {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        slug: "main".to_string(),
        request_id: "req-1".to_string(),
    } => Parser,

    // ---- Sub-agent task jobs ----
    Task { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskChat { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskChatRaw { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskChatTurn {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        turn_seq: 2,
    } => Parser,
    TaskChatEvent {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        run_seq: 1,
        event_seq: 5,
    } => Parser,
    TaskArtifact {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        name: Some("return".to_string()),
    } => Parser,
    TaskMessages { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskChecks { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskCheckRequests { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskPermissions { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskPermission {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        segment: "perm-1".to_string(),
    } => Parser,
    TaskQuestions { project: project(), number: 42, exec_seq: 2, node_id: node(), task_name: task() } => Parser,
    TaskQuestion {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        segment: "q-1".to_string(),
    } => Parser,
    TaskTerminal {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        slug: "build".to_string(),
    } => Parser,
    TaskBrowser {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        slug: "default".to_string(),
    } => Parser,
    TaskBrowserNetworkRequest {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: task(),
        slug: "main".to_string(),
        request_id: "req-1".to_string(),
    } => Parser,

    // ---- Job-shaped, addressed from either a node or a task ----
    JobTodos {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: Some(task()),
    } => Parser,
    HomeFeed {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: None,
    } => Parser,
    JobSearch {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: None,
    } => Parser,
    NodeSearches {
        project: project(),
        number: 42,
        exec_seq: 2,
        node_id: node(),
        task_name: Some(task()),
    } => Parser,

    // ---- Contextual registries ----
    Packs {} => Parser,
    Pack { pack_id: "starter".to_string() } => Parser,
    PackItem {
        pack_id: "core".to_string(),
        item_kind: crate::LibraryKind::Recipe,
        name: "build".to_string(),
    } => Parser,
    Skills {} => Parser,
    Skill { skill_id: "testing".to_string(), path: vec!["SKILL.md".to_string()] } => Parser,
    ProjectSkills { project: project() } => Parser,
    ProjectSkill {
        project: project(),
        skill_id: "testing".to_string(),
        path: vec!["SKILL.md".to_string()],
    } => Parser,
    Recipes {} => Parser,
    Recipe { recipe_id: "build".to_string() } => Parser,
    ProjectRecipes { project: project() } => Parser,
    ProjectRecipe { project: project(), recipe_id: "build".to_string() } => Parser,
    Workflows {} => Parser,
    Workflow { workflow_id: "triage".to_string() } => Parser,
    ProjectWorkflows { project: project() } => Parser,
    ProjectWorkflow { project: project(), workflow_id: "triage".to_string() } => Parser,
    ProjectServices { project: project() } => Parser,
    ProjectService { project: project(), service: "echo".to_string() } => Parser,
    ProjectServiceStatus { project: project(), service: "echo".to_string() } => Parser,
    ProjectServiceLog { project: project(), service: "echo".to_string() } => Parser,
    ProjectPublish { project: project() } => Parser,
    ProjectPublication { project: project(), id: "pub-1".to_string() } => Parser,
    ProjectPublicationLegLog { project: project(), id: "pub-1".to_string(), target: "x86_64-unknown-linux-gnu".to_string(), leg: "build".to_string() } => Parser,
    Routes {} => Parser,
    Route { route_id: "inbox".to_string() } => Parser,
    RouteHistory { route_id: "inbox".to_string() } => Parser,
    RouteHistoryEntry { route_id: "inbox".to_string(), seq: 5 } => Parser,
    ProjectRoutes { project: project() } => Parser,
    ProjectRoute { project: project(), route_id: "inbox".to_string() } => Parser,
    ProjectRouteHistory { project: project(), route_id: "inbox".to_string() } => Parser,
    ProjectRouteHistoryEntry {
        project: project(),
        route_id: "inbox".to_string(),
        seq: 5,
    } => Parser,
    ProjectEvents { project: project() } => Parser,
    ProjectEvent { project: project(), id: 4812 } => Parser,
    ProjectEventEndpoints { project: project() } => Parser,
    ProjectEventEndpoint { project: project(), name: "bugs".to_string() } => Parser,
    ProjectEventDelivery { project: project(), name: "bugs".to_string(), id: 12 } => Parser,
    WorkspaceEvents {} => Parser,
    WorkspaceEvent { id: 4812 } => Parser,
    Responses {} => Parser,
    Response { response_id: "summarize".to_string() } => Parser,
    ResponseHistory { response_id: "summarize".to_string() } => Parser,
    ResponseHistoryEntry { response_id: "summarize".to_string(), seq: 5 } => Parser,
    ProjectResponses { project: project() } => Parser,
    ProjectResponse { project: project(), response_id: "summarize".to_string() } => Parser,
    ProjectResponseHistory { project: project(), response_id: "summarize".to_string() } => Parser,
    ProjectResponseHistoryEntry {
        project: project(),
        response_id: "summarize".to_string(),
        seq: 5,
    } => Parser,
    Agents {} => Parser,
    Agent { agent_id: "build".to_string() } => Parser,
    ProjectAgents { project: project() } => Parser,
    ProjectAgent { project: project(), agent_id: "build".to_string() } => Parser,
    Actions {} => Parser,
    Action { action_id: "deploy".to_string() } => Parser,
    ProjectActions { project: project() } => Parser,
    ProjectAction { project: project(), action_id: "deploy".to_string() } => Parser,
    Labels {} => Parser,
    Label { label_id: "bug".to_string() } => Parser,

    // ---- Workspace singletons and the fleet ----
    Posts {} => Parser,
    Post { id: 12 } => Parser,
    PostComment { post_id: 12, comment_id: 3 } => Parser,
    Settings {} => Parser,
    Db {} => Parser,
    DbTable { table: "issues".to_string() } => Parser,
    DbRow { table: "issues".to_string(), pk: "a b/c".to_string() } => Parser,
    Dev {} => Parser,
    DevDb {} => Parser,
    DevPid {} => Parser,
    DevLaunchTicket {} => Parser,
    Logs {} => Parser,
    Channels {} => Parser,
    ChannelsProvider { provider: "discord".to_string() } => Parser,
    ChannelsConversation {
        provider: "discord".to_string(),
        path: vec!["cairn".to_string(), "channels".to_string()],
    } => Parser,
    ProjectEventFeedback { project: "cairn".to_string() } => Parser,
    Operator {} => Parser,
    OperatorMessage { id: "12".to_string() } => Parser,
    Executors {} => Parser,
    Executor { name: "mac-mini".to_string() } => Parser,
    ExecutorLease { name: "mac-mini".to_string() } => Parser,
    Requests {} => Parser,
    Request { id: "12".to_string() } => Parser,
    Grants {} => Parser,
    Grant { id: "grant-1".to_string() } => Parser,
    Models {} => Parser,
    ModelsCatalog {} => Parser,
    ModelsDecide {} => Parser,
    ModelsEmbed {} => Parser,
    ModelsComplete {} => Parser,
    ModelsImage {} => Parser,
    ModelsSpeak {} => Parser,
    ModelsAccounts {} => Parser,
    ModelsAccount { id: "acc_7b58857c-d1db".to_string() } => Parser,
    ModelsUsage {} => Parser,
    ModelsSpend {} => Parser,
    ModelsLadder {} => Parser,
    ModelsSelection {} => Parser,
    ModelsEmbeddings {} => Parser,
    ModelsSessions {} => Parser,
    ModelsSession { id: "954588b6-c77d-47e6-b466-b48841cc52cb".to_string() } => Parser,
    ModelsClients {} => Parser,
    ModelsClient { id: "cli_0011223344556677".to_string() } => Parser,
    ModelsClientMessages { id: "cli_0011223344556677".to_string() } => Parser,
    Inference {} => Parser,
    InferenceProfiles {} => Parser,
    InferenceDeployments {} => Parser,
    InferenceDeployment { id: "dsv4f-tp2".to_string() } => Parser,
    InferencePools {} => Parser,
    InferenceRequests {} => Parser,
    InferenceModels {} => Parser,
    InferenceModel { name: "Qwen/Qwen3-Embedding-4B".to_string() } => Parser,
    InferenceProfile { id: "qwen3-embedding-4b-q8_0-llamacpp-x1".to_string() } => Parser,
    InferenceVerifications {} => Parser,
    InferenceVerification { id: "4f0c1a2b-0000-4000-8000-000000000001".to_string() } => Parser,
    InferenceModelFiles { name: "Qwen/Qwen3-Embedding-4B".to_string() } => Parser,
    InferencePoolHardware { pool: "bginf-sp1+bginf-sp2".to_string() } => Parser,
    InferenceFit {} => Parser,
    InferenceTemplates {} => Parser,
    InferenceTemplate { id: "llamacpp-cuda".to_string() } => Parser,
    InferenceGenerations {} => Parser,
    InferenceGeneration { id: "4f0c1a2b-0000-4000-8000-000000000002".to_string() } => Parser,
    InferenceRuns {} => Parser,
    InferenceRun { id: 7 } => Parser,
    Bug {} => Parser,
    Rebuilds {} => Parser,
    Rebuild { id: "rebuild-1".to_string() } => Parser,
    Reporters {} => Parser,
    Reporter { name: "main-cadence".to_string() } => Parser,
    Help {} => Parser,
    SearchWeb {} => Parser,
    WorkspaceSearch {} => Parser,
    StoredSearch { id: 42 } => Parser,
    Searches {} => Parser,
    ProjectSearch { project: project() } => Parser,
    Mcp { server: Some("turso".to_string()), resource: Some("execute_query".to_string()) } => Parser,
}
