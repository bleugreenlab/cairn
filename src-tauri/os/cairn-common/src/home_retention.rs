//! Every directory Cairn writes under its home, and the retention rule that
//! bounds it.
//!
//! Tenet cairn://p/cairn/tenets/1446: every directory Cairn writes under its
//! home has a retention rule its writer enforces, and bytes the sweep measures
//! that no rule can reclaim are filed by name. This registry is that contract
//! for the filesystem, in the shape `TABLE_RETENTION` (cairn-db's
//! `storage::retention`) gives it for tables: one line per top-level entry,
//! naming the writer, the thread that owns it, and the rule. A writer with no
//! rule yet is [`HomeRule::Undecided`] and names the issue that will give it
//! one, so its absence is a recorded obligation rather than a silence.
//!
//! Three readers hold the registry to the code and the code to the registry:
//!
//! - the executor's categorized walk (`cairn-exec`'s storage accounting)
//!   classifies every top-level entry it prices here, and names the ones at or
//!   above [`UNRECLAIMABLE_THRESHOLD_BYTES`] that are unclaimed or undecided;
//! - this module's tests pin that a production-shaped home is fully claimed and
//!   that the registry is well formed (`home_retention::tests`, run by rust-tests);
//! - a source scan (in the `source-scans` lane) refuses a literal joined onto a
//!   home root whose first component is not registered here, so a new writer
//!   cannot be born without a line.
//!
//! The registry describes the default layout, where the build root is the home.
//! When a build root is configured apart, the home's own derived entries
//! ([`FORMER_BUILD_ROOT_ENTRIES`]) are a former build root's, which no ladder
//! rung reaches; the walk prices them as such and `cairn-exec`'s
//! `build_root_retirement` retires them (cairn/6762).

use std::path::{Path, PathBuf};

/// How large an unclaimed or undecided entry must be before the walk names it
/// as an unreclaimable holding. Small enough to catch a writer early, large
/// enough that a stray lock file or a Finder `.DS_Store` never raises one.
pub const UNRECLAIMABLE_THRESHOLD_BYTES: u64 = 1024 * 1024 * 1024;

/// How many unreclaimable holdings one walk reports by name. The true count
/// travels beside the bounded list.
pub const UNRECLAIMABLE_LIMIT: usize = 16;

/// The home entries that are a former build root's when the build root is
/// configured apart from the home: everything [`crate::executor_paths::ExecutorPaths`]
/// derives from the build root, other than the scratch trees (which the home
/// keeps for its own machine-authority cells), and the legacy `warm-caches/`.
///
/// The one inventory of a root's derived state: the storage walk prices these
/// as a former root's, and `cairn-exec`'s `build_root_retirement` retires
/// exactly these (plus a separate root's own cache home), so the two cannot
/// disagree about what a former root holds.
///
/// `rebuilds/` is deliberately absent: under a build root it holds the release
/// tree, which the next rebuild moves to the new root itself
/// (`placeReleaseTree` in scripts/rebuild-lib.ts), and retiring it first would
/// throw away its warm target.
pub const FORMER_BUILD_ROOT_ENTRIES: &[&str] = &[
    crate::runtime::BUILD_SLOTS_DIR,
    crate::executor_paths::MANAGED_OBJECTS_DIR,
    crate::executor_paths::PACK_SCRATCH_DIR,
    crate::executor_paths::OBJECT_MIRROR_DIR,
    crate::executor_paths::DEPENDENCY_CATALOG_DIR,
    crate::executor_paths::TOOL_CACHE_DIR,
    WARM_CACHES_DIR,
];

/// A cache directory an older executor wrote under its build root. Nothing
/// writes it now; a former root's copy is retired with the rest.
pub const WARM_CACHES_DIR: &str = "warm-caches";

pub const EXECUTION_OUTPUTS_DIR: &str = "execution-outputs";
pub const LEGACY_TERMINAL_OUTPUT_DIR: &str = "terminal-output";

/// The S3 storage backend's local read cache: disposable, refetched from the
/// bucket, and never the archive.
pub const BLOB_CACHE_DIR: &str = "blob-cache";

/// The local blob backend's `buckets/` namespace: the content-addressed bytes
/// of thread-owned buckets, never the archive and never `blob-cache`.
pub const BUCKET_BLOBS_DIR: &str = "bucket-blobs";

/// What bounds an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HomeRule {
    /// Removed once older than a fixed age.
    Window {
        max_age_secs: u64,
        enforcer: &'static str,
    },
    /// Held under a byte budget its enforcer reclaims down to.
    Budget { enforcer: &'static str },
    /// Removed with the thing it belongs to.
    Lifecycle {
        keyed_on: &'static str,
        enforcer: &'static str,
    },
    /// Tiered or evicted row by row (the database and its archive).
    Tiered { enforcer: &'static str },
    /// Rebuildable from, and bounded by, another entry.
    Derived { of: &'static str },
    /// Rewritten in place: a refresh replaces what was there.
    Replaced { enforcer: &'static str },
    /// One small piece of machine or process state, rewritten in place.
    Singleton(&'static str),
    /// Authored by the operator or by configuration, and removed with its
    /// declaration or by hand.
    Authored(&'static str),
    /// A retired layout; a one-time cleanup removes what is left.
    Legacy { cleanup: &'static str },
    /// No rule yet. Names the issue that will give it one, as a
    /// `cairn://p/<project>/<number>` URI.
    Undecided { issue: &'static str },
}

impl HomeRule {
    /// The issue an undecided entry names.
    pub fn issue(&self) -> Option<&'static str> {
        match self {
            Self::Undecided { issue } => Some(issue),
            _ => None,
        }
    }
}

/// How an entry's name matches what is on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HomeEntryShape {
    File,
    Dir,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HomeEntry {
    pub name: &'static str,
    pub shape: HomeEntryShape,
    /// The code that creates it.
    pub writer: &'static str,
    /// The thread that owns its rule, as a label: the registry ships in the
    /// product, and another workspace has no such thread to address.
    pub owner: &'static str,
    pub rule: HomeRule,
    /// Entries one level down whose rule differs from this one's.
    pub children: &'static [HomeEntry],
}

impl HomeEntry {
    /// This entry's path under `home`.
    pub fn join(&self, home: &Path) -> PathBuf {
        home.join(self.name)
    }
}

const fn entry(
    name: &'static str,
    shape: HomeEntryShape,
    writer: &'static str,
    owner: &'static str,
    rule: HomeRule,
) -> HomeEntry {
    HomeEntry {
        name,
        shape,
        writer,
        owner,
        rule,
        children: &[],
    }
}

const fn dir(
    name: &'static str,
    writer: &'static str,
    owner: &'static str,
    rule: HomeRule,
) -> HomeEntry {
    entry(name, HomeEntryShape::Dir, writer, owner, rule)
}

const fn file(
    name: &'static str,
    writer: &'static str,
    owner: &'static str,
    rule: HomeRule,
) -> HomeEntry {
    entry(name, HomeEntryShape::File, writer, owner, rule)
}

const DAY_SECS: u64 = 24 * 60 * 60;

use HomeRule::{
    Authored, Budget, Derived, Legacy, Lifecycle, Replaced, Singleton, Tiered, Undecided, Window,
};

const BUILD_SLOTS_CHILDREN: &[HomeEntry] = &[
    dir(
        crate::executor_paths::AUTHORITY_DIR,
        "cairn-exec machine authority",
        "execution",
        Singleton("generation lock, owner record, cell epochs, storage-state.json"),
    ),
    dir(
        ".root-migrations",
        "cairn-exec build-root migration",
        "execution",
        Singleton("one marker per completed migration"),
    ),
    dir(
        ".compile-cache-probe",
        "cairn-core build_services compile-cache probe",
        "execution",
        Replaced {
            enforcer: "the probe reuses its one target",
        },
    ),
];

const TMP_CHILDREN: &[HomeEntry] = &[dir(
    "codex-login",
    "the Codex sign-in flow",
    "models",
    Lifecycle {
        keyed_on: "the sign-in",
        enforcer: "signin::codex removes its CODEX_HOME when the sign-in settles",
    },
)];

const REBUILDS_CHILDREN: &[HomeEntry] = &[
    dir(
        "tree",
        "scripts/rebuild-lib.ts release tree, or its link when the build root is another \
         volume and the tree lives at {buildRoot}/rebuilds/tree (placeReleaseTree moves it)",
        "devops",
        Budget {
            enforcer:
                "a verified rebuild's pruneReleaseTarget (scripts/rebuild-lib.ts): cargo units \
                       its build did not use go past 7 days, then oldest first above 20 GiB, \
                       and the target resets above 32 GiB",
        },
    ),
    dir(
        "tree.lock",
        "scripts/rebuild-lib.ts lockReleaseTree",
        "devops",
        Singleton("the release tree's holder lock"),
    ),
];

const INFERENCE_CHILDREN: &[HomeEntry] = &[
    dir(
        "engine-pins",
        "cairn-core inference_pins (the orchestrator's followed engine pins)",
        "models",
        Replaced {
            enforcer: "each follow replaces the last pin file that validated",
        },
    ),
    dir(
        crate::executor_paths::INFERENCE_SOURCES_DIR,
        "cairn-inference render: container ranks' pinned source checkouts",
        "models",
        Undecided {
            issue: "cairn://p/cairn/8359",
        },
    ),
];

/// How a Claude transcript store is bounded: the managed accounts' shared one
/// and the API-key home's are held to the same rule by the same pass.
const CLAUDE_TRANSCRIPT_RULE: HomeRule = Lifecycle {
    keyed_on: "the Cairn session whose backend_id names the transcript",
    enforcer: "cairn-core backends::claude_transcript_retention: rotation closures at once, \
               resolution closures after REOPEN_GRACE (14 d), orphans after 7 d; never an \
               open session; the CLI's own cleanupPeriodDays raised to 3650 \
               (cairn-models claude::settings)",
};

const CLAUDE_PROFILES_CHILDREN: &[HomeEntry] = &[dir(
    crate::claude_stores::CLAUDE_TRANSCRIPTS_DIR,
    "the Claude CLI",
    "harness",
    CLAUDE_TRANSCRIPT_RULE,
)];

const CLAUDE_API_KEY_CHILDREN: &[HomeEntry] = &[dir(
    crate::claude_stores::CLAUDE_PROJECTS_DIR,
    "the Claude CLI",
    "harness",
    CLAUDE_TRANSCRIPT_RULE,
)];

/// Every top-level entry Cairn writes under its home.
pub const HOME_RETENTION: &[HomeEntry] = &[
    dir(
        "agy-profiles",
        "cairn-models session::agy::launch::create_isolated_home",
        "models",
        Lifecycle {
            keyed_on: "the isolated Antigravity account or staged sign-in",
            enforcer: "cairn-core orchestrator::agy_profiles journals and retries cleanup of \
                       abandoned staging homes and removed accounts",
        },
    ),
    // Executor state: cells, caches, scratch.
    HomeEntry {
        children: BUILD_SLOTS_CHILDREN,
        ..dir(
            crate::runtime::BUILD_SLOTS_DIR,
            "cairn-exec cells",
            "execution",
            Budget {
                enforcer: "cairn-exec storage ladder (idle retention, retired-cell rungs); \
                           quarantines and discards held for QUARANTINE_FORENSIC_WINDOW_MS",
            },
        )
    },
    dir(
        EXECUTION_OUTPUTS_DIR,
        "cairn-core execution output captures",
        "execution",
        Budget {
            enforcer: "execution_outputs::prune (oldest settled unpinned files first)",
        },
    ),
    dir(
        LEGACY_TERMINAL_OUTPUT_DIR,
        "retired terminal capture files",
        "execution",
        Legacy {
            cleanup: "execution_outputs drains registered captures before retiring the directory",
        },
    ),
    dir(
        "retained-results",
        "cairn-exec result_retention::RetainedResults",
        "execution",
        Budget {
            enforcer: "retention_bound_bytes with oldest-first eviction, ResultAck and removal; \
                       startup replay reclaims interrupted transactions",
        },
    ),
    dir(
        crate::executor_paths::MANAGED_OBJECTS_DIR,
        "cairn-exec managed object cache",
        "execution",
        Budget {
            enforcer: "sweep_managed_cache_budget (80 GiB, least recently used first)",
        },
    ),
    dir(
        crate::executor_paths::PACK_SCRATCH_DIR,
        "cairn-exec pack validation scratch beside the managed objects",
        "execution",
        Window {
            max_age_secs: DAY_SECS,
            enforcer: "cleanup_pack_scratch in the storage sweep (DEFAULT_TEMP_MAX_AGE)",
        },
    ),
    dir(
        crate::executor_paths::OBJECT_MIRROR_DIR,
        "cairn-exec object_mirror: an assigned mirror's replica store and pack cache",
        "execution",
        Budget {
            enforcer: "ObjectMirror trims the store to its assigned cap (at most a tenth of the \
                       build volume); under pressure try_reclaim drops the idle pack cache, then \
                       replica packs; revocation and discard_inactive remove the whole tree",
        },
    ),
    dir(
        crate::executor_paths::OBJECT_PLANE_DIR,
        "cairn-exec object_proof::load_or_create",
        "execution",
        Singleton("the executor's object-plane proof key, written once when absent"),
    ),
    dir(
        crate::executor_paths::DEPENDENCY_CATALOG_DIR,
        "cairn-exec dependency catalog",
        "execution",
        Budget {
            enforcer: "prune_inactive_generations and the catalog-staging rung",
        },
    ),
    dir(
        crate::executor_paths::TOOL_CACHE_DIR,
        "cairn-exec tool cache, written by fenced setup steps through CAIRN_TOOL_CACHE",
        "execution",
        Budget {
            enforcer: "cairn-exec storage::tool_cache sweep_tool_cache on every storage sweep: \
                       superseded versioned builds, entries idle 7 days, then least recently \
                       used past 16 GiB or the pressure ask; never inside the 1-hour active \
                       window or while a process holds it",
        },
    ),
    dir(
        crate::executor_paths::CACHE_HOME_DIR,
        "external build caches under a build root",
        "execution",
        Budget {
            enforcer: "the external managed cache roots' reclamation",
        },
    ),
    HomeEntry {
        children: TMP_CHILDREN,
        ..dir(
            crate::executor_paths::SCRATCH_TREES_DIR,
            "cairn-exec cell scratch and node scratch replicas",
            "execution",
            Window {
                max_age_secs: DAY_SECS,
                enforcer:
                    "cairn-exec temporary-tree sweep (DEFAULT_TEMP_MAX_AGE) and scratch release",
            },
        )
    },
    dir(
        WARM_CACHES_DIR,
        "none in production code",
        "execution",
        Undecided {
            issue: "cairn://p/cairn/7019",
        },
    ),
    dir(
        "scratch",
        "cairn-core scratch residences",
        "performance",
        Window {
            max_age_secs: 7 * DAY_SECS,
            enforcer: "scratch::residences remove_quiet_unowned",
        },
    ),
    dir(
        "node-scratch-store",
        "cairn-core node_scratch::store",
        "performance",
        Lifecycle {
            keyed_on: "the node scratch",
            enforcer: "node_scratch::store::delete when the node closes; .uploads/ write-back staging by its expiry and ObjectPlaneState::reclaim_orphaned_uploads at startup",
        },
    ),
    // The orchestrator's database and its derivatives. Exact names: a
    // `cairn.db.backup` beside them is nothing TABLE_RETENTION can evict.
    file(
        crate::paths::RUNNER_DB_FILENAME,
        "the orchestrator database",
        "performance",
        Tiered {
            enforcer: "TABLE_RETENTION and the tiering of tenet 1303",
        },
    ),
    file(
        "cairn.db-wal",
        "the orchestrator database's write-ahead log",
        "performance",
        Derived { of: "cairn.db" },
    ),
    file(
        "cairn.db-log",
        "the orchestrator database's log",
        "performance",
        Derived { of: "cairn.db" },
    ),
    file(
        "cairn.search",
        "the orchestrator search index",
        "performance",
        Derived { of: "cairn.db" },
    ),
    dir(
        "archive",
        "cairn-db archival packs",
        "performance",
        Tiered {
            enforcer: "the archive pack catalog; with storage.backend s3, drained to the remote \
                       by archival::remote_migration",
        },
    ),
    dir(
        BLOB_CACHE_DIR,
        "cairn-storage TieredContentStore: the S3 backend's local read cache",
        "storage",
        Budget {
            enforcer: "TieredContentStore's LRU under storage.backend.localCacheMaxBytes \
                       (default 1 GiB, at most 1 TiB); disposable, refetched from the remote",
        },
    ),
    dir(
        BUCKET_BLOBS_DIR,
        "cairn-core buckets",
        "storage",
        Lifecycle {
            keyed_on: "the bucket bindings and unexpired upload leases that name a blob",
            enforcer: "buckets::gc",
        },
    ),
    dir(
        "backup-staging",
        "cairn-core backup passes: a cairn.db clone and its compacted copy, jj segments",
        "storage",
        Lifecycle {
            keyed_on: "one backup pass",
            enforcer: "cairn-core backup removes each pass's directory when it ends and \
                       wipes the whole entry when its scheduler starts",
        },
    ),
    dir(
        "backup-state",
        "cairn-core backup: each project's newest jj backup index",
        "storage",
        Replaced {
            enforcer: "each committed jj backup rewrites its project's index; a missing one \
                       is rebuilt from the remote copy",
        },
    ),
    dir(
        "jj-stores",
        "cairn-vcs jj stores",
        "performance",
        Undecided {
            issue: "cairn://p/cairn/6757",
        },
    ),
    dir(
        "jj",
        "cairn-vcs managed jj config",
        "performance",
        Singleton("jj/config.toml, rewritten in place"),
    ),
    dir(
        "object-fetch-scratch",
        "cairn-core runner object fetches: spools/ for each build's listing and candidate packs, packs/ for the fetch coalescer's completed builds (cairn-object-serve)",
        "execution",
        Window {
            max_age_secs: DAY_SECS,
            enforcer: "spools/: each build removes its spool and reclaim_stale_fetch_scratch sweeps spools/ at the next build; packs/: the coalescer evicts past its 2 GiB cap and 15-minute idle TTL and wipes packs/ at startup",
        },
    ),
    dir(
        "object-upload-staging",
        "cairn-transport object uploads, ObjectPlane::stage_delta",
        "performance",
        Window {
            max_age_secs: 60 * 60,
            enforcer: "staged receipts expire in memory; ObjectPlaneState::reclaim_orphaned_uploads at startup and each staging reclaims files past that",
        },
    ),
    dir(
        "state",
        "thread databases (paths::thread_db_dir)",
        "harness",
        Lifecycle {
            keyed_on: "the thread",
            enforcer: "threads::cairn_core_base::threads::store::remove",
        },
    ),
    // Logs.
    dir(
        "logs",
        "every Cairn process's JSONL log",
        "devops",
        Window {
            max_age_secs: 7 * DAY_SECS,
            enforcer: "logging housekeeping (logRetentionDays, default 7)",
        },
    ),
    // The runner service's launchd logs, by their exact names: only the
    // stderr stream and its one archive are rotated.
    file(
        "orch.err.log",
        "launchd's capture of the runner's stderr (service::runner_stderr_log)",
        "devops",
        Budget {
            enforcer: "cairn-orch rotate_stderr_log_past (size cap, archived to .1)",
        },
    ),
    file(
        "orch.err.log.1",
        "cairn-orch rotate_stderr_log_past",
        "devops",
        Replaced {
            enforcer: "each rotation overwrites the one archive",
        },
    ),
    file(
        "orch.out.log",
        "launchd's capture of the runner's stdout",
        "devops",
        Undecided {
            issue: "cairn://p/cairn/7046",
        },
    ),
    // Builds of Cairn itself.
    HomeEntry {
        children: REBUILDS_CHILDREN,
        ..dir(
            "rebuilds",
            "cairn-core rebuilds, scripts/rebuild*.ts",
            "devops",
            Lifecycle {
                keyed_on: "the rebuild attempt",
                enforcer: "rebuild retention (cairn/6760)",
            },
        )
    },
    dir(
        "backups",
        "scripts/rebuild.ts app backups",
        "devops",
        Replaced {
            enforcer: "a verified rebuild prunes earlier rebuilds' backups (staleBackups)",
        },
    ),
    dir(
        "executor-artifacts",
        "cairn-orch executor distribution",
        "execution",
        Lifecycle {
            keyed_on: "executor protocol (current and predecessor) and machine-service selection",
            enforcer: "cairn-orch executor_distribution retention",
        },
    ),
    dir(
        "turn-checks",
        "cairn-core turn-end check logs",
        "devops",
        Undecided {
            issue: "cairn://p/cairn/7025",
        },
    ),
    dir(
        "publications",
        "cairn-core publication leg logs",
        "devops",
        Undecided {
            issue: "cairn://p/cairn/7152",
        },
    ),
    dir(
        "check-slices",
        "cairn-core impact slices",
        "devops",
        Lifecycle {
            keyed_on: "the check slice",
            enforcer: "impact_slice removes its scratch on drop",
        },
    ),
    dir(
        "uv-cache",
        "cairn-platform uv_cache_dir",
        "devops",
        Undecided {
            issue: "cairn://p/cairn/7024",
        },
    ),
    dir(
        "bin",
        "CLI refresh and tool shims",
        "devops",
        Replaced {
            enforcer: "cli_refresh replaces in place",
        },
    ),
    dir(
        "tools",
        "managed tool installs",
        "devops",
        Replaced {
            enforcer: "tool_refresh sweep_trees",
        },
    ),
    dir(
        "runtime",
        "bundled runtimes (page-render)",
        "devops",
        Replaced {
            enforcer: "installed over in place",
        },
    ),
    dir(
        "shell_integration",
        "cairn-core shell integration scripts",
        "devops",
        Replaced {
            enforcer: "rewritten at startup",
        },
    ),
    // Providers and accounts.
    dir(
        "codex",
        "Cairn's CODEX_HOME and the Codex child",
        "providers",
        Lifecycle {
            keyed_on: "the session, 30 days idle",
            enforcer: "cairn-models session::codex::retention (cairn/6758)",
        },
    ),
    HomeEntry {
        children: CLAUDE_PROFILES_CHILDREN,
        ..dir(
            crate::claude_stores::CLAUDE_PROFILES_DIR,
            "claude_home per-account homes",
            "models",
            Singleton("one small home per account"),
        )
    },
    HomeEntry {
        children: CLAUDE_API_KEY_CHILDREN,
        ..dir(
            crate::claude_stores::CLAUDE_API_KEY_HOME_DIR,
            "cairn-models claude::api_key, the home every API-key Claude launch runs in",
            "models",
            Singleton("one small home shared by every API-key account"),
        )
    },
    dir(
        "credential-leases",
        "cairn-credentials refresh leases",
        "models",
        Singleton("one lock file per credential scope"),
    ),
    // The executor's inference directory in the default layout. Under a
    // separate build root it moves there (`ExecutorPaths::inference_dir`), and
    // the same pass prunes what is left here, never `engine-pins/`.
    HomeEntry {
        children: INFERENCE_CHILDREN,
        ..dir(
            crate::executor_paths::INFERENCE_DIR,
            "cairn-exec inference deployments and the scripts cairn-inference renders for them",
            "models",
            Lifecycle {
                keyed_on: "the native server, deployment command or runtime, kept a day after it was last used",
                enforcer: "cairn-exec inference_retention (Deployments::retain, hourly)",
            },
        )
    },
    dir(
        "blob-server",
        "cairn-exec blob_server: the self-signed identity LAN peers pin to pull weight files",
        "execution",
        Singleton("one certificate and key, kept for the life of the home"),
    ),
    dir(
        "voice",
        "cairn-core voice installer engines",
        "voice",
        Replaced {
            enforcer: "the voice installer replaces a component in place",
        },
    ),
    dir(
        "models",
        "cairn-core voice installer model artifacts",
        "voice",
        Replaced {
            enforcer: "the voice installer replaces a component in place",
        },
    ),
    file(
        "voice-components.json",
        "cairn-core voice installer manifest",
        "voice",
        Singleton("the installed-components manifest"),
    ),
    dir(
        crate::imports::IMPORTS_ROOT_DIR,
        "desktop attachment imports",
        "chat-ux",
        Window {
            max_age_secs: crate::imports::IMPORT_TTL.as_secs(),
            enforcer: "the desktop's sweep_stale_imports",
        },
    ),
    // Configuration: the workspace config repository and what it holds.
    dir(
        ".git",
        "the workspace config repository",
        "performance",
        Authored("the workspace config history"),
    ),
    file(
        ".gitignore",
        "workspace::repo::ensure_gitignore",
        "performance",
        Singleton("rewritten to the canonical ignore list"),
    ),
    file(
        "AGENTS.md",
        "the operator",
        "performance",
        Authored("workspace instructions"),
    ),
    file(
        "settings.yaml",
        "cairn-config settings",
        "performance",
        Authored("workspace settings"),
    ),
    file(
        "keybinds.json",
        "cairn-core keybinds",
        "performance",
        Authored("keybindings"),
    ),
    file(
        "credentials.yaml",
        "cairn-credentials store",
        "models",
        Authored("stored credentials"),
    ),
    file(
        "secrets.sealed",
        "cairn-secret-store",
        "identity",
        Authored("sealed secrets; a reset after a lost key keeps the old file beside it as secrets.sealed.orphaned-<time>, and a restore over a store keeps the replaced file as secrets.sealed.replaced-<time>; both are the operator's to delete"),
    ),
    file(
        "mcp_tools.json",
        "cairn-core MCP tool catalog",
        "performance",
        Singleton("the discovered tool catalog"),
    ),
    file(
        "hook-settings.json",
        "cairn-core memory hooks",
        "performance",
        Singleton("rewritten in place"),
    ),
    file(
        "tier-grid.retired.yaml",
        "cairn-config settings migration",
        "performance",
        Singleton("the retired tier grid, written once"),
    ),
    dir(
        "references",
        "cairn-core references",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "packs",
        "cairn-packs installs",
        "performance",
        Authored("removed when the pack is uninstalled"),
    ),
    dir(
        "plugin-data",
        "cairn-packs agent plugin runtimes",
        "performance",
        Authored("one directory per installed pack"),
    ),
    dir(
        "library",
        "cairn-packs library index cache",
        "performance",
        Replaced {
            enforcer: "each refresh replaces its source's verified index",
        },
    ),
    dir(
        "agents",
        "workspace agents",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "recipes",
        "workspace recipes",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "skills",
        "workspace skills",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "workflows",
        "workspace workflows",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "routes",
        "workspace routes",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "responses",
        "workspace responses",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "services",
        "workspace MCP services",
        "performance",
        Authored("removed with their declaration"),
    ),
    dir(
        "teams",
        "team workspaces",
        "identity",
        Authored("removed when the team is left"),
    ),
    dir(
        "served-api",
        "the served API's client keys",
        "models",
        Authored("one key per client"),
    ),
    // Machine and process singletons.
    file(
        "build-slot-residency-routes.json",
        "cairn-core orchestrator",
        "execution",
        Singleton("rewritten in place"),
    ),
    file(
        "keychain-read-health.json",
        "cairn-core keychain reads",
        "models",
        Singleton("rewritten in place"),
    ),
    file(
        crate::auth::MCP_SECRET_FILE,
        "cairn-common auth",
        "security",
        Singleton("the MCP callback secret"),
    ),
    // Spelled out rather than through `auth`'s constant: the registry names
    // the file and never reaches its value, and the operator-credential reach
    // audit (`cairn-core` `mcp::auth`) counts every file naming that constant.
    file(
        "operator_auth_secret",
        "cairn-common auth",
        "security",
        Singleton("the operator secret"),
    ),
    file(
        "orch.lock",
        "cairn-orch single owner",
        "execution",
        Singleton("the runner's owner lock"),
    ),
    dir(
        "executor-listener",
        "cairn-transport executor listener",
        "execution",
        Singleton("the listener certificate"),
    ),
    dir(
        "external-gui-tls",
        "cairn-transport listener_identity::ensure_gui_identity, one identity per \
         CAIRN_EXTERNAL_GUI_TLS_GENERATION",
        "identity",
        Singleton(
            "the remote GUI listener's TLS private key and certificate: machine-bound secret \
             material, never copied into an export, backup, preview seed or migration bundle; \
             a lost identity is regenerated and enrolled clients re-pin through enrollment",
        ),
    ),
    dir(
        "external-gui",
        "the remote GUI bundle publisher; cairn-transport external_gui serves its \
         bundle-manifest.json",
        "ui",
        Replaced {
            enforcer: "each published remote GUI bundle replaces its manifest; machine-local \
                       and regenerable, never exported, backed up, seeded or migrated",
        },
    ),
    file(
        "executor_id",
        "cairn-exec",
        "execution",
        Singleton("the executor's identity"),
    ),
    file(
        "credential",
        "cairn-exec",
        "execution",
        Singleton("the executor's enrollment credential"),
    ),
    file(
        "executor.json",
        "cairn-exec",
        "execution",
        Singleton("the executor's configuration"),
    ),
    file(
        "update-attempt.json",
        "cairn-exec self update",
        "execution",
        Singleton("the last update attempt"),
    ),
    file(
        "cairn-exec.replaced",
        "cairn-exec self update",
        "execution",
        Replaced {
            enforcer: "self_update sweeps its siblings",
        },
    ),
    dir(
        "sock",
        "cairn runtime sockets",
        "execution",
        Singleton("recreated each launch"),
    ),
    file(
        ".cairn-runtime.lock",
        "cairn runtime",
        "execution",
        Singleton("recreated each launch"),
    ),
    file(
        crate::executor_paths::BUILD_ROOT_MARKER,
        "cairn-exec build root",
        "execution",
        Singleton("the build root's identity"),
    ),
    file(
        ".storage-reserve",
        "cairn-exec storage reserve",
        "execution",
        Singleton("a fixed-size reserve file"),
    ),
    // Retired layouts.
    dir(
        "worktrees",
        "none now",
        "performance",
        Legacy {
            cleanup: "cairn-transport state::cleanup_legacy_agent_residences",
        },
    ),
    file(
        "runner.lock",
        "the pre-orch runner",
        "execution",
        Legacy {
            cleanup: "retired_home recognizes it as a runner home's; the operator removes it",
        },
    ),
];

/// The registry entry `top` (a home-relative top-level name) belongs to,
/// refined by `second` (the name beneath it) where the entry's rule differs one
/// level down. Names match exactly.
pub fn classify(top: &str, second: Option<&str>) -> Option<&'static HomeEntry> {
    let entry = find(HOME_RETENTION, top)?;
    Some(
        second
            .and_then(|name| find(entry.children, name))
            .unwrap_or(entry),
    )
}

fn find(entries: &'static [HomeEntry], name: &str) -> Option<&'static HomeEntry> {
    entries.iter().find(|entry| entry.name == name)
}

/// The top-level names under `home` the registry does not claim, sorted.
pub fn unclaimed_entries(home: &Path) -> std::io::Result<Vec<String>> {
    let mut unclaimed = std::fs::read_dir(home)?
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| classify(name, None).is_none())
        .collect::<Vec<_>>();
    unclaimed.sort();
    Ok(unclaimed)
}

#[cfg(test)]
mod source_scan;
#[cfg(test)]
mod tests;
