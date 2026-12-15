//! What a caller's read grant lets search return.
//!
//! For agents, scope is relevance rather than access control: every read is
//! workspace-open, so search hides nothing `read` would show them. An outside
//! client is a different principal holding an explicit grant, and its grant
//! covers rendered resources, not storage, and excludes thread databases. So
//! search returns such a caller only what it could read directly, and every
//! exclusion below is consulted once per request from [`for_caller`].

use crate::mcp::types::McpCallbackRequest;

/// The public kind an outside client's grant excludes.
pub(crate) const THREAD_ROW_KIND: &str = "thread_row";

/// The refusal an outside client gets when it names thread-database content.
pub(crate) const THREAD_ROWS_REFUSAL: &str = "Refused: this client's read grant covers rendered resources, not thread databases, so search returns it no \
     thread_row hits and has no thread_rows view or row column for it.";

/// The public kind of project files.
pub(crate) const FILE_KIND: &str = "file";

/// Why a caller sees no file hits.
pub(crate) const NO_FILES: &str =
    "No file hits: a file: address names a file of the reading run's \
     own project, and this caller has no run project.";

/// The project whose files a caller may find, seen from its own branch.
#[derive(Debug, Clone, Default)]
pub(crate) struct FileScope {
    pub project_id: String,
    /// The project's checkout, which read predicates are evaluated against.
    pub checkout: std::path::PathBuf,
    /// Paths the caller's branch changes against the default branch.
    pub changed: std::collections::BTreeSet<String>,
    /// Checkout-relative paths a read predicate refuses now (a deny entry, or
    /// a credential file the operator credential boundary covers, inside the
    /// checkout); everything under each is held back from every search path
    /// before it runs: must-not terms in the index query, so a refused file is
    /// neither counted nor ranked ahead of an eligible match, and a predicate
    /// on SQL's views.
    pub refused_prefixes: Vec<String>,
}

impl FileScope {
    /// Whether `path` is under one of [`Self::refused_prefixes`]: the rule
    /// [`SearchGrant::refused_file_keys`] and its prefixes put in the index
    /// query, stated over paths for tests.
    #[cfg(test)]
    pub(crate) fn refuses(&self, path: &str) -> bool {
        self.refused_prefixes.iter().any(|prefix| {
            prefix.is_empty() || path == prefix || path.starts_with(&format!("{prefix}/"))
        })
    }
}

/// The checkout-relative paths of `refused` host paths that lie inside
/// `checkout` (empty for the whole checkout). Both sides are canonicalized
/// where they exist, as `read`'s containment check does.
pub(crate) fn refused_prefixes(
    checkout: &std::path::Path,
    refused: &[std::path::PathBuf],
) -> Vec<String> {
    let canonical =
        |path: &std::path::Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let checkout = canonical(checkout);
    refused
        .iter()
        .filter_map(|path| {
            canonical(path)
                .strip_prefix(&checkout)
                .ok()
                .map(|relative| relative.to_string_lossy().replace('\\', "/"))
        })
        .collect()
}

/// The host paths a read predicate refuses: every `deny` entry, and every
/// credential file the operator credential boundary covers in a Cairn home
/// `floor` knows of, this install's (`config_dir`) included. The credential
/// paths are enumerated through the boundary's own predicate, as
/// [`crate::authorization::protected::read_refusal`] applies it, so this list
/// is that refusal's rather than a copy of one of its paths.
pub(crate) fn refused_host_paths(
    config_dir: &std::path::Path,
    deny: Vec<std::path::PathBuf>,
    floor: cairn_sandbox::OperatorCredentialFloor,
) -> Vec<std::path::PathBuf> {
    let floor = floor.with_home(config_dir);
    // A family this process cannot list still names this install's home.
    let homes = floor
        .known_homes()
        .unwrap_or_else(|_| vec![config_dir.to_path_buf()]);
    let credentials = homes
        .iter()
        .flat_map(|home| {
            cairn_common::auth::CREDENTIAL_FILES
                .iter()
                .map(move |file| home.join(file))
        })
        .filter(|path| floor.names_credential(path));
    deny.into_iter().chain(credentials).collect()
}

/// What search may return to one caller.
#[derive(Debug, Clone, Default)]
pub(crate) struct SearchGrant {
    /// Public kinds (`thread_row`, ...) this caller never sees.
    pub excluded_kinds: Vec<&'static str>,
    /// The one project whose files this caller finds; `None` finds none. A
    /// `file:` address cannot name another project, so a hit from one would
    /// be unreadable.
    pub files: Option<FileScope>,
    /// The caller's run project, when it has a run: whose library definitions
    /// a search that names no project finds.
    pub run_project: Option<String>,
}

impl SearchGrant {
    pub(crate) fn excludes(&self, kind: &str) -> bool {
        self.excluded_kinds.contains(&kind) || (kind == FILE_KIND && self.files.is_none())
    }

    /// The excluded kinds as the index's internal content-type names, for its
    /// must-not terms.
    pub(crate) fn excluded_content_types(&self) -> Vec<String> {
        self.excluded_kinds
            .iter()
            .copied()
            .chain(self.files.is_none().then_some(FILE_KIND))
            .flat_map(crate::models::SearchContentType::from_public_kinds)
            .map(|content_type| content_type.to_string())
            .collect()
    }

    /// The project file hits are restricted to, when the caller has one.
    pub(crate) fn file_project(&self) -> Option<&str> {
        self.files.as_ref().map(|files| files.project_id.as_str())
    }

    /// The source key of each refused path itself, for the index's must-not
    /// terms beside [`Self::refused_file_key_prefixes`].
    pub(crate) fn refused_file_keys(&self) -> Vec<String> {
        let Some(files) = &self.files else {
            return Vec::new();
        };
        files
            .refused_prefixes
            .iter()
            .filter(|prefix| !prefix.is_empty())
            .map(|prefix| format!("{FILE_KIND}:{}:{prefix}", files.project_id))
            .collect()
    }

    /// The source-key prefix of everything under each refused path (the
    /// whole project's files when the checkout itself is refused).
    pub(crate) fn refused_file_key_prefixes(&self) -> Vec<String> {
        let Some(files) = &self.files else {
            return Vec::new();
        };
        files
            .refused_prefixes
            .iter()
            .map(|prefix| {
                let separator = if prefix.is_empty() { "" } else { "/" };
                format!("{FILE_KIND}:{}:{prefix}{separator}", files.project_id)
            })
            .collect()
    }

    /// The one scope whose library definitions this search finds: the project
    /// the search names, else the caller's run project, else the workspace
    /// (empty). A project-scope hit carries `cairn://p/KEY/skills/ID`, which
    /// opens that project's definition whoever reads it; a workspace-scope
    /// hit carries the bare address, which opens the workspace's only for a
    /// caller with no run, the only caller this rule shows them to.
    pub(crate) fn library_scope(&self, searched_project: Option<&str>) -> String {
        searched_project
            .or(self.run_project.as_deref())
            .unwrap_or_default()
            .to_string()
    }

    /// Everything this grant holds back, as SQL over `search_documents`
    /// aliased `alias`: the excluded kinds, other projects' files, and other
    /// scopes' library definitions. The `documents` view and SQL hydration
    /// apply it, as ranked reads apply the same rules in the index query, so
    /// no path reads around another.
    pub(crate) fn sql_predicate(&self, alias: &str, searched_project: Option<&str>) -> String {
        let literal = |value: &str| format!("'{}'", value.replace('\'', "''"));
        let mut predicate: String = self
            .excluded_kinds
            .iter()
            .copied()
            .chain(self.files.is_none().then_some(FILE_KIND))
            .map(|kind| format!(" AND {alias}.kind <> {}", literal(kind)))
            .collect();
        if let Some(files) = &self.files {
            predicate.push_str(&format!(
                " AND ({alias}.kind <> {} OR {alias}.project_id = {})",
                literal(FILE_KIND),
                literal(&files.project_id)
            ));
            // A path a read predicate refuses now: no row, no title, no
            // address, and no share of an aggregate.
            for prefix in &files.refused_prefixes {
                let key = format!("{FILE_KIND}:{}:{prefix}", files.project_id);
                let like = key
                    .replace('\\', "\\\\")
                    .replace('%', "\\%")
                    .replace('_', "\\_");
                predicate.push_str(&format!(
                    " AND NOT ({alias}.key = {} OR {alias}.key LIKE {} ESCAPE '\\')",
                    literal(&key),
                    literal(&if prefix.is_empty() {
                        format!("{like}%")
                    } else {
                        format!("{like}/%")
                    })
                ));
            }
        }
        predicate.push_str(&format!(
            " AND ({alias}.kind NOT IN ({}) OR {alias}.project_id = {})",
            crate::models::SearchContentType::LIBRARY
                .iter()
                .map(|content_type| literal(content_type.public_kind()))
                .collect::<Vec<_>>()
                .join(", "),
            literal(&self.library_scope(searched_project))
        ));
        predicate
    }

    /// `keys` less the file documents whose path a read predicate refuses
    /// this caller now (a deny entry added after they were indexed). An
    /// idempotent delete is queued for each one dropped.
    pub(crate) async fn drop_refused_files(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        keys: std::collections::HashSet<String>,
    ) -> std::collections::HashSet<String> {
        self.drop_refused_files_with(
            &orch.config_dir,
            &orch.sandbox_deny_read(),
            &orch.db.local,
            keys,
        )
        .await
    }

    /// [`Self::drop_refused_files`] against a configuration directory, a deny
    /// list and the database whose outbox takes the deletes.
    pub(crate) async fn drop_refused_files_with(
        &self,
        config_dir: &std::path::Path,
        deny: &[std::path::PathBuf],
        outbox: &crate::storage::LocalDb,
        keys: std::collections::HashSet<String>,
    ) -> std::collections::HashSet<String> {
        let Some(files) = &self.files else {
            return keys;
        };
        let prefix = format!("{FILE_KIND}:{}:", files.project_id);
        let refused: Vec<String> = keys
            .iter()
            .filter_map(|key| key.strip_prefix(&prefix))
            .filter(|path| super::sources::files::refused(config_dir, deny, &files.checkout, path))
            .map(str::to_string)
            .collect();
        if refused.is_empty() {
            return keys;
        }
        let entries = refused
            .iter()
            .map(|path| cairn_db::storage::ExternalEntry {
                source_table: super::sources::files::SOURCE,
                content_type: crate::models::SearchContentType::File,
                source_id: format!("{}:{path}", files.project_id),
                op: cairn_db::storage::ExternalOp::Delete,
            })
            .collect();
        if let Err(error) = cairn_db::storage::queue_external(outbox, entries).await {
            log::warn!("search: refused files were not queued for deletion: {error}");
        }
        let refused: std::collections::HashSet<String> = refused
            .into_iter()
            .map(|path| format!("{prefix}{path}"))
            .collect();
        keys.into_iter()
            .filter(|key| !refused.contains(key))
            .collect()
    }

    /// Add the caller's file scope: its run's project and the paths its
    /// branch changes, from the coordinate `read` resolves. An outside client
    /// and a caller with no run find no files.
    pub(crate) async fn with_file_scope(
        mut self,
        orch: &crate::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> Self {
        if crate::mcp::api_client::database_read_refusal(request).is_some() {
            return self;
        }
        let Ok(coordinate) =
            crate::mcp::handlers::branch::resolve_current_for_read(orch, request).await
        else {
            return self;
        };
        self.run_project = Some(coordinate.project_id.clone());
        let checkout = orch
            .db
            .local
            .query_opt(
                "SELECT repo_path FROM projects WHERE id = ?1",
                (coordinate.project_id.clone(),),
                |row| crate::storage::RowExt::text(row, 0),
            )
            .await
            .ok()
            .flatten();
        let Some(checkout) = checkout else {
            return self;
        };
        let changed = orch
            .project_overlays
            .changed_paths(
                &coordinate.project_id,
                &coordinate.object_repository_path,
                &coordinate.default_commit_id,
                &coordinate.commit_id,
                &crate::mcp::handlers::read::object_read::serve_limits(),
            )
            .unwrap_or_default();
        let checkout: std::path::PathBuf = checkout.into();
        let refused = refused_host_paths(
            &orch.config_dir,
            orch.sandbox_deny_read(),
            cairn_sandbox::OperatorCredentialFloor::for_this_machine(),
        );
        let refused_prefixes = refused_prefixes(&checkout, &refused);
        self.files = Some(FileScope {
            project_id: coordinate.project_id,
            checkout,
            changed,
            refused_prefixes,
        });
        self
    }
}

/// The grant search applies to `request`.
///
/// Only the enrolled API client profile excludes storage. Unattributed
/// local callers can read thread databases directly, so search includes them.
pub(crate) fn for_caller(request: &McpCallbackRequest) -> SearchGrant {
    if crate::mcp::api_client::database_read_refusal(request).is_some() {
        SearchGrant {
            excluded_kinds: vec![THREAD_ROW_KIND],
            files: None,
            run_project: None,
        }
    } else {
        SearchGrant::default()
    }
}
