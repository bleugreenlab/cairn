use cairn_core::internal::authorization::protected::project_read_refused;
use cairn_core::internal::callback::types::McpCallbackRequest;

pub(crate) const THREAD_ROW_KIND: &str = "thread_row";

pub(crate) use cairn_core::internal::resource_support::search_sql::THREAD_ROWS_REFUSAL;

pub(crate) const FILE_KIND: &str = "file";

pub(crate) const DB_TABLE_KIND: &str = "db_table";

pub(crate) const NO_FILES: &str =
    "No file hits: a file: address names a file of the reading run's \
     own project, and this caller has no run project.";

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct FileScope {
    pub project_id: String,
    pub checkout: std::path::PathBuf,
    pub changed: std::collections::BTreeSet<String>,
    pub refused_prefixes: Vec<String>,
}

impl FileScope {
    pub(crate) fn refuses(&self, path: &str) -> bool {
        self.refused_prefixes.iter().any(|prefix| {
            prefix.is_empty() || path == prefix || path.starts_with(&format!("{prefix}/"))
        })
    }
}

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

pub(crate) fn refused_host_paths(
    config_dir: &std::path::Path,
    deny: Vec<std::path::PathBuf>,
    floor: cairn_sandbox::OperatorCredentialFloor,
) -> Vec<std::path::PathBuf> {
    let floor = floor.with_home(config_dir);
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

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct SearchGrant {
    pub excluded_kinds: Vec<&'static str>,
    pub files: Option<FileScope>,
    pub run_project: Option<String>,
}

impl SearchGrant {
    #[doc(hidden)]
    pub fn excludes(&self, kind: &str) -> bool {
        self.excluded_kinds.contains(&kind) || (kind == FILE_KIND && self.files.is_none())
    }

    #[doc(hidden)]
    pub fn excluded_content_types(&self) -> Vec<String> {
        self.excluded_kinds
            .iter()
            .copied()
            .chain(self.files.is_none().then_some(FILE_KIND))
            .flat_map(cairn_core::models::SearchContentType::from_public_kinds)
            .map(|content_type| content_type.to_string())
            .collect()
    }

    #[doc(hidden)]
    pub fn file_project(&self) -> Option<&str> {
        self.files.as_ref().map(|files| files.project_id.as_str())
    }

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

    pub(crate) fn library_scope(&self, searched_project: Option<&str>) -> String {
        searched_project
            .or(self.run_project.as_deref())
            .unwrap_or_default()
            .to_string()
    }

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
            cairn_core::models::SearchContentType::LIBRARY
                .iter()
                .map(|content_type| literal(content_type.public_kind()))
                .collect::<Vec<_>>()
                .join(", "),
            literal(&self.library_scope(searched_project))
        ));
        predicate
    }

    pub(crate) async fn drop_refused_files(
        &self,
        orch: &cairn_core::internal::orchestrator::Orchestrator,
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

    pub(crate) async fn drop_refused_files_with(
        &self,
        config_dir: &std::path::Path,
        deny: &[std::path::PathBuf],
        outbox: &cairn_core_base::storage::LocalDb,
        keys: std::collections::HashSet<String>,
    ) -> std::collections::HashSet<String> {
        let Some(files) = &self.files else {
            return keys;
        };
        let prefix = format!("{FILE_KIND}:{}:", files.project_id);
        let refused: Vec<String> = keys
            .iter()
            .filter_map(|key| key.strip_prefix(&prefix))
            .filter(|path| project_read_refused(config_dir, deny, &files.checkout, path))
            .map(str::to_string)
            .collect();
        if refused.is_empty() {
            return keys;
        }
        let entries = refused
            .iter()
            .map(|path| cairn_db::storage::ExternalEntry {
                source_table: super::sources::files::SOURCE,
                content_type: cairn_core::models::SearchContentType::File,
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

    pub(crate) async fn with_file_scope(
        self,
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> Self {
        if request.api_client().is_some() {
            return self;
        }
        let Ok(coordinate) =
            cairn_core::internal::runs::branch::resolve_current_for_read(orch, request).await
        else {
            return self;
        };
        let changed = orch
            .project_overlays()
            .changed_paths(
                &coordinate.project_id,
                &coordinate.object_repository_path,
                &coordinate.default_commit_id,
                &coordinate.commit_id,
                &cairn_core_base::git::object_read::serve_limits(),
            )
            .unwrap_or_default();
        self.with_project_files(orch, &coordinate.project_id, changed)
            .await
    }

    pub(crate) async fn with_project_files(
        mut self,
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        project_id: &str,
        changed: std::collections::BTreeSet<String>,
    ) -> Self {
        self.run_project = Some(project_id.to_string());
        let checkout = orch
            .db
            .local
            .query_opt(
                "SELECT repo_path FROM projects WHERE id = ?1",
                (project_id.to_string(),),
                |row| cairn_core_base::storage::RowExt::text(row, 0),
            )
            .await
            .ok()
            .flatten();
        let Some(checkout) = checkout else {
            return self;
        };
        let checkout: std::path::PathBuf = checkout.into();
        let refused = refused_host_paths(
            &orch.config_dir,
            orch.sandbox_deny_read(),
            cairn_sandbox::OperatorCredentialFloor::for_this_machine(),
        );
        let refused_prefixes = refused_prefixes(&checkout, &refused);
        self.files = Some(FileScope {
            project_id: project_id.to_string(),
            checkout,
            changed,
            refused_prefixes,
        });
        self
    }
}

pub(crate) fn for_caller(request: &McpCallbackRequest) -> SearchGrant {
    if request.api_client().is_some() {
        SearchGrant {
            excluded_kinds: vec![THREAD_ROW_KIND, DB_TABLE_KIND],
            files: None,
            run_project: None,
        }
    } else {
        SearchGrant::default()
    }
}
