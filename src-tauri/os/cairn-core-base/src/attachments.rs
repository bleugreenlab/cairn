use crate::attachment_objects::{
    intend_deletion, pending_locations, present_locations, restart_orphan_grace, settle_deletion,
    RemoteRemoval, RemoteRemovalState,
};
use crate::storage::content_store::{
    content_hash, delete_inline_content, get_inline_content, has_live_content_reference,
    put_inline_content,
};
use crate::storage::{DbResult, LocalDb, TrackedConnection};
use base64::Engine;
use cairn_db::storage::RowExt;
use cairn_uri::{
    build_project_attachment_uri, build_project_image_uri, AttachmentRef, AttachmentScopeRef,
};

pub const MAX_ATTACHMENT_BYTES: usize = 25 * 1024 * 1024;

// WHY: A NULL scope key would allow duplicate project ordinals under SQLite primary-key semantics.
const PROJECT_SCOPE_KEY: &str = "";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachmentKind {
    Image,
    File,
}

impl AttachmentKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::File => "file",
        }
    }

    fn from_str(value: &str) -> Self {
        match value {
            "image" => Self::Image,
            _ => Self::File,
        }
    }

    fn of(media_type: &str) -> Self {
        if media_type.starts_with("image/") {
            Self::Image
        } else {
            Self::File
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachmentAnchor {
    Issue(i32),
    Thread {
        id: String,
        name: String,
        parent: Option<String>,
    },
    Project,
}

impl AttachmentAnchor {
    fn scope(&self) -> &'static str {
        match self {
            Self::Issue(_) => "issue",
            Self::Thread { .. } => "thread",
            Self::Project => "project",
        }
    }

    fn scope_key(&self) -> String {
        match self {
            Self::Issue(number) => number.to_string(),
            Self::Thread { id, .. } => id.clone(),
            Self::Project => PROJECT_SCOPE_KEY.to_string(),
        }
    }

    fn issue_number(&self) -> Option<i32> {
        match self {
            Self::Issue(number) => Some(*number),
            _ => None,
        }
    }

    fn thread_id(&self) -> Option<String> {
        match self {
            Self::Thread { id, .. } => Some(id.clone()),
            _ => None,
        }
    }

    pub fn as_scope_ref(&self) -> AttachmentScopeRef {
        match self {
            Self::Issue(number) => AttachmentScopeRef::Issue(*number),
            Self::Thread { name, parent, .. } => AttachmentScopeRef::Thread(
                cairn_db::lineage::thread_home(name.clone(), parent.clone()),
            ),
            Self::Project => AttachmentScopeRef::Project,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentScope {
    pub project_id: String,
    pub project_key: String,
    pub anchor: AttachmentAnchor,
}

impl AttachmentScope {
    pub fn new(project_id: impl Into<String>, project_key: impl Into<String>) -> Self {
        Self {
            project_id: project_id.into(),
            project_key: project_key.into(),
            anchor: AttachmentAnchor::Project,
        }
    }

    pub fn in_issue(mut self, number: Option<i32>) -> Self {
        self.anchor = match number.filter(|value| *value > 0) {
            Some(number) => AttachmentAnchor::Issue(number),
            None => AttachmentAnchor::Project,
        };
        self
    }

    pub async fn for_job(mut self, db: &LocalDb, job_id: &str) -> Self {
        let anchored = db
            .query_opt(
                "SELECT issues.number, threads.id, threads.name,
                        (SELECT parent.name FROM threads parent WHERE parent.id = threads.parent_thread_id)
                 FROM jobs
                 LEFT JOIN issues ON jobs.issue_id = issues.id
                 LEFT JOIN threads ON jobs.thread_id = threads.id
                 WHERE jobs.id = ?1
                 LIMIT 1",
                (job_id.to_string(),),
                |row| {
                    Ok((
                        row.opt_i64(0)?,
                        row.opt_text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                    ))
                },
            )
            .await
            .unwrap_or_default();
        self.anchor = match anchored {
            Some((Some(number), _, _, _)) if number > 0 => AttachmentAnchor::Issue(number as i32),
            Some((_, Some(id), Some(name), parent)) => {
                AttachmentAnchor::Thread { id, name, parent }
            }
            _ => AttachmentAnchor::Project,
        };
        self
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttachmentProvenance {
    pub origin_node_uri: Option<String>,
    pub origin_message_id: Option<String>,
    pub author_principal_json: Option<String>,
    pub appearance_snapshot_json: Option<String>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AttachmentError {
    #[error("attachment data is empty")]
    Empty,
    #[error("attachment base64 is malformed: {0}")]
    MalformedBase64(String),
    #[error("attachment exceeds the 25 MiB limit ({size} bytes)")]
    Oversized { size: usize },
    #[error("unsupported image format")]
    UnsupportedImage,
    #[error("attachment {hash} was not found")]
    Missing { hash: String },
    #[error("no attachment is registered at {uri}")]
    Unregistered { uri: String },
    #[error("{uri} is not an image ({media_type}); read it at {attachment_uri}")]
    NotAnImage {
        uri: String,
        media_type: String,
        attachment_uri: String,
    },
    #[error("attachment {uri} was retired and no longer resolves")]
    Retired { uri: String },
    #[error("{uri} was removed by {removed_by} on {when}: {reason}. This address no longer serves bytes")]
    Removed {
        uri: String,
        removed_by: String,
        when: String,
        reason: String,
    },
    #[error(
        "removing stored content needs a reason; it is recorded on the tombstone every \
         address shows afterwards"
    )]
    ReasonRequired,
    #[error(
        "{uri} shares its bytes with {} other live reference(s): {}. Deleting the bytes \
         removes every one of them, so nothing was changed. To remove them all, repeat \
         with includeShared: true",
        .others.len(),
        .others.join(", ")
    )]
    SharedContent { uri: String, others: Vec<String> },
    #[error("attachment {hash} failed its content hash integrity check")]
    Corrupt { hash: String },
    #[error(
        "attachment {hash} is stored in {location}, which could not be read: {message}. The \
         attachment is not lost; read it again once that storage is reachable"
    )]
    Unavailable {
        hash: String,
        location: String,
        message: String,
    },
    #[error(
        "attachment {hash} is stored in {location}, which is not the storage backend in use; set \
         storage.backend back to it to read the attachment"
    )]
    HeldElsewhere { hash: String, location: String },
    #[error("content store {operation} failed: {message}")]
    Store {
        operation: &'static str,
        message: String,
    },
    #[error("attachment reference {operation} failed: {message}")]
    Reference {
        operation: &'static str,
        message: String,
    },
}

pub fn sanitize_attachment_name(file_name: &str) -> String {
    let basename = std::path::Path::new(file_name)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let sanitized: String = basename
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() || sanitized.chars().all(|c| c == '.') {
        "attachment".to_string()
    } else {
        sanitized
    }
}

pub fn measure_media_type(bytes: &[u8], file_name: &str) -> String {
    if let Some(sniffed) = sniff_binary_media_type(bytes) {
        return sniffed.to_string();
    }
    if looks_like_text(bytes) {
        return text_media_type_for(file_name).to_string();
    }
    "application/octet-stream".to_string()
}

// WHY: GIF and RIFF signatures are printable, so prose about a format can open with one. A real
// file also holds a zero byte: GIF ends every data block with one, and RIFF sizes are 32-bit.
fn is_riff(bytes: &[u8], form: &[u8; 4]) -> bool {
    bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == form && bytes.contains(&0)
}

fn sniff_binary_media_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if (bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a")) && bytes.contains(&0) {
        Some("image/gif")
    } else if is_riff(bytes, b"WEBP") {
        Some("image/webp")
    } else if is_riff(bytes, b"WAVE") {
        Some("audio/wav")
    } else if bytes.starts_with(b"OggS\0") {
        Some("audio/ogg")
    } else if is_mp3(bytes) {
        Some("audio/mpeg")
    } else if bytes.starts_with(b"%PDF-") {
        Some("application/pdf")
    } else if bytes.starts_with(b"PK\x03\x04") {
        Some("application/zip")
    } else if bytes.starts_with(b"\x1f\x8b") {
        Some("application/gzip")
    } else {
        None
    }
}

// WHY: The eleven-bit MPEG sync alone also matches the UTF-16LE byte order mark.
fn is_mp3(bytes: &[u8]) -> bool {
    match bytes {
        [b'I', b'D', b'3', 2..=4, ..] => true,
        [0xFF, second, third, _, ..] => {
            second & 0xE0 == 0xE0
                && (second >> 3) & 0b11 != 0b01
                && (second >> 1) & 0b11 == 0b01
                && third >> 4 != 0b1111
                && (third >> 2) & 0b11 != 0b11
        }
        _ => false,
    }
}

fn looks_like_text(bytes: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return false;
    };
    !text
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\t' | '\n' | '\r'))
}

fn text_media_type_for(file_name: &str) -> &'static str {
    let extension = file_name
        .rsplit_once('.')
        .map(|(_, extension)| extension.to_ascii_lowercase())
        .unwrap_or_default();
    match extension.as_str() {
        "json" => "application/json",
        "csv" => "text/csv",
        "tsv" => "text/tab-separated-values",
        "xml" | "svg" => "application/xml",
        "yaml" | "yml" => "application/yaml",
        "html" | "htm" => "text/html",
        "md" | "markdown" => "text/markdown",
        "toml" => "text/plain",
        _ => "text/plain",
    }
}

pub fn is_text_media_type(media_type: &str) -> bool {
    media_type.starts_with("text/")
        || matches!(
            media_type,
            "application/json" | "application/xml" | "application/yaml"
        )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentRow {
    pub scope: AttachmentScopeRef,
    pub ordinal: i32,
    pub content_hash: String,
    pub kind: AttachmentKind,
    pub media_type: Option<String>,
    pub declared_media_type: Option<String>,
    pub file_name: String,
    pub byte_size: Option<i64>,
    pub origin_node_uri: Option<String>,
    pub author_principal_json: Option<String>,
    pub created_at: i64,
    pub retired_at: Option<i64>,
    pub removal: Option<AttachmentRemoval>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentRemoval {
    pub removed_at: i64,
    pub removed_by: String,
    pub reason: String,
    pub decision_id: Option<String>,
}

impl AttachmentRemoval {
    fn refusal(&self, uri: String) -> AttachmentError {
        AttachmentError::Removed {
            uri,
            removed_by: self.removed_by.clone(),
            when: chrono::DateTime::from_timestamp(self.removed_at, 0)
                .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
                .unwrap_or_else(|| self.removed_at.to_string()),
            reason: self.reason.clone(),
        }
    }
}

impl AttachmentRow {
    pub fn attachment_uri(&self, project_key: &str) -> String {
        build_project_attachment_uri(project_key, &self.reference())
    }

    pub fn canonical_uri(&self, project_key: &str) -> String {
        match self.kind {
            AttachmentKind::Image => build_project_image_uri(project_key, &self.reference()),
            AttachmentKind::File => self.attachment_uri(project_key),
        }
    }

    fn reference(&self) -> AttachmentRef {
        AttachmentRef::Scoped {
            scope: self.scope.clone(),
            ordinal: self.ordinal,
        }
    }
}

const ATTACHMENT_COLUMNS: &str = "ordinal, content_hash, kind, media_type, declared_media_type,
     file_name, byte_size, origin_node_uri, author_principal_json, created_at, retired_at,
     removed_at, removed_by, removal_reason, removal_decision_id";

fn map_attachment_row(
    scope: &AttachmentScopeRef,
    row: &cairn_db::turso::Row,
) -> cairn_db::storage::DbResult<AttachmentRow> {
    Ok(AttachmentRow {
        scope: scope.clone(),
        ordinal: row.i64(0)? as i32,
        content_hash: row.text(1)?,
        kind: AttachmentKind::from_str(&row.text(2)?),
        media_type: row.opt_text(3)?,
        declared_media_type: row.opt_text(4)?,
        file_name: row.text(5)?,
        byte_size: row.opt_i64(6)?,
        origin_node_uri: row.opt_text(7)?,
        author_principal_json: row.opt_text(8)?,
        created_at: row.i64(9)?,
        retired_at: row.opt_i64(10)?,
        removal: match row.opt_i64(11)? {
            Some(removed_at) => Some(AttachmentRemoval {
                removed_at,
                removed_by: row.opt_text(12)?.unwrap_or_default(),
                reason: row.opt_text(13)?.unwrap_or_default(),
                decision_id: row.opt_text(14)?,
            }),
            None => None,
        },
    })
}

async fn scope_key_of(
    db: &LocalDb,
    project_id: &str,
    scope: &AttachmentScopeRef,
) -> Result<Option<(&'static str, String)>, AttachmentError> {
    Ok(match scope {
        AttachmentScopeRef::Issue(number) => Some(("issue", number.to_string())),
        AttachmentScopeRef::Project => Some(("project", PROJECT_SCOPE_KEY.to_string())),
        AttachmentScopeRef::Thread(home) => {
            crate::threads::address::thread_id_in_project(db, project_id, home)
                .await
                .map_err(|error| AttachmentError::Reference {
                    operation: "resolve scope",
                    message: error.to_string(),
                })?
                .map(|id| ("thread", id))
        }
    })
}

fn store_location(db: &LocalDb) -> Option<String> {
    db.attachment_store()
        .map(|store| store.location().to_owned())
}

#[allow(clippy::too_many_arguments)]
async fn mint_reference(
    db: &LocalDb,
    scope: &AttachmentScope,
    hash: &str,
    kind: AttachmentKind,
    media_type: &str,
    declared_media_type: Option<&str>,
    file_name: &str,
    bytes: Vec<u8>,
    provenance: &AttachmentProvenance,
) -> Result<i32, AttachmentError> {
    let project_id = scope.project_id.clone();
    let scope_name = scope.anchor.scope();
    let scope_key = scope.anchor.scope_key();
    let issue_number = scope.anchor.issue_number();
    let thread_id = scope.anchor.thread_id();
    let hash = hash.to_string();
    let kind = kind.as_str();
    let media_type = media_type.to_string();
    let declared_media_type = declared_media_type.map(str::to_string);
    let file_name = file_name.to_string();
    let byte_size = bytes.len() as i64;
    let bytes: std::sync::Arc<[u8]> = bytes.into();
    let provenance = provenance.clone();
    let store_location = store_location(db);

    db.exclusive(move |conn| {
        let store_location = store_location.clone();
        let project_id = project_id.clone();
        let scope_key = scope_key.clone();
        let thread_id = thread_id.clone();
        let hash = hash.clone();
        let media_type = media_type.clone();
        let declared_media_type = declared_media_type.clone();
        let file_name = file_name.clone();
        let provenance = provenance.clone();
        let bytes = bytes.clone();
        Box::pin(async move {
            let offloaded = match &store_location {
                Some(location) => present_locations(conn, &hash).await?.contains(location),
                None => false,
            };
            if !offloaded {
                put_inline_content(conn, &hash, &bytes).await?;
            }
            restart_orphan_grace(conn, &hash).await?;
            let mut rows = conn
                .query(
                    "SELECT COALESCE(MAX(ordinal), 0) FROM attachments
                     WHERE project_id = ?1 AND scope = ?2 AND scope_key = ?3",
                    (project_id.clone(), scope_name, scope_key.clone()),
                )
                .await?;
            let previous = match rows.next().await? {
                Some(row) => row.get::<i64>(0).unwrap_or(0),
                None => 0,
            };
            let ordinal = previous + 1;
            conn.execute(
                "INSERT INTO attachments
                     (project_id, scope, scope_key, issue_number, thread_id, ordinal,
                      content_hash, kind, media_type, declared_media_type, file_name,
                      byte_size, origin_node_uri, origin_message_id,
                      author_principal_json, appearance_snapshot_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                         unixepoch())",
                cairn_db::turso::params![
                    project_id,
                    scope_name,
                    scope_key,
                    issue_number,
                    thread_id,
                    ordinal,
                    hash,
                    kind,
                    media_type,
                    declared_media_type,
                    file_name,
                    byte_size,
                    provenance.origin_node_uri,
                    provenance.origin_message_id,
                    provenance.author_principal_json,
                    provenance.appearance_snapshot_json,
                ],
            )
            .await?;
            Ok(ordinal as i32)
        })
    })
    .await
    .map_err(|error| AttachmentError::Reference {
        operation: "mint",
        message: error.to_string(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredAttachment {
    pub uri: String,
    pub ordinal: i32,
    pub file_name: String,
    pub media_type: String,
    pub kind: AttachmentKind,
    pub byte_size: usize,
}

pub async fn store_attachment_bytes(
    db: &LocalDb,
    scope: &AttachmentScope,
    bytes: Vec<u8>,
    file_name: &str,
    declared_media_type: Option<&str>,
    provenance: &AttachmentProvenance,
) -> Result<StoredAttachment, AttachmentError> {
    if bytes.is_empty() {
        return Err(AttachmentError::Empty);
    }
    if bytes.len() > MAX_ATTACHMENT_BYTES {
        return Err(AttachmentError::Oversized { size: bytes.len() });
    }
    let file_name = sanitize_attachment_name(file_name);
    let media_type = measure_media_type(&bytes, &file_name);
    let kind = AttachmentKind::of(&media_type);
    let byte_size = bytes.len();

    let hash = content_hash(&bytes);
    let ordinal = mint_reference(
        db,
        scope,
        &hash,
        kind,
        &media_type,
        declared_media_type,
        &file_name,
        bytes,
        provenance,
    )
    .await?;

    let reference = AttachmentRef::Scoped {
        scope: scope.anchor.as_scope_ref(),
        ordinal,
    };
    let uri = match kind {
        AttachmentKind::Image => build_project_image_uri(&scope.project_key, &reference),
        AttachmentKind::File => build_project_attachment_uri(&scope.project_key, &reference),
    };
    Ok(StoredAttachment {
        uri,
        ordinal,
        file_name,
        media_type,
        kind,
        byte_size,
    })
}

pub async fn store_attachment_base64(
    db: &LocalDb,
    scope: &AttachmentScope,
    base64_data: &str,
    file_name: &str,
    declared_media_type: Option<&str>,
    provenance: &AttachmentProvenance,
) -> Result<StoredAttachment, AttachmentError> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(base64_data)
        .map_err(|e| AttachmentError::MalformedBase64(e.to_string()))?;
    store_attachment_bytes(db, scope, bytes, file_name, declared_media_type, provenance).await
}

pub async fn store_image_base64(
    db: &LocalDb,
    scope: &AttachmentScope,
    base64_data: &str,
) -> Result<String, AttachmentError> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(base64_data)
        .map_err(|e| AttachmentError::MalformedBase64(e.to_string()))?;
    if bytes.is_empty() {
        return Err(AttachmentError::Empty);
    }
    if !measure_media_type(&bytes, "image").starts_with("image/") {
        return Err(AttachmentError::UnsupportedImage);
    }
    store_attachment_bytes(
        db,
        scope,
        bytes,
        "image",
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .map(|stored| stored.uri)
}

fn unregistered_attachment(
    project_key: &str,
    scope: &AttachmentScopeRef,
    ordinal: i32,
) -> AttachmentError {
    AttachmentError::Unregistered {
        uri: build_project_attachment_uri(
            project_key,
            &AttachmentRef::Scoped {
                scope: scope.clone(),
                ordinal,
            },
        ),
    }
}

async fn attachment_row(
    conn: &TrackedConnection,
    project_id: &str,
    scope: &AttachmentScopeRef,
    scope_name: &str,
    scope_key: &str,
    ordinal: i32,
) -> DbResult<Option<AttachmentRow>> {
    let mut rows = conn
        .query(
            format!(
                "SELECT {ATTACHMENT_COLUMNS} FROM attachments
             WHERE project_id = ?1 AND scope = ?2 AND scope_key = ?3 AND ordinal = ?4
             LIMIT 1"
            ),
            (project_id, scope_name, scope_key, ordinal as i64),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| map_attachment_row(scope, &row))
        .transpose()
}

pub async fn resolve_attachment(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    scope: &AttachmentScopeRef,
    ordinal: i32,
) -> Result<AttachmentRow, AttachmentError> {
    let unregistered = || unregistered_attachment(project_key, scope, ordinal);
    let Some((scope_name, scope_key)) = scope_key_of(db, project_id, scope).await? else {
        return Err(unregistered());
    };
    let project = project_id.to_owned();
    let scope_for_row = scope.clone();
    db.read(move |conn| {
        Box::pin(async move {
            attachment_row(
                conn,
                &project,
                &scope_for_row,
                scope_name,
                &scope_key,
                ordinal,
            )
            .await
        })
    })
    .await
    .map_err(|error| AttachmentError::Reference {
        operation: "resolve",
        message: error.to_string(),
    })?
    .ok_or_else(unregistered)
}

pub async fn resolve_content_hash(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    reference: &AttachmentRef,
) -> Result<String, AttachmentError> {
    match reference {
        AttachmentRef::Hash(hash) => Ok(hash.clone()),
        AttachmentRef::Scoped { scope, ordinal } => {
            resolve_attachment(db, project_id, project_key, scope, *ordinal)
                .await
                .map(|row| row.content_hash)
        }
    }
}

fn checked_bytes(hash: &str, bytes: Option<Vec<u8>>) -> Result<Vec<u8>, AttachmentError> {
    let bytes = bytes.ok_or_else(|| AttachmentError::Missing {
        hash: hash.to_string(),
    })?;
    if content_hash(&bytes) != hash {
        return Err(AttachmentError::Corrupt {
            hash: hash.to_string(),
        });
    }
    Ok(bytes)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedAttachment {
    pub bytes: Vec<u8>,
    pub media_type: String,
    pub file_name: String,
    pub row: Option<AttachmentRow>,
}

struct Located {
    row: Option<AttachmentRow>,
    hash: String,
    inline: Option<Vec<u8>>,
    remote: Vec<String>,
}

async fn locate(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    reference: &AttachmentRef,
) -> Result<Located, AttachmentError> {
    let scope_key = match reference {
        AttachmentRef::Hash(_) => None,
        AttachmentRef::Scoped { scope, ordinal } => Some(
            scope_key_of(db, project_id, scope)
                .await?
                .ok_or_else(|| unregistered_attachment(project_key, scope, *ordinal))?,
        ),
    };
    let project = project_id.to_owned();
    let key = project_key.to_owned();
    let reference = reference.clone();
    db.read(move |conn| {
        Box::pin(async move {
            let (row, hash) = match reference {
                AttachmentRef::Hash(hash) => {
                    if let Some(removal) = removal_of_hash(conn, &hash).await? {
                        let uri = build_project_attachment_uri(&key, &AttachmentRef::Hash(hash));
                        return Ok(Err(removal.refusal(uri)));
                    }
                    (None, hash)
                }
                AttachmentRef::Scoped { scope, ordinal } => {
                    let (scope_name, scope_key) = scope_key.expect("scoped attachment key");
                    let Some(row) =
                        attachment_row(conn, &project, &scope, scope_name, &scope_key, ordinal)
                            .await?
                    else {
                        return Ok(Err(unregistered_attachment(&key, &scope, ordinal)));
                    };
                    if let Some(removal) = &row.removal {
                        return Ok(Err(removal.refusal(row.canonical_uri(&key))));
                    }
                    if row.retired_at.is_some() {
                        return Ok(Err(AttachmentError::Retired {
                            uri: row.attachment_uri(&key),
                        }));
                    }
                    let hash = row.content_hash.clone();
                    (Some(row), hash)
                }
            };
            let inline = get_inline_content(conn, &hash).await?;
            let remote = match inline {
                Some(_) => Vec::new(),
                None => present_locations(conn, &hash).await?,
            };
            Ok(Ok(Located {
                row,
                hash,
                inline,
                remote,
            }))
        })
    })
    .await
    .map_err(|error| AttachmentError::Store {
        operation: "read",
        message: error.to_string(),
    })?
}

async fn located_bytes(
    db: &LocalDb,
    located: &mut Located,
) -> Result<Option<Vec<u8>>, AttachmentError> {
    if let Some(bytes) = located.inline.take() {
        return Ok(Some(bytes));
    }
    let hash = &located.hash;
    match db.attachment_store() {
        Some(store) if located.remote.iter().any(|at| at == store.location()) => {
            let _guard = store.lock(hash).await;
            store
                .get(hash)
                .await
                .map_err(|error| AttachmentError::Unavailable {
                    hash: hash.clone(),
                    location: store.location().to_owned(),
                    message: error.to_string(),
                })
        }
        _ => match located.remote.first() {
            Some(location) => Err(AttachmentError::HeldElsewhere {
                hash: hash.clone(),
                location: location.clone(),
            }),
            None => Ok(None),
        },
    }
}

pub async fn fetch_attachment(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    reference: &AttachmentRef,
) -> Result<FetchedAttachment, AttachmentError> {
    let mut located = locate(db, project_id, project_key, reference).await?;
    let mut bytes = located_bytes(db, &mut located).await?;
    if bytes.is_none() && !located.remote.is_empty() {
        // WHY: a removal can finish between the row read and the fetch; reading the
        // row again answers with its tombstone instead of a missing object.
        located = locate(db, project_id, project_key, reference).await?;
        bytes = located_bytes(db, &mut located).await?;
    }
    let Located { row, hash, .. } = located;
    let bytes = checked_bytes(&hash, bytes)?;
    let file_name = row
        .as_ref()
        .map(|row| row.file_name.clone())
        .unwrap_or_else(|| "attachment".to_string());

    let media_type = match row.as_ref().and_then(|row| row.media_type.clone()) {
        Some(media_type) => media_type,
        None => {
            let measured = measure_media_type(&bytes, &file_name);
            if let Some(row) = row.as_ref() {
                backfill_measurement(db, project_id, row, &measured, bytes.len()).await;
            }
            measured
        }
    };
    Ok(FetchedAttachment {
        bytes,
        media_type,
        file_name,
        row,
    })
}

async fn backfill_measurement(
    db: &LocalDb,
    project_id: &str,
    row: &AttachmentRow,
    media_type: &str,
    byte_size: usize,
) {
    let Ok(Some((scope_name, scope_key))) = scope_key_of(db, project_id, &row.scope).await else {
        return;
    };
    if let Err(error) = db
        .execute(
            "UPDATE attachments SET media_type = ?5, byte_size = ?6
             WHERE project_id = ?1 AND scope = ?2 AND scope_key = ?3 AND ordinal = ?4
               AND media_type IS NULL",
            cairn_db::turso::params![
                project_id.to_string(),
                scope_name,
                scope_key,
                row.ordinal as i64,
                media_type.to_string(),
                byte_size as i64,
            ],
        )
        .await
    {
        log::debug!("attachment measurement backfill did not land: {error}");
    }
}

pub async fn peek_media_type(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    reference: &AttachmentRef,
) -> Result<Option<String>, AttachmentError> {
    match reference {
        AttachmentRef::Hash(_) => Ok(None),
        AttachmentRef::Scoped { scope, ordinal } => {
            let row = resolve_attachment(db, project_id, project_key, scope, *ordinal).await?;
            if let Some(removal) = &row.removal {
                return Err(removal.refusal(row.canonical_uri(project_key)));
            }
            if row.retired_at.is_some() {
                return Err(AttachmentError::Retired {
                    uri: row.attachment_uri(project_key),
                });
            }
            Ok(row.media_type)
        }
    }
}

pub async fn fetch_image(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    reference: &AttachmentRef,
) -> Result<FetchedAttachment, AttachmentError> {
    let fetched = fetch_attachment(db, project_id, project_key, reference).await?;
    if !fetched.media_type.starts_with("image/") {
        return Err(AttachmentError::NotAnImage {
            uri: build_project_image_uri(project_key, reference),
            media_type: fetched.media_type,
            attachment_uri: build_project_attachment_uri(project_key, reference),
        });
    }
    Ok(fetched)
}

pub async fn list_attachments(
    db: &LocalDb,
    project_id: &str,
    scope: &AttachmentScopeRef,
) -> Result<Vec<AttachmentRow>, AttachmentError> {
    let Some((scope_name, scope_key)) = scope_key_of(db, project_id, scope).await? else {
        return Ok(Vec::new());
    };
    let scope_for_row = scope.clone();
    db.query_all(
        format!(
            "SELECT {ATTACHMENT_COLUMNS} FROM attachments
             WHERE project_id = ?1 AND scope = ?2 AND scope_key = ?3
             ORDER BY ordinal"
        ),
        (project_id.to_string(), scope_name, scope_key),
        move |row| map_attachment_row(&scope_for_row, row),
    )
    .await
    .map_err(|error| AttachmentError::Reference {
        operation: "list",
        message: error.to_string(),
    })
}

pub async fn retire_attachment(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    scope: &AttachmentScopeRef,
    ordinal: i32,
) -> Result<AttachmentRow, AttachmentError> {
    let row = resolve_attachment(db, project_id, project_key, scope, ordinal).await?;
    if row.retired_at.is_some() {
        return Ok(row);
    }
    let Some((scope_name, scope_key)) = scope_key_of(db, project_id, scope).await? else {
        return Err(AttachmentError::Unregistered {
            uri: row.attachment_uri(project_key),
        });
    };
    db.execute(
        "UPDATE attachments SET retired_at = unixepoch()
         WHERE project_id = ?1 AND scope = ?2 AND scope_key = ?3 AND ordinal = ?4",
        (
            project_id.to_string(),
            scope_name,
            scope_key,
            ordinal as i64,
        ),
    )
    .await
    .map_err(|error| AttachmentError::Reference {
        operation: "retire",
        message: error.to_string(),
    })?;
    resolve_attachment(db, project_id, project_key, scope, ordinal).await
}

async fn removal_of_hash(
    conn: &TrackedConnection,
    hash: &str,
) -> DbResult<Option<AttachmentRemoval>> {
    let mut rows = conn
        .query(
            "SELECT removed_at, removed_by, removal_reason, removal_decision_id FROM attachments
         WHERE content_hash = ?1 AND removed_at IS NOT NULL
         ORDER BY removed_at DESC
         LIMIT 1",
            (hash,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    drop(rows);
    if has_live_content_reference(conn, hash).await? {
        return Ok(None);
    }
    Ok(Some(AttachmentRemoval {
        removed_at: row.i64(0)?,
        removed_by: row.opt_text(1)?.unwrap_or_default(),
        reason: row.opt_text(2)?.unwrap_or_default(),
        decision_id: row.opt_text(3)?,
    }))
}

#[derive(Debug, Clone)]
struct HashReference {
    project_id: String,
    scope: AttachmentScopeRef,
    ordinal: i32,
    uri: String,
    retired: bool,
}

async fn references_to(conn: &TrackedConnection, hash: &str) -> DbResult<Vec<HashReference>> {
    let mut rows = conn
        .query(
            "SELECT a.project_id, a.scope, a.scope_key, a.ordinal, a.kind, a.issue_number,
                t.name, p.key, a.retired_at,
                (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
         FROM attachments a
         JOIN projects p ON p.id = a.project_id
         LEFT JOIN threads t ON t.id = a.thread_id
         WHERE a.content_hash = ?1 AND a.removed_at IS NULL",
            (hash,),
        )
        .await?;
    let mut references = Vec::new();
    while let Some(row) = rows.next().await? {
        let scope = match row.text(1)?.as_str() {
            "issue" => AttachmentScopeRef::Issue(row.opt_i64(5)?.unwrap_or_default() as i32),
            "thread" => AttachmentScopeRef::Thread(cairn_db::lineage::thread_home(
                match row.opt_text(6)? {
                    Some(name) => name,
                    None => row.text(2)?,
                },
                row.opt_text(9)?,
            )),
            _ => AttachmentScopeRef::Project,
        };
        let ordinal = row.i64(3)? as i32;
        let project_key = row.text(7)?;
        let reference = AttachmentRef::Scoped {
            scope: scope.clone(),
            ordinal,
        };
        let uri = match AttachmentKind::from_str(&row.text(4)?) {
            AttachmentKind::Image => build_project_image_uri(&project_key, &reference),
            AttachmentKind::File => build_project_attachment_uri(&project_key, &reference),
        };
        references.push(HashReference {
            project_id: row.text(0)?,
            scope,
            ordinal,
            uri,
            retired: row.opt_i64(8)?.is_some(),
        });
    }
    Ok(references)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovalRequest {
    pub removed_by: String,
    pub reason: String,
    pub decision_id: Option<String>,
    pub include_shared: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovalOutcome {
    pub uri: String,
    pub tombstoned: Vec<String>,
    pub already_removed: bool,
    pub bytes_deleted: bool,
    pub inline_deleted: bool,
    pub remote: Vec<RemoteRemoval>,
    pub unreached: Vec<String>,
}

impl RemovalOutcome {
    pub fn summary(&self) -> String {
        if self.already_removed {
            let mut out = format!("{} was already removed; nothing changed.", self.uri);
            for remote in &self.remote {
                out.push_str(&format!(" {remote}"));
            }
            return out;
        }
        let mut out = format!("Removed {}.", self.uri);
        if self.tombstoned.len() > 1 {
            out.push_str(&format!(
                " Every other reference to the same bytes was removed with it: {}.",
                self.tombstoned[1..].join(", ")
            ));
        }
        if self.inline_deleted {
            out.push_str(" Its stored bytes were deleted from this machine.");
        } else if self.remote.is_empty() {
            out.push_str(" No stored bytes were deleted from this machine.");
        }
        for remote in &self.remote {
            out.push_str(&format!(" {remote}"));
        }
        out.push_str(" The removed attachment addresses now answer with the tombstone.");
        if !self.unreached.is_empty() {
            out.push_str("\n\nThis removal could not reach:\n");
            for unreached in &self.unreached {
                out.push_str(&format!("- {unreached}\n"));
            }
        }
        out
    }
}

pub const REMOVAL_LIMITS: &[&str] = &[
    "copies already sent to a model provider by any run that read the object; the provider's retention is outside Cairn",
    "provider session files on the machines that ran those sessions",
    "Codex transcript events that carried the bytes inline, and archived transcript packs (cairn/6331)",
    "project exports already written out",
    "freed database pages, until the database is compacted",
];

const REMOTE_REMOVAL_LIMIT: &str =
    "copies the storage bucket keeps by its own versioning, object lock, replication or backup";

#[derive(Debug, Clone)]
pub struct RemovalPreflight {
    pub row: AttachmentRow,
    pub uri: String,
    pub others: Vec<String>,
    pub retired: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
async fn inspect_removal(
    conn: &TrackedConnection,
    project_id: &str,
    project_key: &str,
    scope: &AttachmentScopeRef,
    scope_name: &str,
    scope_key: &str,
    ordinal: i32,
    include_shared: bool,
) -> DbResult<Result<RemovalPreflight, AttachmentError>> {
    let Some(row) = attachment_row(conn, project_id, scope, scope_name, scope_key, ordinal).await?
    else {
        return Ok(Err(unregistered_attachment(project_key, scope, ordinal)));
    };
    let uri = row.canonical_uri(project_key);
    let mut others = Vec::new();
    let mut retired = Vec::new();
    if row.removal.is_none() {
        for reference in references_to(conn, &row.content_hash).await? {
            if reference.project_id == project_id
                && reference.scope == row.scope
                && reference.ordinal == row.ordinal
            {
                continue;
            }
            if reference.retired {
                retired.push(reference.uri);
            } else {
                others.push(reference.uri);
            }
        }
    }
    if !others.is_empty() && !include_shared {
        return Ok(Err(AttachmentError::SharedContent { uri, others }));
    }
    Ok(Ok(RemovalPreflight {
        row,
        uri,
        others,
        retired,
    }))
}

pub async fn removal_preflight(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    scope: &AttachmentScopeRef,
    ordinal: i32,
    include_shared: bool,
) -> Result<RemovalPreflight, AttachmentError> {
    let Some((scope_name, scope_key)) = scope_key_of(db, project_id, scope).await? else {
        return Err(unregistered_attachment(project_key, scope, ordinal));
    };
    let project_id = project_id.to_owned();
    let project_key = project_key.to_owned();
    let scope = scope.clone();
    db.read(move |conn| {
        Box::pin(async move {
            inspect_removal(
                conn,
                &project_id,
                &project_key,
                &scope,
                scope_name,
                &scope_key,
                ordinal,
                include_shared,
            )
            .await
        })
    })
    .await
    .map_err(|error| AttachmentError::Reference {
        operation: "inspect removal",
        message: error.to_string(),
    })?
}

pub async fn remove_attachment(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    scope: &AttachmentScopeRef,
    ordinal: i32,
    request: &RemovalRequest,
) -> Result<RemovalOutcome, AttachmentError> {
    if request.reason.trim().is_empty() {
        return Err(AttachmentError::ReasonRequired);
    }
    let Some((scope_name, scope_key)) = scope_key_of(db, project_id, scope).await? else {
        return Err(unregistered_attachment(project_key, scope, ordinal));
    };
    let project_id = project_id.to_owned();
    let project_key = project_key.to_owned();
    let scope = scope.clone();
    let request = request.clone();
    let current = store_location(db);
    let (hash, mut outcome) = db
        .exclusive(move |conn| {
            let current = current.clone();
            let (project_id, project_key, scope, scope_key, request) = (
                project_id.clone(),
                project_key.clone(),
                scope.clone(),
                scope_key.clone(),
                request.clone(),
            );
            Box::pin(async move {
                let RemovalPreflight {
                    row,
                    uri,
                    others,
                    retired,
                } = match inspect_removal(
                    conn,
                    &project_id,
                    &project_key,
                    &scope,
                    scope_name,
                    &scope_key,
                    ordinal,
                    request.include_shared,
                )
                .await?
                {
                    Ok(preflight) => preflight,
                    Err(error) => return Ok(Err(error)),
                };
                let hash = row.content_hash;
                let unsettled = |locations: Vec<String>| -> Vec<RemoteRemoval> {
                    locations
                        .into_iter()
                        .map(|location| RemoteRemoval {
                            state: if current.as_ref() == Some(&location) {
                                RemoteRemovalState::Pending("it has not been attempted yet".into())
                            } else {
                                RemoteRemovalState::NotConfigured
                            },
                            location,
                        })
                        .collect()
                };
                if row.removal.is_some() {
                    let remote = unsettled(pending_locations(conn, &hash).await?);
                    return Ok(Ok((
                        hash,
                        RemovalOutcome {
                            uri: uri.clone(),
                            tombstoned: vec![uri],
                            already_removed: true,
                            bytes_deleted: false,
                            inline_deleted: false,
                            remote,
                            unreached: Vec::new(),
                        },
                    )));
                }
                conn.execute(
                    "UPDATE attachments
                 SET removed_at = unixepoch(), removed_by = ?2, removal_reason = ?3,
                     removal_decision_id = ?4, retired_at = COALESCE(retired_at, unixepoch())
                 WHERE content_hash = ?1 AND removed_at IS NULL",
                    cairn_db::turso::params![
                        hash.clone(),
                        request.removed_by,
                        request.reason.trim().to_string(),
                        request.decision_id,
                    ],
                )
                .await?;
                let still_referenced = has_live_content_reference(conn, &hash).await?;
                let inline_deleted =
                    !still_referenced && delete_inline_content(conn, &hash).await?;
                let remote = if still_referenced {
                    Vec::new()
                } else {
                    unsettled(intend_deletion(conn, &hash, current.as_deref()).await?)
                };
                let mut unreached: Vec<_> = REMOVAL_LIMITS
                    .iter()
                    .map(|limit| limit.to_string())
                    .collect();
                if still_referenced {
                    unreached.push(
                        "bytes retained for an independent legacy image reference".to_string(),
                    );
                }
                if !remote.is_empty() {
                    unreached.push(REMOTE_REMOVAL_LIMIT.to_string());
                }
                let mut tombstoned = vec![uri.clone()];
                tombstoned.extend(others);
                tombstoned.extend(retired);
                Ok(Ok((
                    hash,
                    RemovalOutcome {
                        uri,
                        tombstoned,
                        already_removed: false,
                        bytes_deleted: false,
                        inline_deleted,
                        remote,
                        unreached,
                    },
                )))
            })
        })
        .await
        .map_err(|error| AttachmentError::Reference {
            operation: "remove",
            message: error.to_string(),
        })??;

    // WHY: the tombstones and the intent are committed, so whatever the backend
    // answers from here is reported, never turned into a failed removal.
    if let Some(store) = db.attachment_store() {
        for remote in &mut outcome.remote {
            if remote.location == store.location() {
                remote.state = tokio::time::timeout(
                    REMOVAL_WAIT,
                    settle_deletion(db, store.as_ref(), &hash, chrono::Utc::now().timestamp()),
                )
                .await
                .map_or_else(
                    |_| {
                        RemoteRemovalState::Pending(format!(
                            "no answer within {} s",
                            REMOVAL_WAIT.as_secs()
                        ))
                    },
                    |settlement| settlement.state,
                );
            }
        }
    }
    if !outcome.already_removed {
        let deleted = |remote: &RemoteRemoval| remote.state == RemoteRemovalState::Deleted;
        outcome.bytes_deleted = outcome.remote.iter().all(deleted)
            && (outcome.inline_deleted || !outcome.remote.is_empty());
    }
    Ok(outcome)
}

const REMOVAL_WAIT: std::time::Duration = std::time::Duration::from_secs(45);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::LocalDb;
    use cairn_uri::{parse_uri, CairnResource};

    async fn seeded_db() -> (tempfile::TempDir, LocalDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("attachments.db"))
            .await
            .unwrap();
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p','w','P','cairn','/tmp/p',1,1)",
            "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
             VALUES ('t1','p','harness','active','none',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        (dir, db)
    }

    fn png() -> Vec<u8> {
        b"\x89PNG\r\n\x1a\nfixture".to_vec()
    }

    fn scope(anchor: AttachmentAnchor) -> AttachmentScope {
        AttachmentScope {
            project_id: "p".into(),
            project_key: "cairn".into(),
            anchor,
        }
    }

    fn thread_anchor() -> AttachmentAnchor {
        AttachmentAnchor::Thread {
            id: "t1".into(),
            name: "harness".into(),
            parent: None,
        }
    }

    async fn store(
        db: &LocalDb,
        anchor: AttachmentAnchor,
        bytes: Vec<u8>,
        name: &str,
    ) -> StoredAttachment {
        store_attachment_bytes(
            db,
            &scope(anchor),
            bytes,
            name,
            None,
            &AttachmentProvenance::default(),
        )
        .await
        .unwrap()
    }

    fn reference_of(uri: &str) -> AttachmentRef {
        match parse_uri(uri) {
            Some(CairnResource::ProjectImage { reference, .. })
            | Some(CairnResource::ProjectAttachment { reference, .. }) => reference,
            other => panic!("{uri} did not parse as an attachment: {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_attachment_upload_waits_out_an_exclusive_writer() {
        let (_dir, db) = seeded_db().await;
        let holder = db.connect().await.unwrap();
        holder.execute("BEGIN IMMEDIATE", ()).await.unwrap();

        let upload = store(&db, AttachmentAnchor::Project, png(), "held.png");
        tokio::pin!(upload);
        tokio::select! {
            _ = &mut upload => panic!("upload finished while the exclusive writer was held"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
        }
        holder.execute("COMMIT", ()).await.unwrap();
        let stored = upload.await;
        assert_eq!(stored.ordinal, 1);
        let fetched = fetch_image(&db, "p", "cairn", &reference_of(&stored.uri))
            .await
            .unwrap();
        assert_eq!(fetched.bytes, png());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_uploads_deduplicate_bytes_and_mint_distinct_ordinals() {
        let (_dir, db) = seeded_db().await;
        let db = std::sync::Arc::new(db);
        let start = std::sync::Arc::new(tokio::sync::Barrier::new(16));
        let jobs: Vec<_> = (0..16)
            .map(|uploader| {
                let db = db.clone();
                let start = start.clone();
                tokio::spawn(async move {
                    start.wait().await;
                    let mut ordinals = Vec::new();
                    for n in 0..8 {
                        let bytes = if n % 2 == 0 {
                            png()
                        } else {
                            format!("file-{uploader}-{n}").into_bytes()
                        };
                        let stored = store(&db, AttachmentAnchor::Project, bytes, "upload").await;
                        ordinals.push(stored.ordinal);
                    }
                    ordinals
                })
            })
            .collect();
        let mut ordinals = Vec::new();
        for job in jobs {
            ordinals.extend(job.await.unwrap());
        }
        ordinals.sort_unstable();
        assert_eq!(ordinals, (1..=128).collect::<Vec<_>>());
        assert_eq!(
            db.query_opt("SELECT count(*) FROM cas_cache", (), |row| row.i64(0))
                .await
                .unwrap(),
            Some(65)
        );
    }

    #[tokio::test]
    async fn legacy_hash_permalink_survives_retention_even_after_dedup() {
        use crate::storage::retention::{run_rules, Eviction, EvictorBudget, EvictorState};

        let (_dir, db) = seeded_db().await;
        let hash = content_hash(&png());
        db.execute(
            "INSERT INTO cas_cache(hash, content, fetched_at) VALUES (?1, ?2, 1)",
            (hash.clone(), cairn_db::turso::Value::Blob(png())),
        )
        .await
        .unwrap();
        let reference = AttachmentRef::Hash(hash);
        let mut state = EvictorState::default();
        for dedup in [false, true] {
            if dedup {
                store(&db, AttachmentAnchor::Issue(1), png(), "duplicate.png").await;
                db.execute("DELETE FROM attachments WHERE project_id = 'p'", ())
                    .await
                    .unwrap();
            }
            let report = run_rules(
                &db,
                100_000,
                EvictorBudget::PRODUCTION,
                &mut state,
                &[Eviction::OrphanedInlineContent],
            )
            .await;
            assert!(report.rules[0].finished);
            assert_eq!(report.rules[0].error, None);
            assert_eq!(report.rules[0].rows, 0);
            assert_eq!(
                fetch_image(&db, "p", "cairn", &reference)
                    .await
                    .unwrap()
                    .bytes,
                png()
            );
        }
    }

    #[tokio::test]
    async fn a_failed_reference_insert_rolls_back_new_bytes() {
        let (_dir, db) = seeded_db().await;
        let bytes = png();
        let hash = content_hash(&bytes);
        let error = store_attachment_bytes(
            &db,
            &scope(AttachmentAnchor::Project),
            bytes,
            "a.png",
            None,
            &AttachmentProvenance {
                author_principal_json: Some("{}".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("attachment authorship"),
            "{error}"
        );
        assert!(db.get_content(&hash).await.unwrap().is_none());
        assert!(list_attachments(&db, "p", &AttachmentScopeRef::Project)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_minted_file_is_addressed_as_an_attachment() {
        let (_dir, db) = seeded_db().await;
        let stored = store(
            &db,
            AttachmentAnchor::Issue(4647),
            b"a,b\n1,2\n".to_vec(),
            "data.csv",
        )
        .await;
        assert_eq!(stored.media_type, "text/csv");
        assert_eq!(stored.byte_size, 8);
    }

    #[tokio::test]
    async fn ordinals_advance_per_scope_independently() {
        let (_dir, db) = seeded_db().await;
        let first = store(&db, AttachmentAnchor::Issue(7), png(), "a.png").await;
        let second = store(&db, AttachmentAnchor::Issue(7), png(), "b.png").await;
        let file = store(&db, AttachmentAnchor::Issue(7), b"notes".to_vec(), "n.txt").await;
        let other_issue = store(&db, AttachmentAnchor::Issue(8), png(), "a.png").await;
        let thread = store(&db, thread_anchor(), png(), "a.png").await;
        let projectwide = store(&db, AttachmentAnchor::Project, png(), "a.png").await;

        assert_eq!(first.uri, "cairn://p/cairn/7/images/1");
        assert_eq!(second.uri, "cairn://p/cairn/7/images/2");
        assert_eq!(file.uri, "cairn://p/cairn/7/attachments/3");
        assert_eq!(other_issue.uri, "cairn://p/cairn/8/images/1");
        assert_eq!(thread.uri, "cairn://p/cairn/harness/images/1");
        assert_eq!(projectwide.uri, "cairn://p/cairn/images/1");
    }

    #[tokio::test]
    async fn every_minted_form_resolves_back_to_the_bytes() {
        let (_dir, db) = seeded_db().await;
        for anchor in [
            AttachmentAnchor::Issue(3242),
            thread_anchor(),
            AttachmentAnchor::Project,
        ] {
            let stored = store(&db, anchor, png(), "a.png").await;
            let fetched = fetch_attachment(&db, "p", "cairn", &reference_of(&stored.uri))
                .await
                .unwrap();
            assert_eq!(fetched.bytes, png());
            assert_eq!(fetched.media_type, "image/png");
        }
    }

    #[tokio::test]
    async fn a_legacy_hash_uri_still_resolves_as_a_permalink() {
        let (_dir, db) = seeded_db().await;
        store(&db, AttachmentAnchor::Issue(1), png(), "a.png").await;
        let reference = AttachmentRef::Hash(content_hash(&png()));
        assert_eq!(
            fetch_attachment(&db, "p", "cairn", &reference)
                .await
                .unwrap()
                .bytes,
            png()
        );
    }

    #[tokio::test]
    async fn an_unminted_reference_is_reported_not_silently_empty() {
        let (_dir, db) = seeded_db().await;
        assert!(matches!(
            resolve_attachment(&db, "p", "cairn", &AttachmentScopeRef::Project, 4).await,
            Err(AttachmentError::Unregistered { .. })
        ));
        assert!(matches!(
            resolve_attachment(
                &db,
                "p",
                "cairn",
                &AttachmentScopeRef::Thread(cairn_uri::ThreadHome::top("absent")),
                1
            )
            .await,
            Err(AttachmentError::Unregistered { .. })
        ));
    }

    #[tokio::test]
    async fn identical_bytes_are_stored_once_with_distinct_records() {
        let (_dir, db) = seeded_db().await;
        let first = store_attachment_bytes(
            &db,
            &scope(AttachmentAnchor::Issue(1)),
            png(),
            "a.png",
            None,
            &AttachmentProvenance {
                origin_node_uri: Some("cairn://p/cairn/1/1/builder".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let second = store_attachment_bytes(
            &db,
            &scope(AttachmentAnchor::Issue(1)),
            png(),
            "a.png",
            None,
            &AttachmentProvenance {
                origin_node_uri: Some("cairn://p/cairn/1/1/planner".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_ne!(first.uri, second.uri);

        let blobs = db
            .query_all("SELECT COUNT(*) FROM cas_cache", (), |r| {
                Ok(r.get::<i64>(0)?)
            })
            .await
            .unwrap();
        let refs = db
            .query_all("SELECT COUNT(*) FROM attachments", (), |r| {
                Ok(r.get::<i64>(0)?)
            })
            .await
            .unwrap();
        assert_eq!(blobs, vec![1], "content addressing deduplicates bytes");
        assert_eq!(refs, vec![2], "each attach act keeps its own address");

        let origins = list_attachments(&db, "p", &AttachmentScopeRef::Issue(1))
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.origin_node_uri)
            .collect::<Vec<_>>();
        assert_eq!(
            origins,
            vec![
                Some("cairn://p/cairn/1/1/builder".to_string()),
                Some("cairn://p/cairn/1/1/planner".to_string()),
            ],
            "each record keeps its own provenance"
        );
    }

    #[tokio::test]
    async fn a_scope_enumerates_its_attachments_densely_from_one() {
        let (_dir, db) = seeded_db().await;
        for _ in 0..3 {
            store(&db, AttachmentAnchor::Issue(444), png(), "a.png").await;
        }
        store(&db, thread_anchor(), png(), "a.png").await;
        store(&db, AttachmentAnchor::Project, png(), "a.png").await;

        let issue = list_attachments(&db, "p", &AttachmentScopeRef::Issue(444))
            .await
            .unwrap();
        assert_eq!(
            issue.iter().map(|row| row.ordinal).collect::<Vec<_>>(),
            vec![1, 2, 3],
            "an issue's attachments enumerate densely from 1, in order"
        );
        for (scope, expected) in [
            (
                AttachmentScopeRef::Thread(cairn_uri::ThreadHome::top("harness")),
                vec![1],
            ),
            (AttachmentScopeRef::Project, vec![1]),
        ] {
            let rows = list_attachments(&db, "p", &scope).await.unwrap();
            assert_eq!(
                rows.iter().map(|row| row.ordinal).collect::<Vec<_>>(),
                expected,
                "{scope:?} counts separately from every other scope"
            );
        }
        assert!(
            list_attachments(&db, "p", &AttachmentScopeRef::Issue(999))
                .await
                .unwrap()
                .is_empty(),
            "a scope with no attachments enumerates empty rather than erroring"
        );
    }

    #[tokio::test]
    async fn a_constructed_sibling_address_resolves_to_that_sibling() {
        let (_dir, db) = seeded_db().await;
        store(&db, AttachmentAnchor::Issue(444), png(), "a.png").await;
        let csv = b"x,y\n1,2\n".to_vec();
        store(&db, AttachmentAnchor::Issue(444), csv.clone(), "d.csv").await;

        let constructed = format!(
            "{}/2",
            cairn_uri::build_project_attachments_uri("cairn", &AttachmentScopeRef::Issue(444))
        );
        assert_eq!(
            fetch_attachment(&db, "p", "cairn", &reference_of(&constructed))
                .await
                .unwrap()
                .bytes,
            csv
        );
    }

    #[tokio::test]
    async fn an_unregistered_reference_preserves_the_lowercase_project_key() {
        let (_dir, db) = seeded_db().await;
        let error = resolve_attachment(&db, "p", "cairn", &AttachmentScopeRef::Issue(3242), 1)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "no attachment is registered at cairn://p/cairn/3242/attachments/1"
        );
    }

    #[tokio::test]
    async fn an_image_address_refuses_a_non_image_and_names_the_one_that_works() {
        let (_dir, db) = seeded_db().await;
        store(
            &db,
            AttachmentAnchor::Issue(5),
            b"plain notes".to_vec(),
            "n.txt",
        )
        .await;
        let reference = AttachmentRef::Scoped {
            scope: AttachmentScopeRef::Issue(5),
            ordinal: 1,
        };
        fetch_image(&db, "p", "cairn", &reference)
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn ingest_enforces_its_bounds_and_sanitizes_its_names() {
        let (_dir, db) = seeded_db().await;
        let oversized = store_attachment_bytes(
            &db,
            &scope(AttachmentAnchor::Project),
            vec![0; MAX_ATTACHMENT_BYTES + 1],
            "huge.bin",
            None,
            &AttachmentProvenance::default(),
        )
        .await;
        assert_eq!(
            oversized,
            Err(AttachmentError::Oversized {
                size: MAX_ATTACHMENT_BYTES + 1
            })
        );
        assert_eq!(
            store_attachment_bytes(
                &db,
                &scope(AttachmentAnchor::Project),
                Vec::new(),
                "empty.txt",
                None,
                &AttachmentProvenance::default(),
            )
            .await,
            Err(AttachmentError::Empty)
        );

        let escaped = store(
            &db,
            AttachmentAnchor::Project,
            b"root:x:0:0".to_vec(),
            "../../etc/passwd",
        )
        .await;
        assert_eq!(escaped.file_name, "passwd");
    }

    #[test]
    fn media_type_is_measured_from_bytes_not_claimed_by_a_name() {
        assert_eq!(measure_media_type(&png(), "notes.txt"), "image/png");
        assert_eq!(
            measure_media_type(b"%PDF-1.7\n", "anything"),
            "application/pdf"
        );
        assert_eq!(measure_media_type(b"a,b\n1,2\n", "data.csv"), "text/csv");
        assert_eq!(
            measure_media_type(b"{\"a\":1}", "x.json"),
            "application/json"
        );
        assert_eq!(measure_media_type(b"hello", "x.unknown"), "text/plain");
        for prose in ["GIF89a opens a GIF", "RIFF....WEBP opens a WebP"] {
            assert_eq!(measure_media_type(prose.as_bytes(), "notes"), "text/plain");
        }
        assert_eq!(
            measure_media_type(&[0u8, 1, 2, 3, 200], "x.txt"),
            "application/octet-stream"
        );
    }

    #[test]
    fn audio_is_measured_from_its_container_signature() {
        let id3 = b"ID3\x04\x00\x00\x00\x00\x00\x00\xff\xfb\x90\x64";
        assert_eq!(measure_media_type(id3, "clip.bin"), "audio/mpeg");
        let frame = [0xFFu8, 0xFB, 0x90, 0x64, 0x00, 0x00];
        assert_eq!(measure_media_type(&frame, "clip"), "audio/mpeg");
        let frame = [0xFFu8, 0xF3, 0x64, 0xC4, 0x00, 0x00];
        assert_eq!(measure_media_type(&frame, "clip"), "audio/mpeg");
        assert_eq!(
            measure_media_type(b"OggS\x00\x02\x00\x00\x00\x00", "clip"),
            "audio/ogg"
        );
        assert_eq!(
            measure_media_type(b"RIFF\x24\x00\x00\x00WAVEfmt ", "clip"),
            "audio/wav"
        );
        assert_eq!(
            measure_media_type(b"RIFF\x24\x00\x00\x00WEBPVP8 ", "clip"),
            "image/webp"
        );
    }

    #[test]
    fn audio_signatures_do_not_claim_neighbouring_bytes() {
        assert_eq!(
            measure_media_type(&[0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10], "photo"),
            "image/jpeg"
        );
        assert_eq!(
            measure_media_type(&[0xFF, 0xFE, b'h', 0x00, b'i', 0x00], "notes.txt"),
            "application/octet-stream"
        );
        assert_eq!(
            measure_media_type(b"ID3 tags, a primer", "notes.md"),
            "text/markdown"
        );
    }

    #[test]
    fn filenames_cannot_escape_a_single_path_component() {
        assert_eq!(sanitize_attachment_name(".."), "attachment");
        assert_eq!(sanitize_attachment_name(""), "attachment");
        assert_eq!(sanitize_attachment_name("a b;rm -rf.txt"), "a_b_rm_-rf.txt");
    }

    #[tokio::test]
    async fn the_scope_check_rejects_every_mismatched_combination() {
        let (_dir, db) = seeded_db().await;
        for sql in [
            "INSERT INTO attachments (project_id, scope, scope_key, issue_number, thread_id,
                 ordinal, content_hash, kind, file_name, created_at)
             VALUES ('p','thread','t1',7,'t1',1,'h','file','f',1)",
            "INSERT INTO attachments (project_id, scope, scope_key, issue_number,
                 ordinal, content_hash, kind, file_name, created_at)
             VALUES ('p','issue','9',7,1,'h','file','f',1)",
            "INSERT INTO attachments (project_id, scope, scope_key,
                 ordinal, content_hash, kind, file_name, created_at)
             VALUES ('p','project','7',1,'h','file','f',1)",
            "INSERT INTO attachments (project_id, scope, scope_key,
                 ordinal, content_hash, kind, file_name, created_at)
             VALUES ('p','node','',1,'h','file','f',1)",
            "INSERT INTO attachments (project_id, scope, scope_key,
                 ordinal, content_hash, kind, file_name, created_at)
             VALUES ('p','project','',1,'h','video','f',1)",
        ] {
            assert!(db.execute(sql, ()).await.is_err(), "accepted: {sql}");
        }
    }

    #[tokio::test]
    async fn attribution_is_paired_and_immutable() {
        let (_dir, db) = seeded_db().await;
        assert!(
            db.execute(
                "INSERT INTO attachments (project_id, scope, scope_key, ordinal, content_hash,
                     kind, file_name, created_at, author_principal_json)
                 VALUES ('p','project','',1,'h','file','f',1,'principal')",
                (),
            )
            .await
            .is_err(),
            "a principal without an appearance is refused"
        );
        db.execute(
            "INSERT INTO attachments (project_id, scope, scope_key, ordinal, content_hash,
                 kind, file_name, created_at, author_principal_json, appearance_snapshot_json)
             VALUES ('p','project','',1,'h','file','f',1,'principal','appearance')",
            (),
        )
        .await
        .unwrap();
        for update in [
            "UPDATE attachments SET author_principal_json='changed',
                appearance_snapshot_json='changed' WHERE ordinal = 1",
            "UPDATE attachments SET author_principal_json=NULL,
                appearance_snapshot_json=NULL WHERE ordinal = 1",
        ] {
            assert!(db.execute(update, ()).await.is_err(), "accepted: {update}");
        }
    }

    #[tokio::test]
    async fn deleting_a_thread_takes_only_its_own_attachments() {
        let (_dir, db) = seeded_db().await;
        store(&db, thread_anchor(), png(), "a.png").await;
        store(&db, AttachmentAnchor::Issue(3), png(), "a.png").await;
        store(&db, AttachmentAnchor::Project, png(), "a.png").await;

        db.execute("DELETE FROM threads WHERE id = 't1'", ())
            .await
            .unwrap();

        assert!(list_attachments(
            &db,
            "p",
            &AttachmentScopeRef::Thread(cairn_uri::ThreadHome::top("harness"))
        )
        .await
        .unwrap()
        .is_empty());
        for scope in [AttachmentScopeRef::Issue(3), AttachmentScopeRef::Project] {
            assert_eq!(
                list_attachments(&db, "p", &scope).await.unwrap().len(),
                1,
                "{scope:?} is untouched by a thread deletion"
            );
        }
    }

    fn removal(reason: &str, include_shared: bool) -> RemovalRequest {
        RemovalRequest {
            removed_by: "the desktop operator".into(),
            reason: reason.into(),
            decision_id: Some("decision-1".into()),
            include_shared,
        }
    }

    #[tokio::test]
    async fn removing_an_object_deletes_its_bytes_and_every_address_shows_the_tombstone() {
        let (_dir, db) = seeded_db().await;
        let stored = store(&db, AttachmentAnchor::Issue(6110), png(), "screen.png").await;
        let hash = content_hash(&png());

        let outcome = remove_attachment(
            &db,
            "p",
            "cairn",
            &AttachmentScopeRef::Issue(6110),
            1,
            &removal("captured private data by mistake", false),
        )
        .await
        .unwrap();
        assert!(outcome.bytes_deleted);
        assert!(!outcome.already_removed);
        assert_eq!(outcome.tombstoned, vec![stored.uri.clone()]);
        assert_eq!(db.get_content(&hash).await.unwrap(), None);

        for uri in [
            stored.uri.clone(),
            "cairn://p/cairn/6110/attachments/1".to_string(),
            format!("cairn://p/cairn/images/{hash}"),
        ] {
            let error = fetch_attachment(&db, "p", "cairn", &reference_of(&uri))
                .await
                .unwrap_err();
            assert!(
                matches!(error, AttachmentError::Removed { .. }),
                "{uri}: {error}"
            );
        }

        let rows = list_attachments(&db, "p", &AttachmentScopeRef::Issue(6110))
            .await
            .unwrap();
        let tombstone = rows[0]
            .removal
            .as_ref()
            .expect("the row keeps its tombstone");
        assert_eq!(tombstone.decision_id.as_deref(), Some("decision-1"));
        assert!(rows[0].retired_at.is_some());

        let again = remove_attachment(
            &db,
            "p",
            "cairn",
            &AttachmentScopeRef::Issue(6110),
            1,
            &removal("again", false),
        )
        .await
        .unwrap();
        assert!(again.already_removed, "a second removal changes nothing");
        assert_eq!(
            list_attachments(&db, "p", &AttachmentScopeRef::Issue(6110))
                .await
                .unwrap()[0]
                .removal
                .as_ref()
                .unwrap()
                .reason,
            "captured private data by mistake",
            "the first tombstone stands"
        );
    }

    #[tokio::test]
    async fn shared_bytes_are_refused_with_their_references_unless_included() {
        let (_dir, db) = seeded_db().await;
        store(&db, AttachmentAnchor::Issue(1), png(), "a.png").await;
        let before = removal_preflight(&db, "p", "cairn", &AttachmentScopeRef::Issue(1), 1, false)
            .await
            .unwrap();
        assert!(before.others.is_empty());
        store(&db, AttachmentAnchor::Issue(2), png(), "b.png").await;
        store(&db, AttachmentAnchor::Issue(3), png(), "c.png").await;
        retire_attachment(&db, "p", "cairn", &AttachmentScopeRef::Issue(3), 1)
            .await
            .unwrap();
        let hash = content_hash(&png());

        let refused = remove_attachment(
            &db,
            "p",
            "cairn",
            &AttachmentScopeRef::Issue(1),
            1,
            &removal("private", false),
        )
        .await
        .unwrap_err();
        assert_eq!(
            refused,
            AttachmentError::SharedContent {
                uri: "cairn://p/cairn/1/images/1".into(),
                others: vec!["cairn://p/cairn/2/images/1".into()],
            }
        );
        assert_eq!(db.get_content(&hash).await.unwrap(), Some(png()));
        assert!(fetch_attachment(
            &db,
            "p",
            "cairn",
            &reference_of("cairn://p/cairn/1/images/1")
        )
        .await
        .is_ok());

        let outcome = remove_attachment(
            &db,
            "p",
            "cairn",
            &AttachmentScopeRef::Issue(1),
            1,
            &removal("private", true),
        )
        .await
        .unwrap();
        assert_eq!(
            outcome.tombstoned,
            vec![
                "cairn://p/cairn/1/images/1".to_string(),
                "cairn://p/cairn/2/images/1".to_string(),
                "cairn://p/cairn/3/images/1".to_string(),
            ]
        );
        assert_eq!(db.get_content(&hash).await.unwrap(), None);
        for issue in [1, 2, 3] {
            let rows = list_attachments(&db, "p", &AttachmentScopeRef::Issue(issue))
                .await
                .unwrap();
            assert!(rows[0].removal.is_some(), "issue {issue} keeps a tombstone");
        }
    }

    #[tokio::test]
    async fn a_removal_needs_a_reason_and_changes_nothing_without_one() {
        let (_dir, db) = seeded_db().await;
        store(&db, AttachmentAnchor::Issue(1), png(), "a.png").await;
        assert_eq!(
            remove_attachment(
                &db,
                "p",
                "cairn",
                &AttachmentScopeRef::Issue(1),
                1,
                &removal("   ", false),
            )
            .await,
            Err(AttachmentError::ReasonRequired)
        );
        assert_eq!(
            db.get_content(&content_hash(&png())).await.unwrap(),
            Some(png())
        );
    }

    #[tokio::test]
    async fn retiring_a_reference_stops_the_address_and_keeps_the_object() {
        let (_dir, db) = seeded_db().await;
        let stored = store(&db, AttachmentAnchor::Issue(1), png(), "a.png").await;
        let reference = reference_of(&stored.uri);

        let retired = retire_attachment(&db, "p", "cairn", &AttachmentScopeRef::Issue(1), 1)
            .await
            .unwrap();
        assert!(retired.retired_at.is_some());
        assert!(matches!(
            fetch_attachment(&db, "p", "cairn", &reference).await,
            Err(AttachmentError::Retired { .. })
        ));

        let rows = list_attachments(&db, "p", &AttachmentScopeRef::Issue(1))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "a retired reference is listed, not erased");
        assert_eq!(
            db.get_content(&content_hash(&png()))
                .await
                .unwrap()
                .unwrap(),
            png(),
            "retirement leaves the object exactly where it was"
        );
    }
}
