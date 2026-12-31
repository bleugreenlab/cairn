use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::SystemTime;

const FINGERPRINT_BYTES: u64 = 4096;
const REPAIR_INDEX_CAPACITY: usize = 1024;

#[derive(Clone, Copy)]
struct RepairIndexEntry {
    validated_len: u64,
    fingerprint: u64,
    modified: Option<SystemTime>,
    identity: Option<FileIdentity>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    file: u64,
}

#[cfg(unix)]
fn file_identity(metadata: &std::fs::Metadata) -> Option<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    Some(FileIdentity {
        device: metadata.dev(),
        file: metadata.ino(),
    })
}

#[cfg(not(unix))]
fn file_identity(_metadata: &std::fs::Metadata) -> Option<FileIdentity> {
    // WHY: std exposes no stable cross-platform file id.
    None
}

type RepairIndexKey = (PathBuf, String);

struct RepairIndex {
    entries: HashMap<RepairIndexKey, RepairIndexEntry>,
    insertion_order: VecDeque<RepairIndexKey>,
    capacity: usize,
}

impl RepairIndex {
    fn new() -> Self {
        Self::with_capacity(REPAIR_INDEX_CAPACITY)
    }

    fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: HashMap::with_capacity(capacity),
            insertion_order: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    fn get(&self, key: &RepairIndexKey) -> Option<&RepairIndexEntry> {
        self.entries.get(key)
    }

    fn insert(&mut self, key: RepairIndexKey, entry: RepairIndexEntry) {
        if let Some(existing) = self.entries.get_mut(&key) {
            *existing = entry;
            return;
        }
        if self.entries.len() == self.capacity {
            if let Some(oldest) = self.insertion_order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
        self.insertion_order.push_back(key.clone());
        self.entries.insert(key, entry);
    }

    fn remove(&mut self, key: &RepairIndexKey) {
        if self.entries.remove(key).is_some() {
            self.insertion_order.retain(|queued| queued != key);
        }
    }

    #[cfg(test)]
    fn contains_key(&self, key: &RepairIndexKey) -> bool {
        self.entries.contains_key(key)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

fn repair_index() -> &'static Mutex<RepairIndex> {
    static INDEX: OnceLock<Mutex<RepairIndex>> = OnceLock::new();
    INDEX.get_or_init(|| Mutex::new(RepairIndex::new()))
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RepairPass {
    pub transcript_found: bool,
    pub bytes_read: u64,
    pub lines_parsed: usize,
    pub used_full_scan: bool,
}

const ELISION_MARKER: &str =
    "[Cairn elided an empty content block here so this conversation could resume.]";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairAction {
    DroppedEmptyText,
    SubstitutedElisionMarker,
}

impl RepairAction {
    fn label(self) -> &'static str {
        match self {
            RepairAction::DroppedEmptyText => "dropped empty text block",
            RepairAction::SubstitutedElisionMarker => "substituted elision marker",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptRepair {
    pub entry: usize,
    pub uuid: Option<String>,
    pub role: String,
    pub block: usize,
    pub action: RepairAction,
}

pub fn repair_before_resume(config_dir: &Path, working_dir: &Path, backend_id: &str) -> RepairPass {
    let Some(path) = transcript_path(config_dir, working_dir, backend_id) else {
        log::debug!("No Claude transcript found for session {backend_id}; skipping repair");
        return RepairPass::default();
    };

    let mut index = repair_index()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    RepairPass {
        transcript_found: true,
        ..repair_path(&path, backend_id, &mut index)
    }
}

fn repair_path(path: &Path, backend_id: &str, index: &mut RepairIndex) -> RepairPass {
    let canonical_path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let key = (canonical_path, backend_id.to_string());
    let mut pass = RepairPass::default();
    if let Some(previous) = index.get(&key).copied() {
        if let Ok(metadata) = std::fs::metadata(path) {
            let len = metadata.len();
            let identity = file_identity(&metadata);
            let same_identity = previous.identity.is_none() || previous.identity == identity;
            if same_identity
                && len == previous.validated_len
                && metadata.modified().ok() == previous.modified
            {
                return pass;
            }
            // WHY: an in-place edit before the old EOF cannot be detected portably without
            // rereading the prefix, so appends trust file identity plus this fingerprint.
            if same_identity
                && len > previous.validated_len
                && fingerprint_at(path, previous.validated_len, &mut pass)
                    == Some(previous.fingerprint)
            {
                if let Some(fingerprint) =
                    validate_appended_tail(path, previous.validated_len, len, &mut pass)
                {
                    index.insert(
                        key,
                        RepairIndexEntry {
                            validated_len: len,
                            fingerprint,
                            modified: metadata.modified().ok(),
                            identity,
                        },
                    );
                    return pass;
                }
            }
        }
    }

    pass.used_full_scan = true;
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) => {
            log::warn!(
                "Could not read Claude transcript {}: {error}",
                path.display()
            );
            index.remove(&key);
            return pass;
        }
    };
    pass.bytes_read += bytes.len() as u64;
    let complete = bytes.ends_with(b"\n");
    let Ok(contents) = String::from_utf8(bytes) else {
        log::warn!(
            "Claude transcript {} is not valid UTF-8; leaving it untouched",
            path.display()
        );
        index.remove(&key);
        return pass;
    };
    let certain = lines_are_json(&contents, &mut pass.lines_parsed);
    if let Some((repaired, repairs)) = repair_transcript(&contents) {
        if let Err(error) = write_atomic(path, &repaired) {
            log::warn!(
                "Could not rewrite repaired Claude transcript {}: {error}",
                path.display()
            );
            index.remove(&key);
            return pass;
        }
        log_repairs(path, backend_id, &repairs);
        let repaired_bytes = repaired.as_bytes();
        if complete && certain {
            if let Ok(metadata) = std::fs::metadata(path) {
                index.insert(
                    key,
                    RepairIndexEntry {
                        validated_len: repaired_bytes.len() as u64,
                        fingerprint: fingerprint(repaired_bytes),
                        modified: metadata.modified().ok(),
                        identity: file_identity(&metadata),
                    },
                );
            } else {
                index.remove(&key);
            }
        } else {
            index.remove(&key);
        }
    } else if complete && certain {
        if let Ok(metadata) = std::fs::metadata(path) {
            index.insert(
                key,
                RepairIndexEntry {
                    validated_len: contents.len() as u64,
                    fingerprint: fingerprint(contents.as_bytes()),
                    modified: metadata.modified().ok(),
                    identity: file_identity(&metadata),
                },
            );
        } else {
            index.remove(&key);
        }
    } else {
        index.remove(&key);
    }
    pass
}

fn validate_appended_tail(
    path: &Path,
    offset: u64,
    len: u64,
    pass: &mut RepairPass,
) -> Option<u64> {
    let mut file = std::fs::File::open(path).ok()?;
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut bytes = Vec::with_capacity((len - offset) as usize);
    file.read_to_end(&mut bytes).ok()?;
    pass.bytes_read += bytes.len() as u64;
    if !bytes.ends_with(b"\n") {
        return None;
    }
    let tail = std::str::from_utf8(&bytes).ok()?;
    if !lines_are_json(tail, &mut pass.lines_parsed) || repair_transcript(tail).is_some() {
        return None;
    }
    fingerprint_at(path, len, pass)
}

fn lines_are_json(contents: &str, parsed: &mut usize) -> bool {
    contents
        .lines()
        .filter(|line| !line.trim().is_empty())
        .all(|line| {
            *parsed += 1;
            serde_json::from_str::<Value>(line).is_ok()
        })
}

fn fingerprint_at(path: &Path, offset: u64, pass: &mut RepairPass) -> Option<u64> {
    let start = offset.saturating_sub(FINGERPRINT_BYTES);
    let mut file = std::fs::File::open(path).ok()?;
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = vec![0; (offset - start) as usize];
    file.read_exact(&mut bytes).ok()?;
    pass.bytes_read += bytes.len() as u64;
    Some(fingerprint(&bytes))
}

fn fingerprint(bytes: &[u8]) -> u64 {
    let tail = &bytes[bytes.len().saturating_sub(FINGERPRINT_BYTES as usize)..];
    let mut hasher = DefaultHasher::new();
    tail.hash(&mut hasher);
    hasher.finish()
}

fn log_repairs(path: &Path, backend_id: &str, repairs: &[TranscriptRepair]) {
    log::warn!(
        "Repaired {} rejectable content block(s) in Claude transcript {} before resuming session {backend_id}",
        repairs.len(), path.display()
    );
    for repair in repairs {
        log::warn!(
            "  entry #{} (uuid={}, role={}) block #{}: {}",
            repair.entry,
            repair.uuid.as_deref().unwrap_or("unknown"),
            repair.role,
            repair.block,
            repair.action.label()
        );
    }
}

pub fn repair_transcript(contents: &str) -> Option<(String, Vec<TranscriptRepair>)> {
    let mut repairs = Vec::new();
    let mut out = String::with_capacity(contents.len());
    for (index, line) in contents.lines().enumerate() {
        match repair_entry(index, line, &mut repairs) {
            Some(rewritten) => out.push_str(&rewritten),
            None => out.push_str(line),
        }
        out.push('\n');
    }
    (!repairs.is_empty()).then_some((out, repairs))
}

fn repair_entry(index: usize, line: &str, repairs: &mut Vec<TranscriptRepair>) -> Option<String> {
    if line.trim().is_empty() {
        return None;
    }
    let mut entry: Value = serde_json::from_str(line).ok()?;
    let role = match entry.get("type").and_then(Value::as_str) {
        Some(role @ ("user" | "assistant")) => role.to_string(),
        _ => return None,
    };
    let uuid = entry
        .get("uuid")
        .and_then(Value::as_str)
        .map(str::to_string);
    let content = entry.get_mut("message")?.get_mut("content")?;

    let found = repair_content(content);
    if found.is_empty() {
        return None;
    }
    repairs.extend(found.into_iter().map(|(block, action)| TranscriptRepair {
        entry: index,
        uuid: uuid.clone(),
        role: role.clone(),
        block,
        action,
    }));
    Some(entry.to_string())
}

fn repair_content(content: &mut Value) -> Vec<(usize, RepairAction)> {
    match content {
        Value::String(text) if text.trim().is_empty() => {
            *content = Value::String(ELISION_MARKER.to_string());
            vec![(0, RepairAction::SubstitutedElisionMarker)]
        }
        Value::Array(blocks) => {
            let empty: Vec<usize> = blocks
                .iter()
                .enumerate()
                .filter(|(_, block)| is_empty_text_block(block))
                .map(|(index, _)| index)
                .collect();
            if blocks.is_empty() {
                blocks.push(marker_block());
                return vec![(0, RepairAction::SubstitutedElisionMarker)];
            }
            if empty.is_empty() {
                return Vec::new();
            }
            let nothing_left = empty.len() == blocks.len();
            blocks.retain(|block| !is_empty_text_block(block));
            let action = if nothing_left {
                blocks.push(marker_block());
                RepairAction::SubstitutedElisionMarker
            } else {
                RepairAction::DroppedEmptyText
            };
            empty.into_iter().map(|index| (index, action)).collect()
        }
        _ => Vec::new(),
    }
}

fn is_empty_text_block(block: &Value) -> bool {
    block.get("type").and_then(Value::as_str) == Some("text")
        && block
            .get("text")
            .and_then(Value::as_str)
            .map(|text| text.trim().is_empty())
            .unwrap_or(true)
}

fn marker_block() -> Value {
    json!({ "type": "text", "text": ELISION_MARKER })
}

fn transcript_path(
    claude_config_dir: &Path,
    working_dir: &Path,
    backend_id: &str,
) -> Option<PathBuf> {
    find_in_projects(
        &claude_config_dir.join(cairn_common::claude_stores::CLAUDE_PROJECTS_DIR),
        Some(working_dir),
        backend_id,
    )
}

pub fn transcript_present(stores: &[PathBuf], backend_id: &str) -> bool {
    stores
        .iter()
        .any(|projects| find_in_projects(projects, None, backend_id).is_some())
}

fn find_in_projects(
    projects: &Path,
    working_dir: Option<&Path>,
    backend_id: &str,
) -> Option<PathBuf> {
    // WHY: the id becomes a file name, so only the CLI's uuid shape may reach the filesystem.
    if backend_id.is_empty()
        || !backend_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-')
    {
        return None;
    }
    let file_name = format!("{backend_id}.jsonl");

    if let Some(working_dir) = working_dir {
        // WHY: the CLI records its cwd after the OS resolves it (macOS `/var` is `/private/var`).
        let resolved =
            std::fs::canonicalize(working_dir).unwrap_or_else(|_| working_dir.to_path_buf());
        let direct = projects.join(mangle_cwd(&resolved)).join(&file_name);
        if direct.is_file() {
            return Some(direct);
        }
    }

    std::fs::read_dir(projects)
        .ok()?
        .flatten()
        .map(|entry| entry.path().join(&file_name))
        .find(|candidate| candidate.is_file())
}

pub(super) fn start_folder_name() -> String {
    let folder = cairn_common::agent_start::folder();
    mangle_cwd(&folder.canonicalize().unwrap_or(folder))
}

fn mangle_cwd(path: &Path) -> String {
    path.to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

fn write_atomic(path: &Path, contents: &str) -> std::io::Result<()> {
    let temp = path.with_extension("jsonl.cairn-repair");
    std::fs::write(&temp, contents)?;
    if let Ok(metadata) = std::fs::metadata(path) {
        let _ = std::fs::set_permissions(&temp, metadata.permissions());
    }
    std::fs::rename(&temp, path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn poisoned_transcript() -> String {
        [
            r#"{"type":"user","uuid":"u1","message":{"role":"user","content":"try recreating the pr"}}"#,
            r#"{"type":"assistant","uuid":"a1","message":{"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"sig"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"assistant","uuid":"a2","message":{"role":"assistant","content":[{"type":"text","text":""}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"user","uuid":"u2","isMeta":true,"message":{"role":"user","content":"[Your previous response had no visible output.]"}}"#,
        ]
        .join("\n")
            + "\n"
    }

    fn content_of(line: &str) -> Value {
        serde_json::from_str::<Value>(line).unwrap()["message"]["content"].clone()
    }

    #[test]
    fn empty_text_block_is_replaced_and_reported_with_position_and_origin() {
        let (repaired, repairs) = repair_transcript(&poisoned_transcript()).unwrap();

        assert_eq!(repairs.len(), 1);
        let repair = &repairs[0];
        assert_eq!(repair.action, RepairAction::SubstitutedElisionMarker);

        let lines: Vec<&str> = repaired.lines().collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(content_of(lines[2])[0]["text"], json!(ELISION_MARKER));
        let original: Vec<String> = poisoned_transcript().lines().map(str::to_string).collect();
        assert_eq!(lines[0], original[0]);
        assert_eq!(lines[1], original[1]);
        assert_eq!(lines[3], original[3]);
    }

    #[test]
    fn empty_text_beside_a_tool_use_is_dropped_not_substituted() {
        let line = r#"{"type":"assistant","uuid":"a1","message":{"role":"assistant","content":[{"type":"text","text":"   "},{"type":"tool_use","id":"toolu_1","name":"read","input":{}}]}}"#;
        let (repaired, repairs) = repair_transcript(&format!("{line}\n")).unwrap();
        assert_eq!(repairs.len(), 1);
        assert_eq!(repairs[0].action, RepairAction::DroppedEmptyText);
        let content = content_of(repaired.lines().next().unwrap());
        assert_eq!(content.as_array().unwrap().len(), 1);
        assert_eq!(content[0]["type"], json!("tool_use"));
    }

    #[test]
    fn empty_string_content_and_empty_array_content_both_get_the_marker() {
        let transcript = concat!(
            r#"{"type":"user","uuid":"u1","message":{"role":"user","content":""}}"#,
            "\n",
            r#"{"type":"assistant","uuid":"a1","message":{"role":"assistant","content":[]}}"#,
            "\n"
        );
        let (repaired, repairs) = repair_transcript(transcript).unwrap();
        assert_eq!(repairs.len(), 2);
        assert!(repairs
            .iter()
            .all(|repair| repair.action == RepairAction::SubstitutedElisionMarker));
        let lines: Vec<&str> = repaired.lines().collect();
        assert_eq!(content_of(lines[0]), json!(ELISION_MARKER));
        assert_eq!(content_of(lines[1])[0]["text"], json!(ELISION_MARKER));
    }

    #[test]
    fn signed_empty_thinking_blocks_and_dangling_tool_uses_are_not_touched() {
        let transcript = concat!(
            r#"{"type":"assistant","uuid":"a1","message":{"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"sig"}]}}"#,
            "\n",
            r#"{"type":"assistant","uuid":"a2","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"run","input":{}}]}}"#,
            "\n"
        );
        assert!(repair_transcript(transcript).is_none());
    }

    #[test]
    fn unparseable_and_blank_lines_survive_verbatim() {
        let transcript = concat!(
            r#"{"type":"assistant","uuid":"a1","message":{"role":"assistant","content":[{"type":"text","text":""}]}}"#,
            "\n",
            "{not json at all\n",
            "\n"
        );
        let (repaired, repairs) = repair_transcript(transcript).unwrap();
        assert_eq!(repairs.len(), 1);
        let lines: Vec<&str> = repaired.lines().collect();
        assert_eq!(lines[1], "{not json at all");
        assert_eq!(lines[2], "");
    }

    #[test]
    fn cwd_mangling_matches_the_cli_convention() {
        assert_eq!(
            mangle_cwd(Path::new(
                "/Users/mitch/.cairn/scratch/cairn.3263.1.builder"
            )),
            "-Users-mitch--cairn-scratch-cairn-3263-1-builder"
        );
    }

    #[test]
    fn transcript_path_finds_the_session_and_refuses_a_traversing_id() {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join("profile");
        let cwd = temp.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();
        let resolved = std::fs::canonicalize(&cwd).unwrap();
        let project_dir = config.join("projects").join(mangle_cwd(&resolved));
        std::fs::create_dir_all(&project_dir).unwrap();
        let transcript = project_dir.join("session-1.jsonl");
        std::fs::write(&transcript, "{}\n").unwrap();

        assert_eq!(
            transcript_path(&config, &cwd, "session-1"),
            Some(transcript.clone())
        );
        assert_eq!(
            transcript_path(&config, temp.path(), "session-1"),
            Some(transcript)
        );
        assert_eq!(transcript_path(&config, &cwd, "missing"), None);
        assert_eq!(transcript_path(&config, &cwd, "../escape"), None);
    }

    #[test]
    fn a_transcript_is_present_in_either_store_and_a_traversing_id_never_is() {
        let temp = tempfile::tempdir().unwrap();
        let stores = cairn_common::claude_stores::claude_transcript_stores(temp.path());
        let managed = stores[0].join("-work-a");
        let api_key = stores[1].join("-work-b");
        std::fs::create_dir_all(&managed).unwrap();
        std::fs::create_dir_all(&api_key).unwrap();
        std::fs::write(managed.join("in-managed.jsonl"), "{}\n").unwrap();
        std::fs::write(api_key.join("in-api-key.jsonl"), "{}\n").unwrap();

        assert!(transcript_present(&stores, "in-managed"));
        assert!(transcript_present(&stores, "in-api-key"));
        assert!(!transcript_present(&stores, "missing"));
        assert!(!transcript_present(&stores, "../-work-a/in-managed"));
        assert!(!transcript_present(&stores, ""));
    }

    #[test]
    fn repair_before_resume_rewrites_the_file_in_place_and_leaves_healthy_files_untouched() {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join("profile");
        let cwd = temp.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();
        let resolved = std::fs::canonicalize(&cwd).unwrap();
        let project_dir = config.join("projects").join(mangle_cwd(&resolved));
        std::fs::create_dir_all(&project_dir).unwrap();
        let path = project_dir.join("session-1.jsonl");
        std::fs::write(&path, poisoned_transcript()).unwrap();

        assert!(repair_before_resume(&config, &cwd, "session-1").transcript_found);

        let after = std::fs::read_to_string(&path).unwrap();
        assert!(after.contains(ELISION_MARKER));
        assert!(repair_transcript(&after).is_none());
        assert!(!project_dir.join("session-1.jsonl.cairn-repair").exists());

        let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        assert!(repair_before_resume(&config, &cwd, "session-1").transcript_found);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), after);
        assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    }

    #[test]
    fn a_missing_transcript_is_not_an_error() {
        let temp = tempfile::tempdir().unwrap();
        let pass = repair_before_resume(temp.path(), temp.path(), "session-absent");
        assert!(!pass.transcript_found);
    }

    fn healthy_line(uuid: &str, text: &str) -> String {
        json!({
            "type": "assistant",
            "uuid": uuid,
            "message": {"role": "assistant", "content": [{"type": "text", "text": text}]}
        })
        .to_string()
            + "\n"
    }

    #[test]
    fn repair_index_evicts_the_oldest_session_at_capacity() {
        let temp = tempfile::tempdir().unwrap();
        let mut index = RepairIndex::with_capacity(2);
        let paths = (0..3)
            .map(|number| temp.path().join(format!("session-{number}.jsonl")))
            .collect::<Vec<_>>();
        for (number, path) in paths.iter().enumerate() {
            std::fs::write(path, healthy_line(&format!("a{number}"), "healthy")).unwrap();
            repair_path(path, &format!("session-{number}"), &mut index);
        }

        assert_eq!(index.entries.len(), 2);
        assert!(!index.contains_key(&(paths[0].clone(), "session-0".into())));
        assert!(repair_path(&paths[0], "session-0", &mut index).used_full_scan);
        assert!(!repair_path(&paths[2], "session-2", &mut index).used_full_scan);
    }

    #[test]
    fn unchanged_and_append_only_passes_do_not_scan_the_validated_prefix() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        let prefix = (0..200)
            .map(|index| healthy_line(&format!("a{index}"), &"x".repeat(100)))
            .collect::<String>();
        std::fs::write(&path, &prefix).unwrap();
        let mut index = RepairIndex::new();

        let initial = repair_path(&path, "session", &mut index);
        assert!(initial.used_full_scan);
        assert_eq!(initial.lines_parsed, 200);

        let unchanged = repair_path(&path, "session", &mut index);
        assert_eq!(unchanged, RepairPass::default());

        let appended = healthy_line("new", "tail");
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(appended.as_bytes())
            .unwrap();
        let append_pass = repair_path(&path, "session", &mut index);
        assert!(!append_pass.used_full_scan);
        assert_eq!(append_pass.lines_parsed, 1);
        assert!(append_pass.bytes_read <= appended.len() as u64 + 2 * FINGERPRINT_BYTES);
        assert!(append_pass.bytes_read < prefix.len() as u64);
    }

    #[test]
    fn truncation_replacement_incomplete_and_malformed_tails_fall_back() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        let original = healthy_line("a1", "original");
        let mut index = RepairIndex::new();

        std::fs::write(&path, &original).unwrap();
        repair_path(&path, "session", &mut index);
        std::fs::write(&path, healthy_line("a2", "x")).unwrap();
        assert!(repair_path(&path, "session", &mut index).used_full_scan);

        std::fs::write(&path, &original).unwrap();
        repair_path(&path, "session", &mut index);
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"type\":")
            .unwrap();
        assert!(repair_path(&path, "session", &mut index).used_full_scan);

        std::fs::write(&path, &original).unwrap();
        repair_path(&path, "session", &mut index);
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{not json}\n")
            .unwrap();
        assert!(repair_path(&path, "session", &mut index).used_full_scan);
        assert!(!index.contains_key(&(path.clone(), "session".to_string())));
    }

    #[test]
    fn rejectable_append_falls_back_repairs_and_indexes_the_rewrite() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        std::fs::write(&path, healthy_line("a1", "healthy")).unwrap();
        let mut index = RepairIndex::new();
        repair_path(&path, "session", &mut index);
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(poisoned_transcript().as_bytes())
            .unwrap();

        let repaired = repair_path(&path, "session", &mut index);
        assert!(repaired.used_full_scan);
        assert!(std::fs::read_to_string(&path)
            .unwrap()
            .contains(ELISION_MARKER));
        assert_eq!(
            repair_path(&path, "session", &mut index),
            RepairPass::default()
        );
    }

    #[test]
    fn malformed_repairable_transcript_is_rewritten_but_not_cached() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        let transcript = format!("{}{{not_json}}\n", poisoned_transcript());
        std::fs::write(&path, transcript).unwrap();
        let mut index = RepairIndex::new();

        let repaired = repair_path(&path, "session", &mut index);
        assert!(repaired.used_full_scan);
        assert!(std::fs::read_to_string(&path)
            .unwrap()
            .contains(ELISION_MARKER));
        assert!(index.is_empty());
        assert!(repair_path(&path, "session", &mut index).used_full_scan);
    }

    #[test]
    fn incomplete_repairable_transcript_is_rewritten_but_not_cached() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        let transcript = poisoned_transcript().trim_end_matches('\n').to_string();
        std::fs::write(&path, transcript).unwrap();
        let mut index = RepairIndex::new();

        let repaired = repair_path(&path, "session", &mut index);
        assert!(repaired.used_full_scan);
        assert!(std::fs::read_to_string(&path)
            .unwrap()
            .contains(ELISION_MARKER));
        assert!(index.is_empty());
        assert!(repair_path(&path, "session", &mut index).used_full_scan);
    }

    #[cfg(unix)]
    #[test]
    fn replacement_file_with_same_contents_does_not_hit_cached_identity() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        let replacement = temp.path().join("replacement.jsonl");
        let contents = healthy_line("a1", "healthy");
        std::fs::write(&path, &contents).unwrap();
        let mut index = RepairIndex::new();
        repair_path(&path, "session", &mut index);
        let original_identity = file_identity(&std::fs::metadata(&path).unwrap());

        std::fs::write(&replacement, &contents).unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        assert_ne!(
            original_identity,
            file_identity(&std::fs::metadata(&path).unwrap())
        );

        assert!(repair_path(&path, "session", &mut index).used_full_scan);
    }
}
