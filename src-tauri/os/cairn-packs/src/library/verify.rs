use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::index::{EntryOrigin, IndexEntry, IndexSource, LibraryIndex, INDEX_FORMAT};
use cairn_common::pq::keyset::{self, DetachedSignatures, Purpose, TrustedKey};

use super::source::{LibrarySource, SourceTrust};
use super::{is_full_commit, is_safe_relative};
use crate::manifest::{normalize_id, ItemRuns, PackItemKind};

pub const RESERVED_IDS: &[&str] = &["core"];

#[derive(Debug, Clone, PartialEq)]
pub struct VerifiedIndex {
    pub index: LibraryIndex,
    pub signer: String,
    pub refused: Vec<EntryRefusal>,
}

impl VerifiedIndex {
    pub fn entry(&self, id: &str) -> Option<&IndexEntry> {
        self.index.entry(id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryRefusal {
    pub id: String,
    pub reason: String,
}

pub fn verify_index(
    source: &LibrarySource,
    index_bytes: &[u8],
    signature_text: &str,
    min_serial: u64,
) -> Result<VerifiedIndex, String> {
    let SourceTrust::SignedIndex { keys, .. } = &source.trust;
    let signer = verify_signature(source, keys, index_bytes, signature_text)?;
    let label = &source.label;

    let index: LibraryIndex = serde_json::from_slice(index_bytes)
        .map_err(|e| format!("the {label} index is signed but malformed: {e}"))?;
    if index.format != INDEX_FORMAT {
        return Err(format!(
            "the {label} index has format `{}`; this build reads `{INDEX_FORMAT}`",
            index.format
        ));
    }
    if !source.is_url(&index.source.url) {
        return Err(format!(
            "the {label} index was published for `{}`, not `{}`; refusing an index replayed \
             from another repository",
            index.source.url, source.url
        ));
    }
    if !is_full_commit(&index.source.commit) {
        return Err(format!(
            "the {label} index names commit `{}`, which is not a full 40-hex commit",
            index.source.commit
        ));
    }
    if index.serial < min_serial {
        return Err(format!(
            "the {label} index serial {} is older than serial {min_serial} already verified; \
             refusing a rollback",
            index.serial
        ));
    }
    let mut seen = BTreeSet::new();
    for entry in &index.entries {
        if !seen.insert(entry.id.as_str()) {
            return Err(format!(
                "the {label} index lists entry `{}` more than once",
                entry.id
            ));
        }
    }

    let mut index = index;
    let mut refused = Vec::new();
    index.entries.retain(|entry| match check_entry(entry) {
        Ok(()) => true,
        Err(reason) => {
            refused.push(EntryRefusal {
                id: entry.id.clone(),
                reason,
            });
            false
        }
    });
    Ok(VerifiedIndex {
        index,
        signer,
        refused,
    })
}

fn verify_signature(
    source: &LibrarySource,
    keys: &[TrustedKey],
    bytes: &[u8],
    signature_text: &str,
) -> Result<String, String> {
    let label = &source.label;
    if keys.is_empty() {
        return Err(format!(
            "the {label} has no verification key compiled into this build, so its index \
             cannot be trusted"
        ));
    }
    let detached: DetachedSignatures = serde_json::from_str(signature_text)
        .map_err(|e| format!("the {label} index signature is unreadable: {e}"))?;
    let mut verified = keyset::verify_detached(
        keys,
        Purpose::LibraryIndex,
        &source.id,
        INDEX_FORMAT,
        bytes,
        &detached,
    )
    .map_err(|e| {
        format!("index signature does not verify against the {label}'s trusted keys: {e}")
    })?;
    verified.kids.sort_unstable();
    Ok(verified.kids.join(", "))
}

fn check_entry(entry: &IndexEntry) -> Result<(), String> {
    let id = &entry.id;
    if id.is_empty() || normalize_id(id) != *id {
        return Err(format!("entry id `{id}` is not a kebab-case pack id"));
    }
    if RESERVED_IDS.contains(&id.as_str()) {
        return Err(format!(
            "`{id}` is bundled with the app; a library entry may not replace it"
        ));
    }
    if !crate::is_canonical_sha256(&entry.content_hash) {
        return Err(format!("entry `{id}` has a malformed content hash"));
    }
    match &entry.origin {
        EntryOrigin::Source { path } => {
            if !is_safe_relative(path) {
                return Err(format!("entry `{id}` has an unsafe origin path `{path}`"));
            }
        }
        EntryOrigin::Upstream { url, commit, path } => {
            if !url.starts_with("https://") {
                return Err(format!(
                    "entry `{id}` references a non-https upstream `{url}`"
                ));
            }
            if !is_full_commit(commit) {
                return Err(format!(
                    "entry `{id}` pins upstream `{url}` to `{commit}`, which is not a full \
                     40-hex commit"
                ));
            }
            if !is_safe_relative(path) {
                return Err(format!("entry `{id}` has an unsafe upstream path `{path}`"));
            }
        }
    }
    if entry.items.is_empty() {
        return Err(format!("entry `{id}` lists no items"));
    }
    let mut keys = BTreeSet::new();
    for item in &entry.items {
        let label = format!("{} `{}` of entry `{id}`", item.kind.as_str(), item.id);
        if !keys.insert((item.kind, item.id.as_str())) {
            return Err(format!("{label} is listed twice"));
        }
        if !crate::is_canonical_sha256(&item.hash) {
            return Err(format!("{label} has a malformed hash"));
        }
        if item.kind == PackItemKind::Service {
            return Err(format!(
                "{label} cannot be offered: {}",
                crate::manifest::NON_BUNDLED_SERVICES_NOTE
            ));
        }
        if item.kind == PackItemKind::Mcp {
            let Some(definition) = &item.definition else {
                return Err(format!("{label} carries no definition"));
            };
            if item.path.is_some() || item.from.is_some() {
                return Err(format!("{label} is an MCP server but names a path"));
            }
            if crate::hash_mcp_definition(definition)? != item.hash {
                return Err(format!(
                    "{label} carries a definition that does not hash to its listed hash"
                ));
            }
        } else {
            let Some(path) = &item.path else {
                return Err(format!("{label} names no path"));
            };
            let dir = path.split('/').next().unwrap_or_default();
            if !is_safe_relative(path)
                || !(crate::CONTENT_DIRS.contains(&dir) || crate::PACK_LAYER_DIRS.contains(&dir))
            {
                return Err(format!("{label} has an unsafe path `{path}`"));
            }
            if item
                .from
                .as_deref()
                .is_some_and(|from| from.is_empty() || !is_safe_relative(from))
            {
                return Err(format!("{label} has an unsafe source path"));
            }
        }
        let derived = ItemRuns::classify(item.kind, item.definition.as_ref());
        // WHY: the index carries no provider content, so a run-here provider is accepted beside
        // a run-here server here, and `verify_staged` checks the binding against staged bytes.
        let bound_here = item.kind == PackItemKind::Provider
            && item.runs == ItemRuns::Here
            && entry.items.iter().any(|other| {
                other.kind == PackItemKind::Mcp
                    && ItemRuns::classify(PackItemKind::Mcp, other.definition.as_ref())
                        == ItemRuns::Here
            });
        if item.runs != derived && !bound_here {
            return Err(format!(
                "{label} is listed as `{}`, but it is `{}`",
                item.runs.as_str(),
                derived.as_str()
            ));
        }
    }
    Ok(())
}

pub fn origin_description(source: &IndexSource, entry: &IndexEntry) -> String {
    match &entry.origin {
        EntryOrigin::Source { .. } => format!("{} at {}", source.url, source.commit),
        EntryOrigin::Upstream { url, commit, .. } => format!("upstream {url} at {commit}"),
    }
}

pub fn verify_staged(
    entry: &IndexEntry,
    root: &Path,
    origin: &str,
) -> Result<crate::PackManifest, String> {
    let from_paths: BTreeMap<String, String> = entry
        .items
        .iter()
        .filter_map(|item| Some((item.path.clone()?, item.from.clone()?)))
        .collect();
    let staged = super::derive::entry_from_staged(
        &entry.id,
        entry.origin.clone(),
        root,
        &from_paths,
        Vec::new(),
    )
    .map_err(|e| format!("pack `{}` from {origin} could not be read: {e}", entry.id))?;

    let expected: BTreeMap<_, _> = entry
        .items
        .iter()
        .map(|item| ((item.kind, item.id.as_str()), item))
        .collect();
    let actual: BTreeMap<_, _> = staged
        .items
        .iter()
        .map(|item| ((item.kind, item.id.as_str()), item))
        .collect();
    for ((kind, id), item) in &expected {
        let Some(found) = actual.get(&(*kind, *id)) else {
            return Err(format!(
                "the signed index lists {} `{id}`, but {origin} does not contain it; nothing \
                 was installed",
                kind.as_str()
            ));
        };
        if found.path != item.path {
            return Err(format!(
                "{} `{id}` from {origin} installs to {:?}, but the signed index says {:?}; \
                 nothing was installed",
                kind.as_str(),
                found.path,
                item.path
            ));
        }
        if found.hash != item.hash {
            return Err(format!(
                "{} `{id}` from {origin} hashes to {}, but the signed index says {}; nothing \
                 was installed",
                kind.as_str(),
                found.hash,
                item.hash
            ));
        }
        if found.runs != item.runs {
            return Err(format!(
                "{} `{id}` from {origin} runs as `{}`, but the signed index lists it as `{}`; \
                 nothing was installed",
                kind.as_str(),
                found.runs.as_str(),
                item.runs.as_str()
            ));
        }
    }
    if let Some((kind, id)) = actual.keys().find(|key| !expected.contains_key(*key)) {
        return Err(format!(
            "{origin} contains {} `{id}`, which the signed index does not list; nothing was \
             installed",
            kind.as_str()
        ));
    }
    if staged.content_hash != entry.content_hash {
        return Err(format!(
            "pack `{}` from {origin} hashes to {}, but the signed index says {}; nothing was \
             installed",
            entry.id, staged.content_hash, entry.content_hash
        ));
    }
    crate::manifest::load(root)
}

#[cfg(test)]
mod tests {
    use super::super::index::IndexItem;
    use super::super::test_support::{signed_source, TestSigner};
    use super::*;

    const URL: &str = "https://github.com/bleugreenlab/cairn-library";
    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

    fn hash(text: &str) -> String {
        crate::sha256_bytes(text.as_bytes())
    }

    fn entry(id: &str) -> IndexEntry {
        IndexEntry {
            id: id.to_string(),
            name: id.to_string(),
            version: "1.0.0".into(),
            description: String::new(),
            author: None,
            homepage: None,
            license: None,
            keywords: vec![],
            format: crate::PackFormat::Cairn,
            origin: EntryOrigin::Source {
                path: format!("plugins/{id}"),
            },
            content_hash: hash(id),
            items: vec![IndexItem {
                kind: PackItemKind::Skill,
                id: id.to_string(),
                path: Some(format!("skills/{id}")),
                from: None,
                hash: hash("skill"),
                runs: ItemRuns::Content,
                definition: None,
            }],
            notes: vec![],
        }
    }

    fn index(serial: u64, entries: Vec<IndexEntry>) -> LibraryIndex {
        LibraryIndex {
            format: INDEX_FORMAT.into(),
            source: IndexSource {
                url: URL.into(),
                git_ref: "main".into(),
                commit: COMMIT.into(),
            },
            serial,
            generated_at: "2026-11-02T00:00:00Z".into(),
            entries,
            notes: vec![],
        }
    }

    fn signed(signer: &TestSigner, index: &LibraryIndex) -> (Vec<u8>, String) {
        let bytes = index.to_canonical_json().unwrap().into_bytes();
        let signature = signer.sign(&bytes);
        (bytes, signature)
    }

    #[test]
    fn a_signed_index_verifies_and_names_its_signer() {
        let signer = TestSigner::new("cairn-library-test", 7);
        let source = signed_source(URL, &signer);
        let (bytes, signature) = signed(&signer, &index(3, vec![entry("linear")]));
        let verified = verify_index(&source, &bytes, &signature, 0).unwrap();
        assert_eq!(
            verified.signer,
            "cairn-library-test-ed25519, cairn-library-test-ml-dsa-65"
        );
        assert!(verified.entry("linear").is_some());
        assert!(verified.refused.is_empty());
    }

    #[test]
    fn each_algorithm_needs_a_valid_trusted_signature() {
        let signer = TestSigner::new("trusted", 7);
        let stranger = TestSigner::new("stranger", 8);
        let source = signed_source(URL, &signer);
        let (bytes, _) = signed(&signer, &index(3, vec![]));
        let detached = signer.detached(&bytes);
        let untrusted = stranger.detached(&bytes);
        for i in 0..detached.signatures.len() {
            let mut missing = detached.clone();
            let alg = missing.signatures.remove(i).alg;
            let error = verify_index(
                &source,
                &bytes,
                &serde_json::to_string(&missing).unwrap(),
                0,
            )
            .unwrap_err();
            assert!(error.contains(&alg), "{error}");

            let mut wrong_key = detached.clone();
            wrong_key.signatures[i] = untrusted.signatures[i].clone();
            assert!(verify_index(
                &source,
                &bytes,
                &serde_json::to_string(&wrong_key).unwrap(),
                0
            )
            .unwrap_err()
            .contains(&alg));

            let mut corrupt = detached.clone();
            let mut bad = corrupt.signatures[i].clone();
            let replacement = if bad.sig.starts_with('A') { "B" } else { "A" };
            bad.sig.replace_range(..1, replacement);
            corrupt.signatures.push(bad);
            assert!(verify_index(
                &source,
                &bytes,
                &serde_json::to_string(&corrupt).unwrap(),
                0
            )
            .unwrap_err()
            .contains(&detached.signatures[i].kid));
        }
    }

    #[test]
    fn overlapping_publication_verifies_with_either_keyset() {
        let old = TestSigner::new("old", 7);
        let new = TestSigner::new("new", 8);
        let (bytes, _) = signed(&old, &index(3, vec![]));
        let mut detached = old.detached(&bytes);
        detached.signatures.extend(new.detached(&bytes).signatures);
        let sidecar = serde_json::to_string(&detached).unwrap();
        for (signer, id) in [(&old, "old"), (&new, "new")] {
            assert_eq!(
                verify_index(&signed_source(URL, signer), &bytes, &sidecar, 3)
                    .unwrap()
                    .signer,
                format!("{id}-ed25519, {id}-ml-dsa-65")
            );
        }
    }

    #[test]
    fn the_sidecar_must_name_the_library_subject_and_format() {
        let signer = TestSigner::new("k", 7);
        let source = signed_source(URL, &signer);
        let (bytes, _) = signed(&signer, &index(3, vec![]));
        for field in ["target", "version", "format", "purpose"] {
            let mut detached = serde_json::to_value(signer.detached(&bytes)).unwrap();
            detached[field] = "other".into();
            let error = verify_index(&source, &bytes, &detached.to_string(), 0).unwrap_err();
            assert!(error.contains("other"), "{error}");
        }
    }

    #[test]
    fn one_flipped_byte_breaks_the_signature() {
        let signer = TestSigner::new("k", 7);
        let source = signed_source(URL, &signer);
        let (mut bytes, signature) = signed(&signer, &index(3, vec![entry("linear")]));
        let at = bytes.len() / 2;
        bytes[at] ^= 1;
        let error = verify_index(&source, &bytes, &signature, 0).unwrap_err();
        assert!(error.contains("does not verify"), "{error}");
    }

    #[test]
    fn another_key_and_no_key_are_both_refused() {
        let signer = TestSigner::new("k", 7);
        let stranger = TestSigner::new("stranger", 9);
        let source = signed_source(URL, &signer);
        let (bytes, signature) = signed(&stranger, &index(3, vec![entry("linear")]));
        assert!(verify_index(&source, &bytes, &signature, 0)
            .unwrap_err()
            .contains("does not verify"));

        let keyless = crate::library::source::cairn_library();
        let error = verify_index(&keyless, &bytes, &signature, 0).unwrap_err();
        assert!(error.contains("no verification key"), "{error}");
    }

    #[test]
    fn a_replayed_index_for_another_repository_is_refused() {
        let signer = TestSigner::new("k", 7);
        let source = signed_source("https://github.com/other/library", &signer);
        let (bytes, signature) = signed(&signer, &index(3, vec![entry("linear")]));
        let error = verify_index(&source, &bytes, &signature, 0).unwrap_err();
        assert!(
            error.contains("replayed from another repository"),
            "{error}"
        );
    }

    #[test]
    fn an_older_serial_is_a_rollback() {
        let signer = TestSigner::new("k", 7);
        let source = signed_source(URL, &signer);
        let (bytes, signature) = signed(&signer, &index(3, vec![entry("linear")]));
        assert!(verify_index(&source, &bytes, &signature, 3).is_ok());
        let error = verify_index(&source, &bytes, &signature, 4).unwrap_err();
        assert!(error.contains("refusing a rollback"), "{error}");
    }

    #[test]
    fn an_abbreviated_commit_and_a_duplicate_entry_refuse_the_whole_index() {
        let signer = TestSigner::new("k", 7);
        let source = signed_source(URL, &signer);
        let mut short = index(3, vec![entry("linear")]);
        short.source.commit = "0123456".into();
        let (bytes, signature) = signed(&signer, &short);
        assert!(verify_index(&source, &bytes, &signature, 0)
            .unwrap_err()
            .contains("not a full 40-hex commit"));

        let (bytes, signature) = signed(&signer, &index(3, vec![entry("a"), entry("a")]));
        assert!(verify_index(&source, &bytes, &signature, 0)
            .unwrap_err()
            .contains("more than once"));
    }

    #[test]
    fn an_index_listing_a_machine_service_is_refused_by_name() {
        let signer = TestSigner::new("k", 7);
        let source = signed_source(URL, &signer);
        let mut carrying = entry("kit");
        carrying.items = vec![IndexItem {
            kind: PackItemKind::Service,
            id: "probe".into(),
            path: Some("services/probe".into()),
            from: None,
            hash: hash("service"),
            runs: ItemRuns::Here,
            definition: None,
        }];
        let (bytes, signature) = signed(&signer, &index(3, vec![carrying, entry("linear")]));
        let verified = verify_index(&source, &bytes, &signature, 0).unwrap();
        assert_eq!(verified.index.entries.len(), 1);
        assert_eq!(verified.refused[0].id, "kit");
        assert!(
            verified.refused[0]
                .reason
                .contains(crate::manifest::NON_BUNDLED_SERVICES_NOTE),
            "{}",
            verified.refused[0].reason
        );
    }

    #[test]
    fn a_bad_entry_is_refused_by_name_and_the_rest_are_offered() {
        let signer = TestSigner::new("k", 7);
        let source = signed_source(URL, &signer);
        let mut lying = entry("server");
        let definition: crate::server_config::McpServerConfig =
            serde_yaml::from_str("command: npx\n").unwrap();
        lying.items = vec![IndexItem {
            kind: PackItemKind::Mcp,
            id: "server".into(),
            path: None,
            from: None,
            hash: crate::hash_mcp_definition(&definition).unwrap(),
            runs: ItemRuns::Content,
            definition: Some(definition),
        }];
        let (bytes, signature) = signed(
            &signer,
            &index(3, vec![entry("core"), lying, entry("linear")]),
        );
        let verified = verify_index(&source, &bytes, &signature, 0).unwrap();
        assert_eq!(
            verified
                .index
                .entries
                .iter()
                .map(|e| e.id.as_str())
                .collect::<Vec<_>>(),
            vec!["linear"]
        );
        let reasons: BTreeMap<_, _> = verified
            .refused
            .iter()
            .map(|r| (r.id.as_str(), r.reason.as_str()))
            .collect();
        assert_eq!(
            reasons["core"],
            "`core` is bundled with the app; a library entry may not replace it"
        );
        assert!(
            reasons["server"].contains("listed as `content`, but it is `here`"),
            "{reasons:?}"
        );
    }

    #[test]
    fn staging_refuses_a_provider_listed_below_what_its_bound_server_runs() {
        let bundled = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packs/bmd");
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("bmd");
        std::fs::create_dir_all(root.join("providers")).unwrap();
        for file in ["cairn-pack.yaml", "providers/web-fetch.yaml"] {
            std::fs::copy(bundled.join(file), root.join(file)).unwrap();
        }
        std::fs::write(
            root.join("mcp.yaml"),
            "mcpServers:\n  bmd:\n    command: bmd-local\n",
        )
        .unwrap();
        let mut listed = super::super::derive::entry_from_staged(
            "bmd",
            EntryOrigin::Source {
                path: String::new(),
            },
            &root,
            &BTreeMap::new(),
            Vec::new(),
        )
        .unwrap();
        assert!(verify_staged(&listed, &root, "the fixture").is_ok());
        let provider = listed
            .items
            .iter_mut()
            .find(|item| item.kind == PackItemKind::Provider)
            .unwrap();
        assert_eq!(provider.runs, ItemRuns::Here);
        provider.runs = ItemRuns::Endpoint;
        assert!(check_entry(&listed).is_ok(), "the index alone cannot tell");
        let error = verify_staged(&listed, &root, "the fixture").unwrap_err();
        assert!(
            error.contains("runs as `here`, but the signed index lists it as `endpoint`"),
            "{error}"
        );
    }

    #[test]
    fn a_provider_runs_here_only_beside_a_server_that_does() {
        let provider = |runs: ItemRuns| IndexItem {
            kind: PackItemKind::Provider,
            id: "web-fetch".into(),
            path: Some("providers/web-fetch.yaml".into()),
            from: None,
            hash: hash("provider"),
            runs,
            definition: None,
        };
        let server = |text: &str| {
            let definition: crate::server_config::McpServerConfig =
                serde_yaml::from_str(text).unwrap();
            IndexItem {
                kind: PackItemKind::Mcp,
                id: "reader".into(),
                path: None,
                from: None,
                hash: crate::hash_mcp_definition(&definition).unwrap(),
                runs: ItemRuns::classify(PackItemKind::Mcp, Some(&definition)),
                definition: Some(definition),
            }
        };
        let with = |items: Vec<IndexItem>| {
            let mut entry = entry("reader-pack");
            entry.items = items;
            check_entry(&entry)
        };
        let stdio = "command: reader\n";
        let remote = "type: http\nurl: https://reader.example.test/mcp\n";
        assert!(with(vec![provider(ItemRuns::Here), server(stdio)]).is_ok());
        assert!(with(vec![provider(ItemRuns::Endpoint), server(remote)]).is_ok());
        let error = with(vec![provider(ItemRuns::Here), server(remote)]).unwrap_err();
        assert!(
            error.contains("listed as `here`, but it is `endpoint`"),
            "{error}"
        );
        assert!(with(vec![provider(ItemRuns::Content)]).is_err());
    }
}
