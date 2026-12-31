use super::*;

#[doc(hidden)]
pub fn check_transport(
    changed: &[GraphFileChange],
    base_content: Option<String>,
) -> ContentTransport {
    let changed_body = transport_paths(changed)
        .into_iter()
        .collect::<Vec<_>>()
        .join("\n");
    let mut transport =
        ContentTransport::from(vec![(CHANGED_FILES_CONTENT_ENV.to_string(), changed_body)]);
    transport.extend(base_content.map(|content| (BASE_CONTENT_CONTENT_ENV.to_string(), content)));
    transport
}

#[doc(hidden)]
pub fn executor_base_content_entries(
    _jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
    changed: &[GraphFileChange],
) -> Result<Vec<(String, Option<String>)>, String> {
    let objects = cairn_vcs::jj::ObjectReader::open(repository)
        .map_err(|error| format!("{EXECUTOR_WIRE_POLICY_FILE}: {error}"))?;
    let policy = executor_wire_policy(&objects, head, base)?;
    let paths: Vec<_> = executor_base_content_paths(&policy, changed)
        .into_iter()
        .collect();
    let names: Vec<_> = paths.iter().map(String::as_str).collect();
    let ids = objects.named_path_blob_ids(base, &names)?;
    Ok(paths.into_iter().zip(ids).collect())
}

#[doc(hidden)]
pub fn executor_base_content_bundle(
    jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
    changed: &[GraphFileChange],
) -> Result<String, String> {
    let selected = executor_base_content_entries(jj, repository, base, head, changed)?;
    let ids: Vec<_> = selected
        .iter()
        .filter_map(|(_, id)| id.as_deref())
        .collect();
    let blobs = read_blobs(jj, repository, &ids)?;
    let mut content = BTreeMap::new();
    for (path, id) in selected {
        let source = match id {
            Some(id) => {
                let bytes = blobs
                    .get(&id)
                    .ok_or_else(|| format!("base content for {path} is unreadable"))?;
                Some(
                    std::str::from_utf8(bytes)
                        .map_err(|_| format!("base content for {path} is not UTF-8"))?
                        .to_string(),
                )
            }
            None => None,
        };
        content.insert(path, source);
    }
    serde_json::to_string(&content).map_err(|error| format!("serialize base content: {error}"))
}

pub fn key_base_entries(
    checks: &HashMap<String, CheckCommand>,
    jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
    changed: &[GraphFileChange],
) -> Option<Vec<(String, Option<String>)>> {
    checks
        .keys()
        .any(|name| needs_executor_base_content(name))
        .then(|| executor_base_content_entries(jj, repository, base, head, changed).ok())
        .flatten()
}

// WHY: Even commit-addressed jj reads can reconcile a split operation log unless pinned.
pub fn immutable_read_jj(jj: &JjEnv, repository: &Path, commits: &[&str]) -> Result<JjEnv, String> {
    if !cairn_core_base::jj::is_jj_dir(repository) {
        return Ok(jj.clone());
    }
    jj.pin_immutable_read(repository, commits).map_err(|error| {
        format!(
            "the captured commits {} cannot be read without reconciling the store: {error}",
            commits.join(", ")
        )
    })
}
