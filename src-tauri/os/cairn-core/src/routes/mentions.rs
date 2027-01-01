use cairn_core_base::storage::LocalDb;

// WHY: A path such as src/lib also parses as a thread URI;
// require a known thread before treating it as a mention.
#[doc(hidden)]
pub async fn structural_mentions(db: &LocalDb, text: &str) -> Vec<String> {
    let mut mentions: Vec<String> = Vec::new();
    for found in cairn_uri::scan_uris(text) {
        let uri = found.resource.to_uri();
        if !mentions.contains(&uri) {
            mentions.push(uri);
        }
    }
    for candidate in text.split(|character: char| {
        !character.is_ascii_alphanumeric() && !matches!(character, '-' | '/')
    }) {
        let Some((project, home)) = cairn_uri::parse_thread_mention(candidate) else {
            continue;
        };
        let uri = cairn_uri::build_thread_uri(&project, &home);
        if mentions.contains(&uri) || !thread_exists(db, &project, &home).await {
            continue;
        }
        mentions.push(uri);
    }
    mentions
}

async fn thread_exists(db: &LocalDb, project: &str, home: &cairn_uri::ThreadHome) -> bool {
    cairn_core_base::threads::address::thread_id_by_home(db, project, home)
        .await
        .ok()
        .flatten()
        .is_some()
}
