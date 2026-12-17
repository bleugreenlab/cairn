//! Application session establishment supplied to attention recipient lookup.
pub async fn coordinating_job_for_child_issue(
    db: &cairn_core_base::storage::LocalDb,
    child_issue_uri: &str,
) -> Result<Option<String>, String> {
    cairn_attention::wakes::coordinating_job_for_child_issue(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        db,
        child_issue_uri,
    )
    .await
}

pub(crate) async fn coordinating_job_for_child(
    conn: &cairn_core_base::storage::TrackedConnection,
    child_issue_id: &str,
) -> cairn_core_base::storage::DbResult<Option<String>> {
    cairn_attention::wakes::coordinating_job_for_child(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        conn,
        child_issue_id,
    )
    .await
}

/// [`cairn_attention::wakes::gate_owner_for_child_conn`] with the application's
/// recipient host: who a child issue's gates wait on, without establishing a
/// session.
pub(crate) async fn gate_owner_for_child_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    child_issue_id: &str,
) -> cairn_core_base::storage::DbResult<cairn_attention::wakes::GateOwner> {
    cairn_attention::wakes::gate_owner_for_child_conn(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        conn,
        child_issue_id,
    )
    .await
}

/// [`cairn_attention::wakes::hand_off_child_attention`] with the application's
/// recipient host: move what `resolved_issue_id`'s nodes still owe their
/// children to the children's new owners, naming the owners to nudge and the
/// children whose review to re-evaluate.
pub(crate) async fn hand_off_child_attention(
    db: &cairn_core_base::storage::LocalDb,
    resolved_issue_id: &str,
) -> Result<cairn_attention::wakes::ChildAttentionHandoff, String> {
    cairn_attention::wakes::hand_off_child_attention(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        db,
        resolved_issue_id,
    )
    .await
}

/// The jobs an issue question reaches now, sorted: each recipient the
/// resolver finds, as its job (a thread as its current session, or
/// `thread:<id>` when it has none). Tests restate the old watcher list as
/// this set.
#[cfg(any(test, feature = "test-utils"))]
pub async fn issue_watchers(
    db: &cairn_core_base::storage::LocalDb,
    issue_uri: &str,
) -> Result<Vec<String>, String> {
    let mut jobs = Vec::new();
    for candidate in issue_recipients(db, issue_uri, "question").await? {
        let job = match &candidate.recipient {
            cairn_attention::wakes::StableRecipient::Job(job) => job.clone(),
            cairn_attention::wakes::StableRecipient::Thread(thread_id) => {
                let thread_id = thread_id.clone();
                db.read(move |conn| {
                    let thread_id = thread_id.clone();
                    Box::pin(async move {
                        cairn_attention::wakes::thread_session_conn(conn, &thread_id).await
                    })
                })
                .await
                .map_err(|error| error.to_string())?
                .unwrap_or_else(|| candidate.recipient.key())
            }
        };
        jobs.push(job);
    }
    jobs.sort();
    Ok(jobs)
}

/// Everyone an issue-sourced fact of `fact_kind` reaches, as the resolver
/// derives them for an issue push: the set, the levels and the reasons.
#[cfg(any(test, feature = "test-utils"))]
pub async fn issue_recipients(
    db: &cairn_core_base::storage::LocalDb,
    issue_uri: &str,
    fact_kind: &str,
) -> Result<Vec<cairn_attention::wakes::Candidate>, String> {
    use cairn_attention::push::Wake;
    let mut audience = cairn_attention::wakes::FactAudience::new(fact_kind, Wake::Wake, Wake::Wake);
    audience.source = Some(cairn_attention::wakes::SourceRef::issue(issue_uri));
    cairn_attention::wakes::resolve_recipients(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        db,
        &audience,
    )
    .await
}

pub async fn coordinated_children_for_job(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<cairn_attention::wakes::CoordinatedChildren, String> {
    cairn_attention::wakes::coordinated_children_for_job(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        db,
        job_id,
    )
    .await
}
