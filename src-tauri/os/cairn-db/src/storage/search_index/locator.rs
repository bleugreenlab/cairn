use std::collections::{BTreeSet, HashMap};

use cairn_uri::{
    build_db_row_uri, build_issue_comment_uri, build_issue_messages_uri, build_issue_uri,
    build_message_uri, build_node_artifact_uri, build_node_chat_turn_uri, build_node_chat_uri,
    build_node_uri, build_post_comment_uri, build_project_messages_uri, build_project_tenet_uri,
    build_project_uri, build_task_artifact_uri, build_task_chat_turn_uri, build_task_chat_uri,
    build_thread_uri, build_transcript_event_uri,
};
use turso::Value;

use super::documents::{placeholders, MetaParty, SearchDocumentMeta};
use super::search_document::{source_key, SearchDocument};
use crate::models::SearchContentType;
use crate::storage::address_lookup::{jobs_turn_numbers, JobTurnNumbers};
use crate::storage::{DbResult, LocalDb, RowExt};

const LOOKUP_CHUNK: usize = 500;

#[derive(Debug, Clone, Default)]
struct JobNav {
    node_segment: Option<String>,
    task_segment: Option<String>,
    thread_id: Option<String>,
    exec_seq: Option<i64>,
    issue_id: Option<String>,
}

#[derive(Debug, Default)]
pub(super) struct Locator {
    project_keys: HashMap<String, String>,
    threads: HashMap<String, (cairn_uri::ThreadHome, String)>,
    issues: HashMap<String, (i64, String)>,
    jobs: HashMap<String, JobNav>,
    comment_seqs: HashMap<String, i64>,
    post_comment_parents: HashMap<String, i64>,
    tenet_numbers: HashMap<String, i64>,
    question_segments: HashMap<String, String>,
    request_numbers: HashMap<String, i64>,
    notice_addresses: HashMap<String, String>,
    message_numbers: HashMap<String, i64>,
    turns: HashMap<String, (String, i64)>,
    turn_numbers: HashMap<String, JobTurnNumbers>,
    authored_runs: HashMap<String, i64>,
}

impl Locator {
    pub(super) async fn load<'a>(
        db: &LocalDb,
        documents: impl Iterator<Item = &'a SearchDocument>,
    ) -> DbResult<Self> {
        let mut issues = BTreeSet::new();
        let mut jobs = BTreeSet::new();
        let mut comments = BTreeSet::new();
        let mut post_comments = BTreeSet::new();
        let mut tenets = BTreeSet::new();
        let mut questions = BTreeSet::new();
        let mut requests = BTreeSet::new();
        let mut notices = BTreeSet::new();
        let mut messages = BTreeSet::new();
        let mut turns = BTreeSet::new();
        let mut numbered_jobs = BTreeSet::new();
        let mut authored_runs = BTreeSet::new();
        let mut any = false;
        for document in documents {
            any = true;
            issues.extend(document.issue_id.clone());
            issues.extend(document.party_issues.iter().cloned());
            jobs.extend(document.job_id.clone());
            jobs.extend(document.recipient_jobs.iter().cloned());
            if document.turn_id.is_some() {
                turns.extend(document.turn_id.clone());
                numbered_jobs.extend(document.job_id.clone());
            }
            authored_runs.extend(document.authored_event.iter().map(|(run, _)| run.clone()));
            let id = document.source_id.clone();
            match document.content_type {
                SearchContentType::Comment => {
                    comments.insert(id);
                }
                SearchContentType::PostComment => {
                    post_comments.insert(id);
                }
                SearchContentType::Notice => {
                    notices.insert(id);
                }
                SearchContentType::Request => {
                    requests.insert(id);
                }
                SearchContentType::Question => {
                    questions.insert(id);
                }
                SearchContentType::Tenet => {
                    tenets.insert(id);
                }
                SearchContentType::Message => {
                    messages.insert(id);
                }
                _ => {}
            }
        }
        if !any {
            return Ok(Self::default());
        }
        let pair_text = |row: &turso::Row| Ok((row.text(0)?, row.text(1)?));
        let pair_int = |row: &turso::Row| Ok((row.text(0)?, row.i64(1)?));
        let jobs = by_ids(db, jobs, job_nav_sql, job_nav_row).await?;
        issues.extend(jobs.values().filter_map(|nav| nav.issue_id.clone()));
        let numbered_jobs: Vec<String> = numbered_jobs.into_iter().collect();
        let turn_numbers = db
            .read(|conn| {
                let numbered_jobs = numbered_jobs.clone();
                Box::pin(async move { jobs_turn_numbers(conn, &numbered_jobs).await })
            })
            .await?;
        Ok(Self {
            turn_numbers,
            project_keys: db
                .query_all("SELECT id, key FROM projects", (), pair_text)
                .await?
                .into_iter()
                .collect(),
            threads: db
                .query_all(
                    "SELECT t.id, t.name, t.project_id, (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id) FROM threads t",
                    (),
                    |row| {
                        Ok((
                            row.text(0)?,
                            (
                                crate::lineage::thread_home(row.text(1)?, row.opt_text(3)?),
                                row.text(2)?,
                            ),
                        ))
                    },
                )
                .await?
                .into_iter()
                .collect(),
            issues: by_ids(
                db,
                issues,
                |p| format!("SELECT id, number, project_id FROM issues WHERE id IN ({p})"),
                |row| Ok((row.text(0)?, (row.i64(1)?, row.text(2)?))),
            )
            .await?,
            jobs,
            notice_addresses: by_ids(
                db,
                notices,
                |p| format!("SELECT id, resource_uri FROM resource_notices WHERE id IN ({p})"),
                pair_text,
            )
            .await?,
            request_numbers: by_ids(
                db,
                requests,
                |p| format!("SELECT id, number FROM requests WHERE id IN ({p}) AND number IS NOT NULL"),
                pair_int,
            )
            .await?,
            question_segments: by_ids(
                db,
                questions,
                |p| format!("SELECT id, uri_segment FROM prompts WHERE id IN ({p}) AND uri_segment IS NOT NULL"),
                pair_text,
            )
            .await?,
            authored_runs: by_ids(
                db,
                authored_runs,
                |p| format!(
                    "SELECT r.id, 1 + (SELECT count(*) FROM runs prior
                         WHERE prior.job_id = r.job_id AND (prior.created_at < r.created_at
                            OR (prior.created_at = r.created_at AND prior.rowid < r.rowid)))
                     FROM runs r WHERE r.id IN ({p})"
                ),
                pair_int,
            )
            .await?,
            message_numbers: by_ids(
                db,
                messages,
                |p| {
                    format!(
                        "SELECT id, number FROM messages WHERE id IN ({p}) AND number IS NOT NULL"
                    )
                },
                pair_int,
            )
            .await?,
            comment_seqs: by_ids(
                db,
                comments,
                |p| format!("SELECT id, seq FROM comments WHERE id IN ({p})"),
                pair_int,
            )
            .await?,
            post_comment_parents: by_ids(
                db,
                post_comments,
                |p| {
                    format!("SELECT CAST(id AS TEXT), post_id FROM post_comments WHERE id IN ({p})")
                },
                pair_int,
            )
            .await?,
            tenet_numbers: by_ids(
                db,
                tenets,
                |p| format!("SELECT id, number FROM tenets WHERE id IN ({p})"),
                pair_int,
            )
            .await?,
            turns: by_ids(
                db,
                turns,
                |p| format!("SELECT id, session_id, sequence FROM turns WHERE id IN ({p})"),
                |row| Ok((row.text(0)?, (row.text(1)?, row.i64(2)?))),
            )
            .await?,
        })
    }

    pub(super) fn locate(&self, document: &mut SearchDocument) -> Option<SearchDocumentMeta> {
        let key = source_key(&document.content_type, &document.source_id);
        let issue = document
            .issue_id
            .as_ref()
            .and_then(|id| self.issues.get(id))
            .map(|(number, _)| *number);
        if document.content_type == SearchContentType::Message {
            document.title = self.message_title(document, issue);
        }
        let parties = self.parties(document);
        let mut node = None;
        let mut turn = None;
        let (base, tail) = match document.content_type {
            SearchContentType::Post => {
                ("absolute", format!("cairn://posts/{}", document.source_id))
            }
            SearchContentType::PostComment => {
                let parent = *self.post_comment_parents.get(&document.source_id)?;
                let comment = document.source_id.parse::<i64>().ok()?;
                ("absolute", build_post_comment_uri(parent, comment))
            }
            ref content_type if content_type.is_library() && !document.project_id.is_empty() => {
                self.project_keys.get(&document.project_id)?;
                let bare = external_uri(content_type, &document.source_id)?;
                ("project", bare.strip_prefix("cairn:/")?.to_string())
            }
            ref content_type if content_type.is_external() => {
                ("absolute", external_uri(content_type, &document.source_id)?)
            }
            SearchContentType::Notice => {
                let address = self.notice_addresses.get(&document.source_id)?;
                // WHY: Only executor, rebase and project notice pages render notice text.
                match cairn_uri::parse_uri(address) {
                    Some(cairn_uri::CairnResource::NodeRebase { .. }) if !address.contains('*') => {
                        let (_, tail) = address.strip_prefix("cairn://p/")?.split_once('/')?;
                        ("project", format!("/{tail}"))
                    }
                    Some(cairn_uri::CairnResource::Executor { .. }) => {
                        ("absolute", address.clone())
                    }
                    _ if document.project_id.is_empty() => ("absolute", address.clone()),
                    _ => {
                        let project = self.project_keys.get(&document.project_id)?;
                        let uri = cairn_uri::build_project_notices_uri(project);
                        ("project", strip(&uri, &build_project_uri(project))?)
                    }
                }
            }
            SearchContentType::Request => {
                let id = self
                    .request_numbers
                    .get(&document.source_id)
                    .map_or_else(|| document.source_id.clone(), ToString::to_string);
                (
                    "absolute",
                    cairn_uri::CairnResource::Request { id }.to_uri(),
                )
            }
            SearchContentType::Question => {
                let project = self.project_keys.get(&document.project_id)?;
                let nav = self.jobs.get(document.job_id.as_ref()?)?;
                let segment = self.question_segments.get(&document.source_id)?;
                let question_uri = |number, exec, coordinate: &str| match &nav.task_segment {
                    Some(task) => cairn_uri::build_task_question_uri(
                        project, number, exec, coordinate, task, segment,
                    ),
                    None => cairn_uri::build_node_question_uri(
                        project, number, exec, coordinate, segment,
                    ),
                };
                if let Some(thread_id) = &nav.thread_id {
                    let home = self.thread_home(thread_id)?;
                    document.thread_id = Some(thread_id.clone());
                    let uri = question_uri(0, 0, &home.session_coordinate());
                    ("thread", strip(&uri, &build_thread_uri(project, home))?)
                } else {
                    let number = i32::try_from(issue?).ok()?;
                    let exec = i32::try_from(nav.exec_seq?).ok()?;
                    let coordinate = nav.node_segment.as_deref()?;
                    node = Some(match &nav.task_segment {
                        Some(task) => format!("{exec}/{coordinate}/task/{task}"),
                        None => format!("{exec}/{coordinate}"),
                    });
                    let uri = question_uri(number, exec, coordinate);
                    ("project", strip(&uri, &build_project_uri(project))?)
                }
            }
            SearchContentType::Thread => {
                self.project_keys.get(&document.project_id)?;
                self.thread_home(&document.source_id)?;
                document.thread_id = Some(document.source_id.clone());
                ("thread", String::new())
            }
            SearchContentType::ThreadRow => {
                let project = self.project_keys.get(&document.project_id)?;
                let home = self.thread_home(document.thread_id.as_ref()?)?;
                let (_, table, pk) = split_thread_row_id(&document.source_id)?;
                let prefix = build_thread_uri(project, home);
                let uri = build_db_row_uri(&format!("{prefix}/db"), table, pk);
                ("thread", strip(&uri, &prefix)?)
            }
            _ => {
                let project = self.project_keys.get(&document.project_id)?;
                let nav = document.job_id.as_ref().and_then(|id| self.jobs.get(id));
                let thread = nav
                    .and_then(|nav| nav.thread_id.as_ref())
                    .and_then(|id| Some((id, self.thread_home(id)?)));
                if matches!(
                    document.content_type,
                    SearchContentType::Event | SearchContentType::Artifact
                ) {
                    if let Some(turn_seq) = self.turn_number(document) {
                        turn = Some(turn_seq);
                    }
                }
                let turn32 = turn.map(|turn| turn as i32);
                match (document.content_type.clone(), nav, thread) {
                    (
                        content_type @ (SearchContentType::Event | SearchContentType::Artifact),
                        Some(nav),
                        Some((thread_id, home)),
                    ) => {
                        let coordinate = home.session_coordinate();
                        let uri = node_uri(&content_type, project, 0, &coordinate, 0, nav, turn32);
                        document.thread_id = Some(thread_id.clone());
                        ("thread", strip(&uri, &build_thread_uri(project, home))?)
                    }
                    (
                        content_type @ (SearchContentType::Event | SearchContentType::Artifact),
                        Some(
                            nav @ JobNav {
                                node_segment: Some(segment),
                                exec_seq: Some(exec),
                                ..
                            },
                        ),
                        None,
                    ) if issue.is_some() => {
                        let number = issue? as i32;
                        let exec = *exec as i32;
                        node = Some(match &nav.task_segment {
                            Some(task) => format!("{exec}/{segment}/task/{task}"),
                            None => format!("{exec}/{segment}"),
                        });
                        let uri =
                            node_uri(&content_type, project, number, segment, exec, nav, turn32);
                        ("project", strip(&uri, &build_project_uri(project))?)
                    }
                    (content_type, _, _) => {
                        turn = None;
                        let uri = match (&content_type, issue) {
                            (SearchContentType::Comment, Some(number)) => {
                                match self.comment_seqs.get(&document.source_id) {
                                    Some(seq) => {
                                        build_issue_comment_uri(project, number as i32, *seq as i32)
                                    }
                                    None => build_issue_uri(project, number as i32),
                                }
                            }
                            (SearchContentType::Message, _) => {
                                match self.message_numbers.get(&document.source_id) {
                                    Some(number) => build_message_uri(project, *number as u64),
                                    None => match issue {
                                        Some(number) => {
                                            build_issue_messages_uri(project, number as i32)
                                        }
                                        None => build_project_messages_uri(project),
                                    },
                                }
                            }
                            (SearchContentType::Tenet, _) => {
                                let number = self.tenet_numbers.get(&document.source_id)?;
                                build_project_tenet_uri(project, &number.to_string())
                            }
                            (_, Some(number)) => build_issue_uri(project, number as i32),
                            (_, None) => build_project_uri(project),
                        };
                        ("project", strip(&uri, &build_project_uri(project))?)
                    }
                }
            }
        };
        let authored_uri_tail = if turn.is_none() {
            self.authored_uri_tail(document, base, &tail)
        } else {
            None
        };
        Some(SearchDocumentMeta {
            key,
            kind: document.content_type.public_kind().to_string(),
            project_id: document.project_id.clone(),
            issue,
            thread_id: document.thread_id.clone(),
            job_id: document.job_id.clone(),
            node,
            turn,
            role: document.role.clone(),
            title: document.title.clone(),
            uri_base: base.to_string(),
            uri_tail: tail,
            authored_uri_tail,
            created_at: document.created_at,
            parties,
        })
    }

    fn authored_uri_tail(
        &self,
        document: &SearchDocument,
        base: &str,
        tail: &str,
    ) -> Option<String> {
        let (run, event_seq) = document.authored_event.as_ref()?;
        let run_seq = i32::try_from(*self.authored_runs.get(run)?).ok()?;
        let home = tail.strip_suffix("/chat")?;
        let project = self.project_keys.get(&document.project_id)?;
        let prefix = match base {
            "thread" => {
                build_thread_uri(project, self.thread_home(document.thread_id.as_deref()?)?)
            }
            "project" => build_project_uri(project),
            _ => return None,
        };
        let event = build_transcript_event_uri(&format!("{prefix}{home}"), run_seq, *event_seq)?;
        strip(&event, &prefix)
    }

    fn thread_home(&self, thread_id: &str) -> Option<&cairn_uri::ThreadHome> {
        self.threads.get(thread_id).map(|(home, _)| home)
    }

    fn message_title(&self, document: &SearchDocument, issue: Option<i64>) -> String {
        let sender = &document.title;
        let recipients: Vec<String> = if document.recipient_jobs.is_empty() {
            let project = self.project_keys.get(&document.project_id);
            let channel = match (project, issue, &document.thread_id) {
                (Some(project), Some(number), _) => Some(build_issue_uri(project, number as i32)),
                (Some(project), None, Some(thread_id)) => self
                    .thread_home(thread_id)
                    .map(|home| build_thread_uri(project, home)),
                (Some(project), None, None) => Some(build_project_uri(project)),
                (None, _, _) => None,
            };
            channel.into_iter().collect()
        } else {
            document
                .recipient_jobs
                .iter()
                .filter_map(|job_id| self.job_address(job_id))
                .collect()
        };
        if recipients.is_empty() {
            format!("from {sender}")
        } else {
            format!("from {sender} to {}", recipients.join(", "))
        }
    }

    fn job_address(&self, job_id: &str) -> Option<String> {
        let nav = self.jobs.get(job_id)?;
        let home = match &nav.thread_id {
            Some(thread_id) => {
                let (home, project_id) = self.threads.get(thread_id)?;
                build_thread_uri(self.project_keys.get(project_id)?, home)
            }
            None => {
                let (number, project_id) = self.issues.get(nav.issue_id.as_ref()?)?;
                build_node_uri(
                    self.project_keys.get(project_id)?,
                    *number as i32,
                    nav.exec_seq? as i32,
                    nav.node_segment.as_ref()?,
                )
            }
        };
        Some(match &nav.task_segment {
            Some(task) => format!("{home}/task/{task}"),
            None => home,
        })
    }

    fn parties(&self, document: &SearchDocument) -> Vec<MetaParty> {
        let threads = document.party_threads.iter().map(|thread_id| MetaParty {
            thread_id: Some(thread_id.clone()),
            issue: None,
            project_id: document.project_id.clone(),
        });
        let issues = document.party_issues.iter().filter_map(|issue_id| {
            let (number, project_id) = self.issues.get(issue_id)?;
            Some(MetaParty {
                thread_id: None,
                issue: Some(*number),
                project_id: project_id.clone(),
            })
        });
        threads.chain(issues).collect()
    }

    fn turn_number(&self, document: &SearchDocument) -> Option<i64> {
        if document.content_type != SearchContentType::Event {
            return None;
        }
        let (session, sequence) = self.turns.get(document.turn_id.as_ref()?)?;
        self.turn_numbers
            .get(document.job_id.as_ref()?)?
            .number(session, *sequence)
    }
}

// WHY: cairn-uri addresses a thread-named node with zero issue and execution
// coordinates, which its builders recognize.
fn node_uri(
    content_type: &SearchContentType,
    project: &str,
    number: i32,
    node: &str,
    exec: i32,
    nav: &JobNav,
    turn: Option<i32>,
) -> String {
    match (content_type, nav.task_segment.as_deref(), turn) {
        (SearchContentType::Artifact, Some(task), _) => {
            build_task_artifact_uri(project, number, exec, node, task)
        }
        (SearchContentType::Artifact, None, _) => {
            build_node_artifact_uri(project, number, exec, node)
        }
        (_, Some(task), Some(turn)) => {
            build_task_chat_turn_uri(project, number, exec, node, task, turn)
        }
        (_, Some(task), None) => build_task_chat_uri(project, number, exec, node, task),
        (_, None, Some(turn)) => build_node_chat_turn_uri(project, number, exec, node, turn),
        (_, None, None) => build_node_chat_uri(project, number, exec, node),
    }
}

fn strip(uri: &str, prefix: &str) -> Option<String> {
    match uri.strip_prefix(prefix) {
        Some(tail) => Some(tail.to_string()),
        None => {
            log::warn!("search: {uri} does not start with {prefix}; no metadata row");
            None
        }
    }
}

fn job_nav_sql(placeholders: &str) -> String {
    format!(
        "SELECT job.id,
                COALESCE(parent.uri_segment, job.uri_segment),
                CASE WHEN job.parent_job_id IS NULL THEN NULL ELSE job.uri_segment END,
                COALESCE(exec.seq, parent_exec.seq),
                COALESCE(job.thread_id, parent.thread_id),
                COALESCE(job.issue_id, parent.issue_id)
           FROM jobs job
           LEFT JOIN jobs parent ON parent.id = job.parent_job_id
           LEFT JOIN executions exec ON exec.id = job.execution_id
           LEFT JOIN executions parent_exec ON parent_exec.id = parent.execution_id
          WHERE job.id IN ({placeholders})"
    )
}

fn job_nav_row(row: &turso::Row) -> DbResult<(String, JobNav)> {
    Ok((
        row.text(0)?,
        JobNav {
            node_segment: row.opt_text(1)?,
            task_segment: row.opt_text(2)?,
            exec_seq: row.opt_i64(3)?,
            thread_id: row.opt_text(4)?,
            issue_id: row.opt_text(5)?,
        },
    ))
}

async fn by_ids<T, F>(
    db: &LocalDb,
    ids: BTreeSet<String>,
    build_sql: impl Fn(&str) -> String,
    map: F,
) -> DbResult<HashMap<String, T>>
where
    F: Fn(&turso::Row) -> DbResult<(String, T)> + Send + Clone + 'static,
    T: Send + 'static,
{
    let ids: Vec<String> = ids.into_iter().collect();
    let mut out = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(LOOKUP_CHUNK) {
        let params: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
        out.extend(
            db.query_all(build_sql(&placeholders(chunk.len())), params, map.clone())
                .await?,
        );
    }
    Ok(out)
}

fn external_uri(content_type: &SearchContentType, source_id: &str) -> Option<String> {
    let (_, key) = source_id.split_once(':')?;
    match content_type {
        SearchContentType::Help if key.is_empty() => Some("cairn://help".to_string()),
        SearchContentType::Help => Some(format!("cairn://help?kind={key}")),
        SearchContentType::File => Some(format!("file:{key}?branch=main")),
        SearchContentType::Skill => Some(format!("cairn://skills/{key}")),
        SearchContentType::Agent => Some(format!("cairn://agents/{key}")),
        SearchContentType::Addon => Some(cairn_uri::build_addon_uri(key)),
        SearchContentType::Workflow => Some(format!("cairn://workflows/{key}")),
        SearchContentType::Response => Some(format!("cairn://responses/{key}")),
        SearchContentType::Route => Some(format!("cairn://routes/{key}")),
        SearchContentType::DbTable => Some(format!("cairn://db?table={key}")),
        _ => None,
    }
}

fn split_thread_row_id(source_id: &str) -> Option<(&str, &str, &str)> {
    let mut parts = source_id.splitn(3, ':');
    Some((parts.next()?, parts.next()?, parts.next()?))
}
