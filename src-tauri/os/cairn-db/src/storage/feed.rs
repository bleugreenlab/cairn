use super::posts::{map_post, visible_to_project, POST_COLUMNS};
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::models::Post;
use turso::params;

pub const FEED_PAGE_DEFAULT: usize = 20;
pub const FEED_PAGE_MAX: usize = 100;

const NOT_OUTSTANDING: &str = "That acknowledgement token is not this home's outstanding feed issuance: it was never issued here, or a later feed read has superseded it. Nothing moved. Read the feed again to be issued a current token.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedHomeKind {
    Thread,
    Job,
}

impl FeedHomeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Thread => "thread",
            Self::Job => "job",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedHome {
    pub kind: FeedHomeKind,
    pub id: String,
    pub project_id: String,
    pub born_at: i64,
}

#[derive(Debug, Clone)]
pub struct FeedPage {
    pub posts: Vec<Post>,
    pub acknowledged_through: i64,
    pub remaining: i64,
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedAck {
    Advanced { from: i64, to: i64 },
    AlreadyAcknowledged { at: i64 },
    Rejected(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedSkip {
    pub from: i64,
    pub to: i64,
    pub skipped: i64,
}

async fn starting_position(
    conn: &TrackedConnection,
    home: &FeedHome,
) -> DbResult<(i64, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT acknowledged_post_id, acknowledged_nonce FROM feed_cursors
             WHERE home_kind = ?1 AND home_id = ?2",
            params![home.kind.as_str(), home.id.as_str()],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        return Ok((row.i64(0)?, row.opt_text(1)?));
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT COALESCE(MAX(id), 0) FROM posts WHERE created_at < ?1",
            params![home.born_at],
        )
        .await?;
    let floor = rows
        .next()
        .await?
        .ok_or_else(|| DbError::internal("feed birth floor returned no row"))?
        .i64(0)?;
    Ok((floor, None))
}

async fn count_visible(
    conn: &TrackedConnection,
    project_id: &str,
    after: i64,
    through: i64,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT COUNT(*) FROM posts WHERE id > ?1 AND id <= ?3 AND {}",
                visible_to_project(2)
            ),
            params![after, project_id, through],
        )
        .await?;
    rows.next()
        .await?
        .ok_or_else(|| DbError::internal("feed count returned no row"))?
        .i64(0)
}

// WHY: a fresh nonce equal to the acknowledged one would make a replay
// indistinguishable from a fresh acknowledgement.
fn issuance_nonce<E>(
    acknowledged: Option<&str>,
    mut mint: impl FnMut() -> Result<String, E>,
) -> Result<String, E> {
    loop {
        let candidate = mint()?;
        if !acknowledged.is_some_and(|prior| nonce_matches(prior, &candidate)) {
            return Ok(candidate);
        }
    }
}

fn nonce_matches(issued: &str, presented: &str) -> bool {
    if issued.trim().is_empty() {
        return false;
    }
    match unigram::decode(issued) {
        Ok(bytes) => unigram::decode_recovered(presented).is_ok_and(|shown| shown == bytes),
        Err(_) => issued.trim().eq_ignore_ascii_case(presented.trim()),
    }
}

impl LocalDb {
    pub async fn issue_feed_page(
        &self,
        home: &FeedHome,
        limit: Option<usize>,
    ) -> DbResult<FeedPage> {
        let limit = super::sql_limit(limit.map(|limit| limit.max(1)));
        let home = home.clone();
        self.write(move |conn| {
            let home = home.clone();
            Box::pin(async move {
                let kind = home.kind.as_str();
                let (id, project_id) = (home.id.as_str(), home.project_id.as_str());
                let (position, acknowledged_nonce) = starting_position(conn, &home).await?;

                let page_sql = format!(
                    "SELECT {POST_COLUMNS} FROM posts
                     WHERE id > ?1 AND {}
                     ORDER BY id ASC LIMIT ?3",
                    visible_to_project(2)
                );
                let mut rows = conn
                    .query(&page_sql, params![position, project_id, limit])
                    .await?;
                let mut posts = Vec::new();
                while let Some(row) = rows.next().await? {
                    posts.push(map_post(&row)?);
                }
                drop(rows);

                let Some(issued_through) = posts.last().map(|post| post.id) else {
                    conn.execute(
                        "INSERT INTO feed_cursors(
                             home_kind, home_id, acknowledged_post_id,
                             last_read_at, last_read_new, updated_at)
                         VALUES (?1, ?2, ?3, unixepoch(), 0, unixepoch())
                         ON CONFLICT(home_kind, home_id) DO UPDATE SET
                             last_read_at = excluded.last_read_at,
                             last_read_new = 0,
                             updated_at = excluded.updated_at",
                        params![kind, id, position],
                    )
                    .await?;
                    return Ok(FeedPage {
                        posts,
                        acknowledged_through: position,
                        remaining: 0,
                        token: None,
                    });
                };

                let remaining = count_visible(conn, project_id, issued_through, i64::MAX).await?;
                let found = posts.len() as i64 + remaining;

                let nonce = issuance_nonce(acknowledged_nonce.as_deref(), || {
                    unigram::try_mint(4).map_err(|error| {
                        DbError::internal(format!("no OS entropy for a feed nonce: {error}"))
                    })
                })?;

                conn.execute(
                    "INSERT INTO feed_cursors(
                         home_kind, home_id, acknowledged_post_id,
                         last_issued_nonce, last_issued_through,
                         last_read_at, last_read_new, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, unixepoch(), ?6, unixepoch())
                     ON CONFLICT(home_kind, home_id) DO UPDATE SET
                         last_issued_nonce = excluded.last_issued_nonce,
                         last_issued_through = excluded.last_issued_through,
                         last_read_at = excluded.last_read_at,
                         last_read_new = excluded.last_read_new,
                         updated_at = excluded.updated_at",
                    params![kind, id, position, nonce.as_str(), issued_through, found],
                )
                .await?;

                Ok(FeedPage {
                    posts,
                    acknowledged_through: position,
                    remaining,
                    token: Some(nonce),
                })
            })
        })
        .await
    }

    pub async fn skip_feed_to_now(&self, home: &FeedHome) -> DbResult<FeedSkip> {
        let home = home.clone();
        self.write(move |conn| {
            let home = home.clone();
            Box::pin(async move {
                let (from, _) = starting_position(conn, &home).await?;
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT COALESCE(MAX(id), 0) FROM posts WHERE {}",
                            visible_to_project(1)
                        ),
                        params![home.project_id.as_str()],
                    )
                    .await?;
                let newest = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::internal("feed newest post returned no row"))?
                    .i64(0)?;
                drop(rows);
                let to = from.max(newest);
                let skipped = count_visible(conn, &home.project_id, from, to).await?;
                conn.execute(
                    "INSERT INTO feed_cursors(
                         home_kind, home_id, acknowledged_post_id, updated_at)
                     VALUES (?1, ?2, ?3, unixepoch())
                     ON CONFLICT(home_kind, home_id) DO UPDATE SET
                         acknowledged_post_id = excluded.acknowledged_post_id,
                         last_issued_nonce = NULL,
                         last_issued_through = NULL,
                         updated_at = excluded.updated_at",
                    params![home.kind.as_str(), home.id.as_str(), to],
                )
                .await?;
                Ok(FeedSkip { from, to, skipped })
            })
        })
        .await
    }

    pub async fn acknowledge_feed(&self, home: &FeedHome, token: &str) -> DbResult<FeedAck> {
        let kind = home.kind.as_str();
        let id = home.id.clone();
        let token = token.to_string();
        self.write(move |conn| {
            let (id, token) = (id.clone(), token.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT acknowledged_post_id, last_issued_nonce,
                                last_issued_through, acknowledged_nonce
                         FROM feed_cursors WHERE home_kind = ?1 AND home_id = ?2",
                        params![kind, id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(FeedAck::Rejected(NOT_OUTSTANDING.to_string()));
                };
                let position = row.i64(0)?;
                let issued_nonce = row.opt_text(1)?;
                let issued_through = row.opt_i64(2)?;
                let acknowledged_nonce = row.opt_text(3)?;
                drop(rows);

                // WHY: legacy rows carry the same token as acknowledged and issued, so a read
                // must not treat that issuance as outstanding.
                let issued_nonce = issued_nonce.filter(|issued| {
                    !acknowledged_nonce
                        .as_deref()
                        .is_some_and(|prior| nonce_matches(prior, issued))
                });

                if let Some((outstanding, through)) = issued_nonce
                    .as_deref()
                    .zip(issued_through)
                    .filter(|(nonce, _)| nonce_matches(nonce, &token))
                {
                    let advanced = position.max(through);
                    conn.execute(
                        "UPDATE feed_cursors
                         SET acknowledged_post_id = ?3, acknowledged_nonce = ?4,
                             last_issued_nonce = NULL, last_issued_through = NULL,
                             updated_at = unixepoch()
                         WHERE home_kind = ?1 AND home_id = ?2",
                        params![kind, id.as_str(), advanced, outstanding],
                    )
                    .await?;
                    return Ok(FeedAck::Advanced {
                        from: position,
                        to: advanced,
                    });
                }

                if acknowledged_nonce
                    .as_deref()
                    .is_some_and(|nonce| nonce_matches(nonce, &token))
                {
                    return Ok(FeedAck::AlreadyAcknowledged { at: position });
                }

                Ok(FeedAck::Rejected(NOT_OUTSTANDING.to_string()))
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::CreatePost;
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
        VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    };

    const PROJECT: &str = "project-a";
    const OTHER_PROJECT: &str = "project-b";

    fn attribution() -> (PrincipalRef, AppearanceSnapshot) {
        let actor = PrincipalRef::Human {
            issuer: "https://identity.example".to_string(),
            subject: "author".to_string(),
            organization: None,
        };
        let verification = VerificationRecord::new(
            VerificationMethod::JwtOperator,
            VerificationStatus::Verified,
            Some("https://identity.example".to_string()),
            Some("author".to_string()),
            None,
            None,
            VerificationStrength::new("strong").unwrap(),
            900,
            vec![cairn_common::identity::ProofAlgorithm::Ed25519],
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedOperator,
            Address::Invoke { origin: None },
            verification,
            900,
            None,
        )
        .unwrap();
        let snapshot = AppearanceSnapshot::new(actor.clone(), evidence, vec![], None).unwrap();
        (actor, snapshot)
    }

    async fn fixture(name: &str) -> LocalDb {
        let db = crate::storage::migrated_test_db(name).await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO workspaces(id, name, created_at, updated_at)
                     VALUES ('workspace-1', 'Workspace', 1, 1)",
                    (),
                )
                .await?;
                for key in [PROJECT, OTHER_PROJECT] {
                    conn.execute(
                        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                         VALUES (?1, 'workspace-1', ?1, ?1, '/tmp/project', 1, 1)",
                        params![key],
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        db
    }

    async fn post(db: &LocalDb, project_id: Option<&str>, content: &str) -> i64 {
        let (author, appearance) = attribution();
        db.create_post(CreatePost {
            project_id: project_id.map(str::to_string),
            title: None,
            content: content.to_string(),
            author,
            appearance,
        })
        .await
        .unwrap()
        .id
    }

    fn thread_home(id: &str) -> FeedHome {
        FeedHome {
            kind: FeedHomeKind::Thread,
            id: id.to_string(),
            project_id: PROJECT.to_string(),
            born_at: 0,
        }
    }

    fn job_home(id: &str) -> FeedHome {
        FeedHome {
            kind: FeedHomeKind::Job,
            id: id.to_string(),
            project_id: PROJECT.to_string(),
            born_at: 0,
        }
    }

    async fn created_at(db: &LocalDb, post_id: i64) -> i64 {
        db.query_opt(
            "SELECT created_at FROM posts WHERE id = ?1",
            (post_id,),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap()
    }

    async fn last_read(db: &LocalDb, home: &FeedHome) -> (Option<i64>, Option<i64>) {
        db.query_opt(
            "SELECT last_read_at, last_read_new FROM feed_cursors
             WHERE home_kind = ?1 AND home_id = ?2",
            (home.kind.as_str().to_string(), home.id.clone()),
            |row| Ok((row.opt_i64(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
        .unwrap_or((None, None))
    }

    fn ids(page: &FeedPage) -> Vec<i64> {
        page.posts.iter().map(|post| post.id).collect()
    }

    async fn position(db: &LocalDb, home: &FeedHome) -> i64 {
        db.query_opt(
            "SELECT acknowledged_post_id FROM feed_cursors WHERE home_kind = ?1 AND home_id = ?2",
            (home.kind.as_str().to_string(), home.id.clone()),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap_or(0)
    }

    #[tokio::test]
    async fn each_durable_home_holds_its_own_position() {
        let db = fixture("feed-independent-homes.db").await;
        post(&db, None, "first").await;
        post(&db, None, "second").await;
        let thread = thread_home("thread-row-1");
        let node = job_home("job-node");
        let task = job_home("job-task");

        let thread_page = db.issue_feed_page(&thread, Some(10)).await.unwrap();
        let node_page = db.issue_feed_page(&node, Some(10)).await.unwrap();
        let task_page = db.issue_feed_page(&task, Some(10)).await.unwrap();
        assert_eq!(ids(&thread_page), vec![1, 2]);
        assert_eq!(ids(&node_page), vec![1, 2]);
        assert_eq!(ids(&task_page), vec![1, 2]);

        db.acknowledge_feed(&thread, thread_page.token.as_deref().unwrap())
            .await
            .unwrap();
        assert!(db
            .issue_feed_page(&thread, Some(10))
            .await
            .unwrap()
            .posts
            .is_empty());
        assert_eq!(
            ids(&db.issue_feed_page(&node, Some(10)).await.unwrap()),
            vec![1, 2]
        );
        assert_eq!(
            ids(&db.issue_feed_page(&task, Some(10)).await.unwrap()),
            vec![1, 2]
        );
    }

    #[tokio::test]
    async fn scope_admits_workspace_and_the_home_s_own_project_only() {
        let db = fixture("feed-scope.db").await;
        let workspace = post(&db, None, "everyone").await;
        let own = post(&db, Some(PROJECT), "our project").await;
        post(&db, Some(OTHER_PROJECT), "not ours").await;

        let page = db
            .issue_feed_page(&thread_home("t"), Some(10))
            .await
            .unwrap();
        assert_eq!(ids(&page), vec![workspace, own]);
        assert_eq!(page.remaining, 0);
    }

    #[tokio::test]
    async fn every_post_arrives_exactly_once_oldest_first_across_pages() {
        let db = fixture("feed-paging.db").await;
        for index in 0..5 {
            post(&db, None, &format!("post {index}")).await;
        }
        let home = thread_home("t");

        let mut seen = Vec::new();
        let mut remaining_seen = Vec::new();
        loop {
            let page = db.issue_feed_page(&home, Some(2)).await.unwrap();
            let Some(token) = page.token.clone() else {
                assert!(page.posts.is_empty());
                break;
            };
            assert!(page.posts.len() <= 2, "a page never exceeds its limit");
            remaining_seen.push(page.remaining);
            seen.extend(ids(&page));
            db.acknowledge_feed(&home, &token).await.unwrap();
        }
        assert_eq!(seen, vec![1, 2, 3, 4, 5]);
        assert_eq!(remaining_seen, vec![3, 1, 0]);
    }

    #[tokio::test]
    async fn reading_twice_without_acknowledging_replays_the_page_under_a_fresh_token() {
        let db = fixture("feed-replay.db").await;
        post(&db, None, "first").await;
        post(&db, None, "second").await;
        let home = thread_home("t");

        let first = db.issue_feed_page(&home, Some(10)).await.unwrap();
        let second = db.issue_feed_page(&home, Some(10)).await.unwrap();
        assert_eq!(ids(&first), ids(&second));
        assert_ne!(first.token, second.token);
        assert_eq!(first.acknowledged_through, second.acknowledged_through);

        let stale = first.token.unwrap();
        assert!(matches!(
            db.acknowledge_feed(&home, &stale).await.unwrap(),
            FeedAck::Rejected(_)
        ));
        assert_eq!(position(&db, &home).await, 0);

        assert_eq!(
            db.acknowledge_feed(&home, second.token.as_deref().unwrap())
                .await
                .unwrap(),
            FeedAck::Advanced { from: 0, to: 2 }
        );
    }

    #[tokio::test]
    async fn a_token_moves_only_the_home_it_was_issued_for() {
        let db = fixture("feed-cross-home.db").await;
        post(&db, None, "first").await;
        let thread = thread_home("t");
        let node = job_home("j");

        let thread_page = db.issue_feed_page(&thread, Some(10)).await.unwrap();
        db.issue_feed_page(&node, Some(10)).await.unwrap();
        let borrowed = thread_page.token.unwrap();

        assert!(matches!(
            db.acknowledge_feed(&node, &borrowed).await.unwrap(),
            FeedAck::Rejected(_)
        ));
        assert_eq!(position(&db, &node).await, 0);

        assert_eq!(
            db.acknowledge_feed(&thread, &borrowed).await.unwrap(),
            FeedAck::Advanced { from: 0, to: 1 }
        );
    }

    #[tokio::test]
    async fn acknowledging_survives_the_mangling_a_round_trip_introduces() {
        let db = fixture("feed-mangled-ack.db").await;
        post(&db, None, "first").await;
        let home = thread_home("t");

        let token = db
            .issue_feed_page(&home, Some(10))
            .await
            .unwrap()
            .token
            .unwrap();
        let mangled = format!("  {}  ", token.to_uppercase().replace(' ', " - "));
        assert_eq!(
            db.acknowledge_feed(&home, &mangled).await.unwrap(),
            FeedAck::Advanced { from: 0, to: 1 }
        );

        assert_eq!(
            db.acknowledge_feed(&home, &token.to_uppercase())
                .await
                .unwrap(),
            FeedAck::AlreadyAcknowledged { at: 1 }
        );
    }

    #[test]
    fn nonce_comparison_is_driven_by_the_issued_form_not_by_syntax() {
        let issued = unigram::encode(&[1, 2, 3, 4]);

        assert!(!nonce_matches(&issued, &unigram::encode(&[1, 2, 3])));

        let legacy = "3925ca9a0065442496cc231d6ae48870";
        assert!(nonce_matches(legacy, legacy));
        assert!(nonce_matches(
            legacy,
            &format!("  {}  ", legacy.to_uppercase())
        ));
        assert!(!nonce_matches(legacy, "3925ca9a0065442496cc231d6ae48871"));
        assert!(!nonce_matches(legacy, &issued));

        assert!(!nonce_matches("", ""));
        assert!(!nonce_matches("   ", ""));
        assert!(!nonce_matches("", &issued));
    }

    #[test]
    fn an_issuance_never_repeats_the_token_that_last_advanced_the_position() {
        let prior = unigram::encode(&[1, 2, 3, 4]);
        let fresh = unigram::encode(&[9, 9, 9, 9]);
        let mut scripted = vec![fresh.clone(), prior.to_uppercase(), prior.clone()];
        assert_eq!(
            issuance_nonce(Some(&prior), || Ok::<_, ()>(scripted.pop().unwrap())),
            Ok(fresh),
            "a candidate equal to the acknowledged nonce must be discarded, and so \
             must one that merely matches it after normalization"
        );
    }

    #[tokio::test]
    async fn a_retry_cannot_acknowledge_a_page_its_caller_never_received() {
        let db = fixture("feed-stale-retry.db").await;
        post(&db, None, "first").await;
        let home = thread_home("t");

        let first = db
            .issue_feed_page(&home, Some(10))
            .await
            .unwrap()
            .token
            .unwrap();
        assert_eq!(
            db.acknowledge_feed(&home, &first).await.unwrap(),
            FeedAck::Advanced { from: 0, to: 1 }
        );

        post(&db, None, "second").await;
        db.issue_feed_page(&home, Some(10)).await.unwrap();
        let (kind, id, collided) = (
            home.kind.as_str().to_string(),
            home.id.clone(),
            first.clone(),
        );
        db.write(move |conn| {
            let (kind, id, collided) = (kind.clone(), id.clone(), collided.clone());
            Box::pin(async move {
                conn.execute(
                    "UPDATE feed_cursors SET last_issued_nonce = ?3, last_issued_through = 2
                     WHERE home_kind = ?1 AND home_id = ?2",
                    params![kind, id, collided],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        assert_eq!(
            db.acknowledge_feed(&home, &first).await.unwrap(),
            FeedAck::AlreadyAcknowledged { at: 1 }
        );
        assert_eq!(position(&db, &home).await, 1);
        assert_eq!(
            ids(&db.issue_feed_page(&home, Some(10)).await.unwrap()),
            vec![2],
            "the page the retry did not acknowledge is still waiting"
        );
    }

    #[tokio::test]
    async fn a_token_one_word_off_is_still_rejected() {
        let db = fixture("feed-near-miss.db").await;
        post(&db, None, "first").await;
        let home = thread_home("t");

        let token = db
            .issue_feed_page(&home, Some(10))
            .await
            .unwrap()
            .token
            .unwrap();
        let mut words: Vec<&str> = token.split(' ').collect();
        let swapped = if words[0] == unigram::ALPHABET[0] {
            unigram::ALPHABET[1]
        } else {
            unigram::ALPHABET[0]
        };
        words[0] = swapped;
        assert!(matches!(
            db.acknowledge_feed(&home, &words.join(" ")).await.unwrap(),
            FeedAck::Rejected(_)
        ));
        assert_eq!(position(&db, &home).await, 0);

        assert!(matches!(
            db.acknowledge_feed(&home, "zzzz zzzz zzzz zzzz")
                .await
                .unwrap(),
            FeedAck::Rejected(_)
        ));
        assert_eq!(position(&db, &home).await, 0);
    }

    #[tokio::test]
    async fn acknowledgement_stops_at_what_its_page_showed() {
        let db = fixture("feed-bounded.db").await;
        post(&db, None, "first").await;
        post(&db, None, "second").await;
        let home = thread_home("t");

        let page = db.issue_feed_page(&home, Some(10)).await.unwrap();
        assert_eq!(ids(&page), vec![1, 2]);

        post(&db, None, "third").await;
        post(&db, None, "fourth").await;

        assert_eq!(
            db.acknowledge_feed(&home, page.token.as_deref().unwrap())
                .await
                .unwrap(),
            FeedAck::Advanced { from: 0, to: 2 },
            "posts that arrived after the issuance stay unread"
        );
        assert_eq!(
            ids(&db.issue_feed_page(&home, Some(10)).await.unwrap()),
            vec![3, 4]
        );
    }

    #[tokio::test]
    async fn an_empty_feed_issues_no_advancement() {
        let db = fixture("feed-empty.db").await;
        let home = thread_home("t");

        let page = db.issue_feed_page(&home, Some(10)).await.unwrap();
        assert!(page.posts.is_empty());
        assert_eq!(page.token, None);
        assert_eq!(page.remaining, 0);
        assert_eq!(
            db.query_opt(
                "SELECT COUNT(*) FROM feed_cursors WHERE last_issued_nonce IS NOT NULL",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            Some(0),
            "reading an empty feed records no issuance"
        );
        assert!(matches!(
            db.acknowledge_feed(&home, "anything").await.unwrap(),
            FeedAck::Rejected(_)
        ));
    }

    #[tokio::test]
    async fn a_home_born_after_posts_sees_none_of_them() {
        let db = fixture("feed-born-after.db").await;
        let mut last = 0;
        for index in 0..3 {
            last = post(&db, None, &format!("history {index}")).await;
        }
        let home = FeedHome {
            born_at: created_at(&db, last).await + 1,
            ..thread_home("newborn")
        };

        let page = db.issue_feed_page(&home, Some(10)).await.unwrap();
        assert!(page.posts.is_empty());
        assert_eq!(page.token, None);
        assert_eq!(position(&db, &home).await, last, "the floor is persisted");

        let fresh = post(&db, None, "after birth").await;
        assert_eq!(
            ids(&db.issue_feed_page(&home, Some(10)).await.unwrap()),
            vec![fresh]
        );
    }

    #[tokio::test]
    async fn a_post_in_the_home_s_birth_second_is_new() {
        let db = fixture("feed-birth-second.db").await;
        let first = post(&db, None, "same second").await;
        let home = FeedHome {
            born_at: created_at(&db, first).await,
            ..thread_home("t")
        };
        assert_eq!(
            ids(&db.issue_feed_page(&home, Some(10)).await.unwrap()),
            vec![first]
        );
    }

    #[tokio::test]
    async fn skipping_brings_a_home_to_now() {
        let db = fixture("feed-skip.db").await;
        post(&db, None, "workspace").await;
        post(&db, Some(PROJECT), "ours").await;
        let theirs = post(&db, Some(OTHER_PROJECT), "not ours").await;
        let home = thread_home("t");

        let stale = db
            .issue_feed_page(&home, Some(1))
            .await
            .unwrap()
            .token
            .unwrap();
        let read = last_read(&db, &home).await;
        assert_eq!(read.1, Some(2));
        assert_eq!(
            db.skip_feed_to_now(&home).await.unwrap(),
            FeedSkip {
                from: 0,
                to: 2,
                skipped: 2
            },
            "another project's post is neither counted nor the target"
        );
        assert!(matches!(
            db.acknowledge_feed(&home, &stale).await.unwrap(),
            FeedAck::Rejected(_)
        ));
        assert_eq!(position(&db, &home).await, 2);
        assert_eq!(
            last_read(&db, &home).await,
            read,
            "a skip is not a read: the last read's time and count stay paired"
        );

        assert_eq!(
            db.skip_feed_to_now(&home).await.unwrap(),
            FeedSkip {
                from: 2,
                to: 2,
                skipped: 0
            }
        );
        let fresh = post(&db, None, "after the skip").await;
        assert!(fresh > theirs);
        assert_eq!(
            ids(&db.issue_feed_page(&home, Some(10)).await.unwrap()),
            vec![fresh]
        );

        let newborn = FeedHome {
            born_at: created_at(&db, fresh).await + 1,
            ..job_home("newborn")
        };
        assert_eq!(
            db.skip_feed_to_now(&newborn).await.unwrap(),
            FeedSkip {
                from: fresh,
                to: fresh,
                skipped: 0
            }
        );
        assert_eq!(
            last_read(&db, &newborn).await,
            (None, None),
            "a skip without any read records no read"
        );
    }

    #[tokio::test]
    async fn an_acknowledged_page_never_reappears() {
        let db = fixture("feed-no-reappear.db").await;
        for index in 0..4 {
            post(&db, None, &format!("post {index}")).await;
        }
        let home = thread_home("t");

        let page = db.issue_feed_page(&home, Some(2)).await.unwrap();
        db.acknowledge_feed(&home, page.token.as_deref().unwrap())
            .await
            .unwrap();
        let next = db.issue_feed_page(&home, Some(10)).await.unwrap();
        assert!(ids(&next).iter().all(|id| !ids(&page).contains(id)));
        assert_eq!(ids(&next), vec![3, 4]);

        db.skip_feed_to_now(&home).await.unwrap();
        assert!(db
            .issue_feed_page(&home, Some(10))
            .await
            .unwrap()
            .posts
            .is_empty());
    }

    #[tokio::test]
    async fn a_read_records_when_and_how_much_it_found() {
        let db = fixture("feed-telemetry.db").await;
        let home = thread_home("t");

        db.issue_feed_page(&home, Some(10)).await.unwrap();
        let (at, found) = last_read(&db, &home).await;
        assert!(at.is_some());
        assert_eq!(found, Some(0));

        for index in 0..3 {
            post(&db, None, &format!("post {index}")).await;
        }
        db.issue_feed_page(&home, Some(1)).await.unwrap();
        assert_eq!(last_read(&db, &home).await.1, Some(3));
    }

    #[tokio::test]
    async fn the_migration_moves_existing_homes_to_now() {
        use crate::storage::{MigrationRunner, TURSO_MIGRATIONS};
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("feed-now.turso.db"))
            .await
            .unwrap();
        let name = "feed_starts_at_now";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .expect("feed_starts_at_now is in the lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES('t-cursorless', 'p', 'cursorless', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j-running', 'p', 'running', 1, 1), ('j-done', 'p', 'complete', 1, 1);",
        )
        .await
        .unwrap();
        let newest = FEED_PAGE_DEFAULT as i64 + 5;
        for index in 0..newest {
            post(&db, None, &format!("post {index}")).await;
        }
        db.execute_script(
            "INSERT INTO feed_cursors(home_kind, home_id, acknowledged_post_id, updated_at)
               VALUES('thread', 't-never', 0, 7);
             INSERT INTO feed_cursors(home_kind, home_id, acknowledged_post_id,
                                      last_issued_nonce, last_issued_through, acknowledged_nonce, updated_at)
               VALUES('job', 'j-behind', 1, 'a b c d', 2, 'e f g h', 9),
                     ('job', 'j-near', 23, 'i j k l', 25, NULL, 11);",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        let rows = db
            .query_all(
                "SELECT home_kind || ':' || home_id, acknowledged_post_id, last_issued_nonce,
                        acknowledged_nonce, updated_at, last_read_at
                 FROM feed_cursors ORDER BY home_kind, home_id",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.i64(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                        row.i64(4)?,
                        row.opt_i64(5)?,
                    ))
                },
            )
            .await
            .unwrap();
        let homes: Vec<&str> = rows.iter().map(|row| row.0.as_str()).collect();
        assert_eq!(
            homes,
            vec![
                "job:j-behind",
                "job:j-near",
                "job:j-running",
                "thread:t-cursorless",
                "thread:t-never"
            ],
            "a finished job gets no row"
        );
        let near = &rows[1];
        assert_eq!(
            (near.1, near.2.as_deref(), near.5),
            (23, Some("i j k l"), Some(11)),
            "a home within one page keeps its place and its issuance"
        );
        assert!(
            rows.iter()
                .filter(|row| row.0 != "job:j-near")
                .all(|row| row.1 == newest),
            "{rows:?}"
        );
        let behind = &rows[0];
        assert_eq!(behind.2, None, "the outstanding issuance is cleared");
        assert_eq!(
            behind.3.as_deref(),
            Some("e f g h"),
            "a replay still replays"
        );
        assert_eq!(
            (behind.4, behind.5),
            (9, Some(9)),
            "a read row is backfilled"
        );
        let never = &rows[4];
        assert_eq!((never.4, never.5), (7, None), "an unread row is not");
    }

    #[tokio::test]
    async fn the_page_size_is_clamped_at_both_ends() {
        let db = fixture("feed-limits.db").await;
        for index in 0..3 {
            post(&db, None, &format!("post {index}")).await;
        }
        let home = thread_home("t");
        assert_eq!(
            ids(&db.issue_feed_page(&home, Some(0)).await.unwrap()),
            vec![1]
        );
    }
}
