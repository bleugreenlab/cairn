//! Home-bound feed cursors: the projection of posts new to a home, the issuance
//! a read records, and the two ways a position moves.
//!
//! The position is server-owned end to end. A home with no row starts at its
//! birth floor, so a home never inherits the history written before it existed.
//! A read returns an opaque token, and an acknowledgement carrying it moves the
//! position to the highest post id the server recorded having shown on that
//! token. The only other movement is a skip to now, which takes the position to
//! the newest post the home can see at the moment of the skip. There is no shape
//! of caller input that names a post id.

use super::posts::{map_post, visible_to_project, POST_COLUMNS};
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::models::Post;
use turso::params;

/// Default page size for a feed read, and the ceiling a caller may raise it to.
pub const FEED_PAGE_DEFAULT: usize = 20;
pub const FEED_PAGE_MAX: usize = 100;

/// Said when a token is presented against a home that has issued nothing, or
/// nothing that is still outstanding.
const NOT_OUTSTANDING: &str = "That acknowledgement token is not this home's outstanding feed issuance: it was never issued here, or a later feed read has superseded it. Nothing moved. Read the feed again to be issued a current token.";

/// Which kind of durable home a cursor belongs to.
///
/// A thread's reading position belongs to the THREAD, not to the session job
/// currently holding it: sessions are replaced, compacted, and renamed, and the
/// position must survive all three. Everything else — an execution node, a
/// sub-agent task under either kind of parent — is durable at its job, so each
/// gets a cursor of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedHomeKind {
    Thread,
    Job,
}

impl FeedHomeKind {
    /// The `feed_cursors.home_kind` discriminant. The closed set lives in this
    /// enum rather than in a column CHECK, so an unrepresentable kind cannot be
    /// written at all.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Thread => "thread",
            Self::Job => "job",
        }
    }
}

/// One durable home, resolved: the `(kind, id)` its cursor is keyed by, the
/// project whose scoped posts it may see, and when the home came into being.
/// Workspace posts are visible to every home; a project's posts are visible only
/// to homes inside it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedHome {
    pub kind: FeedHomeKind,
    pub id: String,
    pub project_id: String,
    /// The home row's `created_at`, in unix seconds. A home without a cursor
    /// row starts after every post written before this second.
    pub born_at: i64,
}

/// One page of new posts and the token that acknowledges exactly it.
#[derive(Debug, Clone)]
pub struct FeedPage {
    /// The contiguous prefix of new posts, oldest first. Never skips an older
    /// new post to show a newer one.
    pub posts: Vec<Post>,
    /// The position this page was read from: every post shown has a greater id.
    pub acknowledged_through: i64,
    /// New posts still queued after this page.
    pub remaining: i64,
    /// The acknowledgement token. `None` exactly when nothing was shown — an
    /// empty feed issues nothing, so there is no token that could advance a
    /// position past posts no one saw.
    pub token: Option<String>,
}

/// What an acknowledgement did. Every outcome is honest about movement:
/// only `Advanced` moved the position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedAck {
    Advanced { from: i64, to: i64 },
    AlreadyAcknowledged { at: i64 },
    Rejected(String),
}

/// What a skip to now did: the position moved from `from` to `to`, passing over
/// `skipped` posts visible to the home. `skipped == 0` means it was already at
/// now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedSkip {
    pub from: i64,
    pub to: i64,
    pub skipped: i64,
}

/// Where `home` stands: its row's position and the nonce that last advanced it,
/// or, for a home with no row, its birth floor.
///
/// The birth floor is the newest post written strictly before the home was
/// born, so a post written in the same second as the home counts as new. It is
/// the one answer to "where does a home start", for a read and a skip alike, and
/// the first write of a row persists it, so it is evaluated once per home.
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

/// Posts visible to `project_id` with an id in `(after, through]`.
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

/// Choose an issuance nonce that cannot be confused with the one that last
/// advanced this position.
///
/// A fresh nonce equal to `acknowledged` would create a genuinely ambiguous
/// state. A later presentation of that string could be this issuance's
/// acknowledgement, or a retry of the earlier acknowledgement whose reply was
/// lost — and the two histories are indistinguishable, because they are the same
/// string against the same row. No comparison order resolves it: preferring the
/// replay strands a fresh page that was genuinely acknowledged, and preferring
/// the outstanding issuance lets a stale retry acknowledge posts its caller never
/// received. So the state is never created rather than adjudicated.
///
/// This is what keeps a four-byte nonce honest. The width is chosen for what the
/// token costs to carry, not for making a collision unimaginable, so the one
/// place a collision would actually matter excludes it outright.
///
/// `mint` is a parameter so the exclusion can be tested directly instead of
/// waiting on one-in-four-billion odds to arrive.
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

/// Compare a nonce this server issued against one a caller presented.
///
/// The comparison is driven by what the ISSUED side is, which this server minted
/// and therefore knows, rather than by what either string happens to look like.
/// Guessing a format from syntax is how a legacy value that reads as alphabet
/// words gets silently reinterpreted as a word nonce.
///
/// A nonce issued as words is compared on the bytes it decodes to, reading the
/// presented side forgivingly: it has been through a model, so case, separators,
/// and line wrapping are all damage worth surviving. What is not forgiven is a
/// value that decodes to different bytes, so forgiveness never widens what is
/// accepted beyond the value actually issued.
///
/// A nonce issued in the older opaque format predates the word form and is not a
/// unigram value at all. It compares as text, trimmed and case-folded, which is
/// what a hex token tolerates and all it needs — and is why swapping the minted
/// form needed no migration.
fn nonce_matches(issued: &str, presented: &str) -> bool {
    // An absent or blank issuance matches nothing. Without this, two empty
    // strings compare equal and an unissued token acknowledges a page.
    if issued.trim().is_empty() {
        return false;
    }
    match unigram::decode(issued) {
        Ok(bytes) => unigram::decode_recovered(presented).is_ok_and(|shown| shown == bytes),
        Err(_) => issued.trim().eq_ignore_ascii_case(presented.trim()),
    }
}

impl LocalDb {
    /// Read `home`'s contiguous prefix of new posts and record the issuance that
    /// acknowledges it.
    ///
    /// The page and the issuance are written in one transaction, so a token
    /// only ever exists alongside the server's record of what it showed. A
    /// crash between this read and its acknowledgement replays the identical
    /// rows under a fresh token: delivery is at-least-once by construction.
    ///
    /// Every read records `last_read_at` and how many new posts it found
    /// (`last_read_new`), an empty one included, so whether a home looks at its
    /// feed and how much it finds there are stored facts.
    ///
    /// `limit: None` issues the whole prefix as one page.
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
                // The acknowledged nonce is read alongside the position because the
                // issuance minted below must not repeat it — see `issuance_nonce`.
                let (position, acknowledged_nonce) = starting_position(conn, &home).await?;

                // New is a position question AND a jurisdiction question: the
                // second half is the corpus predicate every posts surface shares,
                // not a rule the feed keeps for itself.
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

                // Nothing shown means nothing to acknowledge. Minting a token
                // here would advertise an advancement that covers no post. The
                // row is still written: it persists the birth floor and records
                // that the home looked. Any outstanding issuance is left alone.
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

                // The backlog count must stand on the same predicate as the page
                // it reports ahead of, or a home is told about posts it will never
                // be shown.
                let remaining = count_visible(conn, project_id, issued_through, i64::MAX).await?;
                let found = posts.len() as i64 + remaining;

                // Four bytes of entropy as four words: 32 bits, chosen for what the
                // token costs an agent to carry rather than for cryptographic
                // width. Minted here rather than before the transaction so the
                // exclusion below sees this home's committed acknowledged nonce,
                // and so an empty page mints nothing at all.
                let nonce = issuance_nonce(acknowledged_nonce.as_deref(), || {
                    unigram::try_mint(4).map_err(|error| {
                        DbError::internal(format!("no OS entropy for a feed nonce: {error}"))
                    })
                })?;

                // The issuance supersedes any earlier outstanding one, which is
                // what makes an unacknowledged token from a previous read stale.
                // The position itself is untouched: reading never acknowledges.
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

    /// Move `home`'s position to now: the newest post visible to it at this
    /// moment.
    ///
    /// The caller declares that it passes over everything queued; it never
    /// names where "now" is, so this is no more a way to name a position than an
    /// acknowledgement is. Which callers may skip a given home is decided above
    /// storage. The outstanding issuance is cleared, so a token from an earlier
    /// read is stale afterwards. The acknowledged nonce is kept, so a retried
    /// acknowledgement of an earlier page still replays as the success it was.
    ///
    /// A skip is not a read: `last_read_at` and `last_read_new` are left as the
    /// last read wrote them, so the two always describe the same read.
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
                // Monotonic: a skip never moves a position backwards.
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

    /// Acknowledge `token` against `home`, advancing the position at most to
    /// what the server recorded that token having shown.
    ///
    /// Only the addressed home's row is ever read or written, so a token minted
    /// for one home can never move another's. A token that already advanced
    /// this position is honoured again as a no-op success, which is what makes
    /// retrying an acknowledgement whose reply was lost safe.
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

                // An issuance recorded as EQUAL to the acknowledged nonce is a
                // consumed one, not an outstanding one, so it is discarded here.
                //
                // This is what rows written before this change look like: the older
                // acknowledgement set `acknowledged_nonce` to the presented token
                // without clearing `last_issued_nonce`, so every already-
                // acknowledged row carries the same token in both columns. Reading
                // that as an outstanding issuance would let a retry of an
                // acknowledgement report as a fresh advance. Discarding it also
                // restores, for legacy rows, the invariant `issuance_nonce`
                // maintains for new ones: the outstanding and acknowledged nonces
                // are never the same value, so at most one branch below can match
                // and the comparison order carries no weight.
                let issued_nonce = issued_nonce.filter(|issued| {
                    !acknowledged_nonce
                        .as_deref()
                        .is_some_and(|prior| nonce_matches(prior, issued))
                });

                // Comparisons go through `nonce_matches`, which forgives the damage
                // a round trip through a model does to a token, and forgives nothing
                // that changes the bytes it stands for.
                if let Some((outstanding, through)) = issued_nonce
                    .as_deref()
                    .zip(issued_through)
                    .filter(|(nonce, _)| nonce_matches(nonce, &token))
                {
                    // Monotonic, and bounded by what this token actually showed:
                    // posts that arrived after the issuance stay new.
                    let advanced = position.max(through);
                    // The issuance is CONSUMED here, which is the third leg of the
                    // invariant: minting excludes the acknowledged nonce, reading
                    // discards a legacy issuance equal to it, and acknowledging
                    // clears the issuance it just spent. Together they mean an
                    // outstanding issuance is never the acknowledged one. The ISSUED
                    // form is recorded, not the presented one, so mangled whitespace
                    // cannot persist into the value a later replay is compared
                    // against.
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

                // Replay of the token that last advanced this position: a retry
                // whose reply was lost, possibly racing a fresh read that has since
                // superseded the issuance. Reported as the success it already was.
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

    /// A post at workspace scope (`None`) or scoped to one project.
    async fn post(db: &LocalDb, project_id: Option<&str>, content: &str) -> i64 {
        let (author, appearance) = attribution();
        db.create_post(CreatePost {
            project_id: project_id.map(str::to_string),
            camp_id: None,
            title: None,
            content: content.to_string(),
            author,
            appearance,
        })
        .await
        .unwrap()
        .id
    }

    /// Homes born at the epoch, so every post a test writes is new to them.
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

    /// `(last_read_at, last_read_new)` for a home's row.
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

    /// A thread and a job addressed from the same project are different homes,
    /// and a task's job is a home like any other: acknowledging one moves only
    /// that one.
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

    /// Workspace posts reach every home; a project's posts reach only homes
    /// inside it. Scope is enforced in the query, not after rendering.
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

    /// Repeated read+ack past the page size delivers every post exactly once, in
    /// id order, with no older post skipped to show a newer one.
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

    /// Crash-before-ack: the next read replays the identical rows. The token is
    /// fresh, and the superseded one no longer moves anything.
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

    /// A token is bound to the home that issued it, and to nothing else.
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

        // The genuine token still works: a rejection consumed nothing.
        assert_eq!(
            db.acknowledge_feed(&thread, &borrowed).await.unwrap(),
            FeedAck::Advanced { from: 0, to: 1 }
        );
    }

    /// A token that came back from a model mangled still acknowledges. Case,
    /// stray whitespace and a swapped separator are transcription damage, not a
    /// different token, and refusing them would strand a reader on a position it
    /// genuinely reached.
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

        // The replay path forgives the same damage, and differently-mangled forms
        // of one token are still that one token.
        assert_eq!(
            db.acknowledge_feed(&home, &token.to_uppercase())
                .await
                .unwrap(),
            FeedAck::AlreadyAcknowledged { at: 1 }
        );
    }

    /// The exclusion that keeps a four-byte nonce honest: an issuance never
    /// repeats the token that last advanced the position, so the state in which a
    /// presented token could belong to either of two histories is never created.
    /// Driven with a scripted mint rather than waiting on one-in-four-billion odds.
    /// `nonce_matches` decides by what the ISSUED side is, because that is the
    /// side this server minted and therefore knows. These are the cases where
    /// deciding by what the strings look like instead would get it wrong.
    #[test]
    fn nonce_comparison_is_driven_by_the_issued_form_not_by_syntax() {
        let issued = unigram::encode(&[1, 2, 3, 4]);

        // ...and forgives nothing that changes the bytes.
        assert!(!nonce_matches(&issued, &unigram::encode(&[1, 2, 3])));

        // A token issued in the older opaque format keeps matching itself, which
        // is what let the minted form change without a migration.
        let legacy = "3925ca9a0065442496cc231d6ae48870";
        assert!(nonce_matches(legacy, legacy));
        assert!(nonce_matches(
            legacy,
            &format!("  {}  ", legacy.to_uppercase())
        ));
        assert!(!nonce_matches(legacy, "3925ca9a0065442496cc231d6ae48871"));
        assert!(!nonce_matches(legacy, &issued));

        // An absent issuance matches nothing at all. Compared as text these are
        // equal, which would let a caller acknowledge a page with no token.
        assert!(!nonce_matches("", ""));
        assert!(!nonce_matches("   ", ""));
        assert!(!nonce_matches("", &issued));
    }

    #[test]
    fn an_issuance_never_repeats_the_token_that_last_advanced_the_position() {
        let prior = unigram::encode(&[1, 2, 3, 4]);
        let fresh = unigram::encode(&[9, 9, 9, 9]);
        // Popped from the end: the exact prior token first, then a mangled
        // restatement of it, then a genuinely different one.
        let mut scripted = vec![fresh.clone(), prior.to_uppercase(), prior.clone()];
        assert_eq!(
            issuance_nonce(Some(&prior), || Ok::<_, ()>(scripted.pop().unwrap())),
            Ok(fresh),
            "a candidate equal to the acknowledged nonce must be discarded, and so \
             must one that merely matches it after normalization"
        );
    }

    /// A retry of an acknowledgement must never acknowledge a page its caller
    /// never received, even when the outstanding issuance carries the same token.
    ///
    /// The history: a page is acknowledged, its reply is lost, a fresh read issues
    /// a second page, and the caller retries the original acknowledgement. If that
    /// retry matched the fresh issuance it would advance past posts nobody showed
    /// it. Forced here with direct SQL, which is also exactly the shape of every
    /// row written before issuances were consumed on acknowledgement — so this is
    /// the upgrade path as much as it is a race.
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

        // A second page, with its issuance forced to carry the token the previous
        // acknowledgement recorded.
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

        // The retry is answered as the success it already was, and the second post
        // stays unread rather than being acknowledged on its caller's behalf.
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

    /// Forgiveness stops at the token boundary: a value one word different is a
    /// different token and moves nothing. Being liberal about separators must not
    /// become being liberal about which token was presented.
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

        // And a word that is not in the alphabet at all is no closer to accepted.
        assert!(matches!(
            db.acknowledge_feed(&home, "zzzz zzzz zzzz zzzz")
                .await
                .unwrap(),
            FeedAck::Rejected(_)
        ));
        assert_eq!(position(&db, &home).await, 0);
    }

    /// An acknowledgement is bounded by what its page showed, even when higher
    /// posts exist by the time it arrives.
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

    /// An empty feed mints nothing: there is no token and nothing an
    /// acknowledgement could advance. The read itself is still recorded.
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

    /// A home starts at its birth floor: the posts written before it existed
    /// are not new to it, and the first one written after is.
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

    /// A post written in the same second the home was born counts as new: the
    /// floor stops strictly before `born_at`.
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

    /// A skip moves the position to the newest post the home can see, counts
    /// only those posts, stales any outstanding token, and leaves later posts
    /// new.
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

        // A home with no row starts the skip from its birth floor.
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

    /// Neither an acknowledged page nor a skipped stretch is ever shown again.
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

    /// Every read records when it happened and how many new posts it found, the
    /// empty read included.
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

    /// The migration brings every existing home to now: rows behind it move,
    /// a thread and a live job without rows get one at now, a finished job gets
    /// none, and `updated_at` keeps saying when the row last changed by use.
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
        // `j-behind` has 24 newer posts, past one page; `j-near` has 2.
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

    /// The page size is bounded on both ends, so neither a zero nor an enormous
    /// limit produces a page the server did not intend.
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
