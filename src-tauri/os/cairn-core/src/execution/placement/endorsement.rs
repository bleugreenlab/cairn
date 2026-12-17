//! Exact shares derived from active endorsement stamps.
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::{
    sql::{placeholders, IN_LIST_CHUNK},
    turso::Value,
};
use num_bigint::BigInt;
use num_rational::Ratio;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    ops::{Add, AddAssign},
    str::FromStr,
    sync::Arc,
};

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Support(Ratio<BigInt>);
impl Support {
    /// Human-facing shares omit a denominator of one; the wire form never does.
    pub fn display_share(&self) -> String {
        if self.0.denom() == &BigInt::from(1) {
            self.0.numer().to_string()
        } else {
            self.to_string()
        }
    }

    pub fn share(n: u64) -> Self {
        assert!(n > 0, "active endorsements have a positive denominator");
        Self(Ratio::new(BigInt::from(1), BigInt::from(n)))
    }
}
impl fmt::Display for Support {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.0.numer(), self.0.denom())
    }
}
impl FromStr for Support {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        let (p, q) = s.split_once('/').ok_or("support takes p/q")?;
        let p = BigInt::from_str(p).map_err(|e| e.to_string())?;
        let q = BigInt::from_str(q).map_err(|e| e.to_string())?;
        if q == BigInt::from(0) {
            return Err("support denominator is zero".into());
        }
        Ok(Self(Ratio::new(p, q)))
    }
}
impl Serialize for Support {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}
impl<'de> Deserialize<'de> for Support {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
impl AddAssign for Support {
    fn add_assign(&mut self, rhs: Self) {
        self.0 += rhs.0;
    }
}
impl Add for Support {
    type Output = Self;
    fn add(self, rhs: Self) -> Self {
        Self(self.0 + rhs.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endorser {
    pub thread_id: String,
    pub thread_name: String,
    pub thread_uri: String,
    pub share: Support,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Share {
    pub issue_id: String,
    pub project_key: String,
    pub issue_number: i32,
    pub title: String,
    pub reason: String,
    pub since: i64,
    pub share: Support,
}
pub fn issue_sql(n: usize) -> String {
    format!("SELECT issue_id,principal_key FROM issue_endorsements WHERE issue_id IN ({}) AND ended_at IS NULL",placeholders(n))
}
pub fn denominator_sql(n: usize) -> String {
    // Turso sorts GROUP BY even when the partial index covers it. Each requested
    // principal instead gets one covering count seek, with no stamp table scan.
    let wanted = vec!["(?)"; n].join(",");
    format!("WITH wanted(principal_key) AS (VALUES {wanted}) SELECT principal_key,(SELECT COUNT(*) FROM issue_endorsements e WHERE e.principal_key=w.principal_key AND e.ended_at IS NULL) FROM wanted w")
}
pub const SHARES_SQL:&str="SELECT e.issue_id,p.key,i.number,i.title,e.reason,e.since FROM issue_endorsements e JOIN issues i ON i.id=e.issue_id JOIN projects p ON p.id=i.project_id WHERE e.principal_key=?1 AND e.ended_at IS NULL ORDER BY e.issue_id";
fn values(ids: &[String]) -> Vec<Value> {
    ids.iter().cloned().map(Value::Text).collect()
}
async fn counts_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    keys: &[String],
) -> cairn_core_base::storage::DbResult<HashMap<String, u64>> {
    let mut out = HashMap::new();
    for chunk in keys.chunks(IN_LIST_CHUNK) {
        let mut rows = conn
            .query(&denominator_sql(chunk.len()), values(chunk))
            .await?;
        while let Some(row) = rows.next().await? {
            out.insert(row.text(0)?, row.i64(1)? as u64);
        }
    }
    Ok(out)
}

#[derive(Default)]
struct Snapshot {
    stamps: BTreeSet<(String, String)>,
    counts: HashMap<String, u64>,
    names: HashMap<String, (cairn_uri::ThreadHome, String)>,
}

async fn snapshot_conn<F: std::future::Future<Output = ()>>(
    conn: &cairn_core_base::storage::TrackedConnection,
    issues: &[String],
    requested: BTreeSet<String>,
    between: F,
) -> cairn_core_base::storage::DbResult<Snapshot> {
    let mut out = Snapshot::default();
    for chunk in issues.chunks(IN_LIST_CHUNK) {
        let mut rows = conn.query(&issue_sql(chunk.len()), values(chunk)).await?;
        while let Some(row) = rows.next().await? {
            out.stamps.insert((row.text(0)?, row.text(1)?));
        }
    }
    // The test seam commits another connection here, after this snapshot is fixed.
    between.await;
    let mut keys = requested;
    keys.extend(out.stamps.iter().map(|(_, key)| key.clone()));
    let keys: Vec<String> = keys.into_iter().collect();
    out.counts = counts_conn(conn, &keys).await?;
    let ids: Vec<String> = keys
        .iter()
        .filter_map(|key| key.strip_prefix("thread:").map(str::to_owned))
        .collect();
    for chunk in ids.chunks(IN_LIST_CHUNK) {
        let sql = format!("SELECT t.id,t.name,p.key,(SELECT tp.name FROM threads tp WHERE tp.id=t.parent_thread_id) FROM threads t JOIN projects p ON p.id=t.project_id WHERE t.id IN ({})", placeholders(chunk.len()));
        let mut rows = conn.query(&sql, values(chunk)).await?;
        while let Some(row) = rows.next().await? {
            out.names.insert(
                row.text(0)?,
                (
                    cairn_db::lineage::thread_home(row.text(1)?, row.opt_text(3)?),
                    row.text(2)?,
                ),
            );
        }
    }
    Ok(out)
}

/// The shared batch read used by queue ordering, receipts and issue surfaces.
pub async fn read_endorsers(
    dbs: &[Arc<LocalDb>],
    issue_ids: &[String],
) -> Result<HashMap<String, Vec<Endorser>>, String> {
    read_endorsers_with(dbs, issue_ids, || std::future::ready(())).await
}

async fn read_endorsers_with<F, Fut>(
    dbs: &[Arc<LocalDb>],
    issue_ids: &[String],
    between: F,
) -> Result<HashMap<String, Vec<Endorser>>, String>
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    if issue_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut requested = BTreeSet::new();
    let snapshots = loop {
        let mut snapshots = Vec::new();
        for db in dbs {
            let issues = issue_ids.to_vec();
            let keys = requested.clone();
            let between = between.clone();
            snapshots.push(
                db.read(move |conn| {
                    Box::pin(async move { snapshot_conn(conn, &issues, keys, between()).await })
                })
                .await
                .map_err(|e| e.to_string())?,
            );
        }
        let found: BTreeSet<String> = snapshots
            .iter()
            .flat_map(|snapshot| snapshot.stamps.iter().map(|(_, key)| key.clone()))
            .collect();
        if snapshots
            .iter()
            .all(|snapshot| found.iter().all(|key| snapshot.counts.contains_key(key)))
        {
            break snapshots;
        }
        // Another store introduced a principal. Re-read short per-store snapshots
        // with that frontier so every denominator includes every store. Today's
        // single private store completes in the first pass, without discovery reads.
        requested.extend(found);
    };
    let mut stamps = BTreeSet::new();
    let mut denominators: HashMap<String, u64> = HashMap::new();
    let mut names = HashMap::new();
    for snapshot in snapshots {
        stamps.extend(snapshot.stamps);
        for (key, n) in snapshot.counts {
            *denominators.entry(key).or_default() += n;
        }
        names.extend(snapshot.names);
    }
    let mut out: HashMap<String, Vec<Endorser>> = HashMap::new();
    for (issue, key) in stamps {
        let Some(id) = key.strip_prefix("thread:") else {
            continue;
        };
        // A returned active stamp and its local count share one snapshot, so its
        // contribution to the aggregated denominator is necessarily positive.
        let n = denominators[&key];
        let (name, uri) = names
            .get(id)
            .map(|(home, project)| (home.path(), cairn_uri::build_thread_uri(project, home)))
            .unwrap_or_else(|| (id.to_owned(), id.to_owned()));
        out.entry(issue).or_default().push(Endorser {
            thread_id: id.to_owned(),
            thread_name: name,
            thread_uri: uri,
            share: Support::share(n),
        });
    }
    Ok(out)
}

pub async fn read(
    dbs: &[Arc<LocalDb>],
    ids: &[String],
) -> Result<HashMap<String, (Support, Vec<String>)>, String> {
    Ok(read_endorsers(dbs, ids)
        .await?
        .into_iter()
        .map(|(issue, endorsers)| {
            let mut support = Support::default();
            let mut ids = Vec::new();
            for endorser in endorsers {
                support += endorser.share;
                ids.push(endorser.thread_id);
            }
            (issue, (support, ids))
        })
        .collect())
}
pub async fn support_for(dbs: &[Arc<LocalDb>], id: &str) -> Result<Vec<Endorser>, String> {
    Ok(read_endorsers(dbs, &[id.to_owned()])
        .await?
        .remove(id)
        .unwrap_or_default())
}
pub async fn shares_of(dbs: &[Arc<LocalDb>], thread_id: &str) -> Result<Vec<Share>, String> {
    shares_of_with(dbs, thread_id, || std::future::ready(())).await
}

async fn shares_of_with<F, Fut>(
    dbs: &[Arc<LocalDb>],
    thread_id: &str,
    between: F,
) -> Result<Vec<Share>, String>
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let key = format!("thread:{thread_id}");
    let mut denominator = 0;
    let mut out = Vec::new();
    for db in dbs {
        let key = key.clone();
        let between = between.clone();
        let (count, shares) = db
            .read(move |conn| {
                Box::pin(async move {
                    let count = counts_conn(conn, std::slice::from_ref(&key)).await?[&key];
                    between().await;
                    let mut out = Vec::new();
                    let mut rows = conn.query(SHARES_SQL, (key,)).await?;
                    while let Some(row) = rows.next().await? {
                        out.push(Share {
                            issue_id: row.text(0)?,
                            project_key: row.text(1)?,
                            issue_number: row.i64(2)? as i32,
                            title: row.text(3)?,
                            reason: row.text(4)?,
                            since: row.i64(5)?,
                            share: Support::default(),
                        });
                    }
                    Ok((count, out))
                })
            })
            .await
            .map_err(|e| e.to_string())?;
        denominator += count;
        out.extend(shares);
    }
    if denominator > 0 {
        let share = Support::share(denominator);
        for row in &mut out {
            row.share = share.clone();
        }
    }
    out.sort_by(|a, b| a.issue_id.cmp(&b.issue_id));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_arithmetic_and_canonical_serialization() {
        for n in [1, 2, 3, 5, 1000] {
            assert_eq!(
                Support::share(n).0,
                Ratio::new(BigInt::from(1), BigInt::from(n))
            );
        }
        let sum = Support::share(3) + Support::share(5) + Support::share(7);
        assert_eq!(sum, "71/105".parse().unwrap());
        let mut thirty = Support::default();
        for _ in 0..30 {
            thirty += Support::share(1);
        }
        assert_eq!(thirty, "30/1".parse().unwrap());
        assert_eq!(Support::share(1).display_share(), "1");
        assert_eq!(thirty.display_share(), "30");
        assert_eq!(Support::share(3).display_share(), "1/3");
        assert_eq!(
            serde_json::to_string(&Support::share(1)).unwrap(),
            r#""1/1""#
        );
        assert_eq!(serde_json::to_string(&thirty).unwrap(), r#""30/1""#);
        let primes = [
            2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47, 53, 59, 61, 67, 71, 73, 79, 83,
            89, 97, 101, 103, 107, 109, 113, 127, 131, 137, 139, 149, 151, 157, 163, 167, 173,
        ];
        let mut large = Support::default();
        for p in primes {
            large += Support::share(p);
        }
        assert!(large.0.denom() > &BigInt::from(u128::MAX));
        assert!(large.clone() + Support::share(1000) > large);
        let reduced: Support = "2/6".parse().unwrap();
        assert_eq!(serde_json::to_string(&reduced).unwrap(), "\"1/3\"");
        assert_eq!(serde_json::from_str::<Support>("\"2/6\"").unwrap(), reduced);
        assert_eq!(
            std::collections::HashSet::from([reduced, Support::share(3)]).len(),
            1
        );
        assert!("1/0".parse::<Support>().is_err());
        assert!(serde_json::from_str::<Support>("1").is_err());
    }
    #[tokio::test]
    async fn concurrent_changes_keep_stamps_counts_and_lists_in_one_snapshot() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("endorsement_snapshot").await);
        db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
          INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
          INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','one',1,1);
          INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('a','p',1,'A','active',1,1),('b','p',2,'B','active',1,1);
          INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('a','thread:t',1);").await.unwrap();
        let dbs = vec![db.clone()];
        let writer = db.clone();
        let old = read_endorsers_with(&dbs, &["a".into()], move || {
            let writer = writer.clone();
            async move {
                writer
                    .execute(
                        "UPDATE issue_endorsements SET ended_at=2 WHERE issue_id='a'",
                        (),
                    )
                    .await
                    .unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(old["a"][0].share, Support::share(1));
        assert!(support_for(&dbs, "a").await.unwrap().is_empty());
        assert!(shares_of(&dbs, "t").await.unwrap().is_empty());
        db.execute(
            "UPDATE issue_endorsements SET ended_at=NULL WHERE issue_id='a'",
            (),
        )
        .await
        .unwrap();
        let writer = db.clone();
        let old = shares_of_with(&dbs, "t", move || {
            let writer = writer.clone();
            async move {
                writer.execute("INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('b','thread:t',3)", ()).await.unwrap();
            }
        }).await.unwrap();
        assert_eq!(old.len(), 1);
        assert_eq!(old[0].issue_id, "a");
        assert_eq!(old[0].share, Support::share(1));
        let fresh = shares_of(&dbs, "t").await.unwrap();
        assert_eq!(fresh.len(), 2);
        assert!(fresh.iter().all(|row| row.share == Support::share(2)));
        assert_eq!(
            fresh
                .iter()
                .fold(Support::default(), |sum, row| sum + row.share.clone()),
            Support::share(1)
        );

        // A later store discovers a principal whose other endorsement is in an
        // earlier store but outside the requested issue set.
        db.execute("INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('b','thread:two',4)", ()).await.unwrap();
        let remote = Arc::new(cairn_db::storage::migrated_test_db("endorsement_remote").await);
        remote.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w2','W',1,1);
          INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p2','w2','P2','p2','/tmp/p2',1,1);
          INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('two','p2','two',1,1);
          INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('remote','p2',1,'Remote','active',1,1);
          INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('remote','thread:two',4);").await.unwrap();
        let stores = vec![db, remote];
        let found = read_endorsers(&stores, &["a".into(), "remote".into()])
            .await
            .unwrap();
        assert_eq!(found["remote"][0].share, Support::share(2));
        let shares = shares_of(&stores, "two").await.unwrap();
        assert_eq!(shares.len(), 2);
        assert!(shares.iter().all(|row| row.share == Support::share(2)));
    }

    #[tokio::test]
    async fn migrated_reads_dilute_restore_and_seek() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("endorsement_support").await);
        db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
          INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
          INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','first',1,1);
          INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('a','p',1,'A','active',1,1),('b','p',2,'B','active',1,1),('c','p',3,'C','active',1,1);
          INSERT INTO issue_endorsements(issue_id,principal_key,reason,since) VALUES('a','thread:t','because',1),('b','thread:t','',2);").await.unwrap();
        let dbs = vec![db.clone()];
        assert_eq!(
            support_for(&dbs, "a").await.unwrap()[0].share,
            Support::share(2)
        );
        db.execute(
            "INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('c','thread:t',3)",
            (),
        )
        .await
        .unwrap();
        assert!(shares_of(&dbs, "t")
            .await
            .unwrap()
            .iter()
            .all(|s| s.share == Support::share(3)));
        assert_eq!(
            read(&dbs, &["a".into()]).await.unwrap()["a"].0,
            Support::share(3)
        );
        db.execute(
            "UPDATE issue_endorsements SET ended_at=4 WHERE issue_id='c'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            support_for(&dbs, "b").await.unwrap()[0].share,
            Support::share(2)
        );
        db.execute("UPDATE threads SET name='renamed' WHERE id='t'", ())
            .await
            .unwrap();
        assert_eq!(
            support_for(&dbs, "a").await.unwrap()[0].thread_uri,
            cairn_uri::build_thread_uri("p", &cairn_uri::ThreadHome::top("renamed"))
        );
        let cases=[
          (issue_sql(1),vec![Value::Text("a".into())],"sqlite_autoindex_issue_endorsements_1"),
          (denominator_sql(1),vec![Value::Text("thread:t".into())],"idx_issue_endorsements_principal_active"),
          ("UPDATE issue_endorsements SET ended_at=5,ended_by='done' WHERE issue_id=?1 AND ended_at IS NULL".into(),vec![Value::Text("a".into())],"sqlite_autoindex_issue_endorsements_1"),
          (SHARES_SQL.into(),vec![Value::Text("thread:t".into())],"idx_issue_endorsements_principal_active")
        ];
        for (sql, binds, index) in cases {
            let plan = cairn_db::storage::query_plan(&db, &sql, binds).await;
            println!("{sql}\n{plan}");
            assert!(plan.contains(index), "{plan}");
            assert!(plan.contains("SEARCH"), "{plan}");
            assert!(!cairn_core_base::storage::plan_has_sort(&plan), "{plan}");
        }
        assert!(read(&[], &[]).await.unwrap().is_empty());
        assert!(shares_of(&[], "t").await.unwrap().is_empty());
    }
}
