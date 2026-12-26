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
pub struct Support(pub Ratio<BigInt>);
impl Support {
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
    // WHY: Turso sorts GROUP BY even with the covering index; per-principal counts avoid that sort.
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

pub async fn read_endorsers(
    dbs: &[Arc<LocalDb>],
    issue_ids: &[String],
) -> Result<HashMap<String, Vec<Endorser>>, String> {
    read_endorsers_with(dbs, issue_ids, || std::future::ready(())).await
}

#[doc(hidden)]
pub async fn read_endorsers_with<F, Fut>(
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

#[doc(hidden)]
pub async fn shares_of_with<F, Fut>(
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
