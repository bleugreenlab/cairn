use std::collections::{HashMap, HashSet};

use serde::Serialize;

use super::read::{answerer_label, decode, select_sql};
use super::structure::{Governs, GovernsKind};
use super::{tenet_uri, TenetRow, TenetStatus, Verdict};
use cairn_core_base::storage::{LocalDb, RowExt};

const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetRef {
    pub number: i64,
    pub uri: String,
    pub statement: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AncestorRef {
    pub number: i64,
    pub uri: String,
    pub statement: String,
    pub is_root: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubtreeReview {
    pub at: i64,
    pub cause_number: i64,
    pub cause_uri: String,
    pub cause_statement: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BoundaryLink {
    pub number: i64,
    pub uri: String,
    pub statement: String,
    pub status: TenetStatus,
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CascadeImpact {
    pub affected_children_count: usize,
    pub affected_children: Vec<i64>,
    pub folds: Vec<i64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Placement {
    Root,
    Filed,
    #[default]
    Unfiled,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetPlace {
    pub is_root: bool,
    pub placement: Placement,
    pub parent_number: Option<i64>,
    pub parent_uri: Option<String>,
    pub parent_statement: Option<String>,
    pub ancestors: Vec<AncestorRef>,
    pub descendant_count: usize,
    pub contradicted_count: usize,
    pub review_needed_count: usize,
    pub needs_subtree_review: Option<SubtreeReview>,
    pub governs: Vec<Governs>,
    pub boundary_with: Vec<BoundaryLink>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetTreeFields {
    #[serde(flatten)]
    pub place: TenetPlace,
    pub children: Vec<TenetRef>,
    pub cascade_impact: Option<CascadeImpact>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeParent {
    Root,
    Unfiled,
    Tenet(i64),
}

impl TreeParent {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim() {
            "root" => Ok(TreeParent::Root),
            "unfiled" => Ok(TreeParent::Unfiled),
            other => other
                .trim_start_matches('#')
                .parse::<i64>()
                .ok()
                .filter(|number| *number > 0)
                .map(TreeParent::Tenet)
                .ok_or_else(|| {
                    format!("parent must be a tenet number, root, or unfiled, not `{other}`")
                }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetNode {
    pub id: String,
    pub number: i64,
    pub uri: String,
    pub project_key: String,
    pub statement: String,
    pub status: TenetStatus,
    pub verdict: Option<Verdict>,
    pub answerer_label: Option<String>,
    pub answered_at: Option<i64>,
    pub proposing_thread: String,
    pub proposing_thread_name: Option<String>,
    pub supersedes: Vec<i64>,
    pub predecessor_count: usize,
    pub child_count: usize,
    #[serde(flatten)]
    pub place: TenetPlace,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetTree {
    pub nodes: Vec<TenetNode>,
    pub total: usize,
    pub root_count: usize,
    pub unfiled_count: usize,
    pub unfiled_contradicted_count: usize,
    pub unfiled_review_needed_count: usize,
}

struct Node {
    number: i64,
    status: TenetStatus,
    statement: String,
    parent: Option<String>,
    is_root: bool,
    review_at: Option<i64>,
    review_cause: Option<String>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Rollup {
    descendants: usize,
    contradicted: usize,
    review: usize,
}

pub(crate) struct Forest {
    key: String,
    nodes: HashMap<String, Node>,
    by_number: HashMap<i64, String>,
    children: HashMap<String, Vec<String>>,
    contradicted: HashSet<String>,
    governs: HashMap<String, Vec<Governs>>,
    boundaries: HashMap<String, Vec<(String, Option<String>)>>,
    rollups: HashMap<String, Rollup>,
}

impl Forest {
    pub(crate) async fn load(db: &LocalDb, project_id: &str, key: &str) -> Result<Self, String> {
        let pid = project_id.to_string();
        let rows = db
            .query_all(
                "SELECT id, number, status, statement, parent_tenet_id, is_root,
                        needs_subtree_review_at, subtree_review_cause_tenet_id
                   FROM tenets WHERE project_id = ?1",
                (pid.clone(),),
                |row| {
                    let status = row.text(2)?;
                    Ok((
                        row.text(0)?,
                        Node {
                            number: row.i64(1)?,
                            status: TenetStatus::parse(&status).ok_or_else(|| {
                                cairn_core_base::storage::DbError::Row(format!(
                                    "tenets.status: unknown {status}"
                                ))
                            })?,
                            statement: row.text(3)?,
                            parent: row.opt_text(4)?,
                            is_root: row.i64(5)? != 0,
                            review_at: row.opt_i64(6)?,
                            review_cause: row.opt_text(7)?,
                        },
                    ))
                },
            )
            .await
            .map_err(|error| format!("Failed to read the tenet tree: {error}"))?;
        let contradicted: HashSet<String> = db
            .query_all(
                "SELECT DISTINCT tenet_id FROM tenet_evidence
                  WHERE project_id = ?1 AND sign = 'contradicts' AND dismissed_at IS NULL",
                (pid.clone(),),
                |row| row.text(0),
            )
            .await
            .map_err(|error| format!("Failed to read tenet contradictions: {error}"))?
            .into_iter()
            .collect();
        let mut governs: HashMap<String, Vec<Governs>> = HashMap::new();
        for (tenet, kind, target) in db
            .query_all(
                "SELECT tenet_id, kind, target FROM tenet_governs
                  WHERE project_id = ?1 ORDER BY tenet_id, position",
                (pid.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .map_err(|error| format!("Failed to read what tenets govern: {error}"))?
        {
            if let Some(kind) = GovernsKind::parse(&kind) {
                governs
                    .entry(tenet)
                    .or_default()
                    .push(Governs { kind, target });
            }
        }
        let mut boundaries: HashMap<String, Vec<(String, Option<String>)>> = HashMap::new();
        for (a, b, note) in db
            .query_all(
                "SELECT tenet_a_id, tenet_b_id, note FROM tenet_boundaries WHERE project_id = ?1",
                (pid,),
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
            .await
            .map_err(|error| format!("Failed to read tenet boundaries: {error}"))?
        {
            boundaries
                .entry(a.clone())
                .or_default()
                .push((b.clone(), note.clone()));
            boundaries.entry(b).or_default().push((a, note));
        }
        Ok(Self::build(
            key.to_string(),
            rows.into_iter().collect(),
            contradicted,
            governs,
            boundaries,
        ))
    }

    fn build(
        key: String,
        nodes: HashMap<String, Node>,
        contradicted: HashSet<String>,
        governs: HashMap<String, Vec<Governs>>,
        boundaries: HashMap<String, Vec<(String, Option<String>)>>,
    ) -> Self {
        let by_number = nodes
            .iter()
            .map(|(id, node)| (node.number, id.clone()))
            .collect();
        let mut forest = Forest {
            key,
            nodes,
            by_number,
            children: HashMap::new(),
            contradicted,
            governs,
            boundaries,
            rollups: HashMap::new(),
        };
        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        for (id, node) in &forest.nodes {
            if node.status != TenetStatus::Approved || node.is_root {
                continue;
            }
            if let Some(parent) = forest.effective_parent(id) {
                children.entry(parent).or_default().push(id.clone());
            }
        }
        for list in children.values_mut() {
            list.sort_by_key(|id| forest.nodes[id].number);
        }
        forest.children = children;
        let mut rollups = HashMap::new();
        let ids: Vec<String> = forest.nodes.keys().cloned().collect();
        for id in ids {
            let mut visiting = HashSet::new();
            forest.rollup(&id, &mut rollups, &mut visiting);
        }
        forest.rollups = rollups;
        forest
    }

    fn rollup(
        &self,
        id: &str,
        memo: &mut HashMap<String, Rollup>,
        visiting: &mut HashSet<String>,
    ) -> Rollup {
        if let Some(known) = memo.get(id) {
            return *known;
        }
        let Some(node) = self.nodes.get(id) else {
            return Rollup::default();
        };
        if node.status != TenetStatus::Approved || !visiting.insert(id.to_string()) {
            return Rollup::default();
        }
        let mut total = Rollup::default();
        for child in self.children.get(id).into_iter().flatten() {
            let below = self.rollup(child, memo, visiting);
            total.descendants += 1 + below.descendants;
            total.contradicted += below.contradicted;
            total.review += below.review;
        }
        if self.contradicted.contains(id) {
            total.contradicted += 1;
        }
        if node.review_at.is_some() {
            total.review += 1;
        }
        memo.insert(id.to_string(), total);
        total
    }

    fn effective_parent(&self, id: &str) -> Option<String> {
        let node = self.nodes.get(id)?;
        let parent = node.parent.as_ref()?;
        let parent_node = self.nodes.get(parent)?;
        if node.status == TenetStatus::Approved && parent_node.status != TenetStatus::Approved {
            return None;
        }
        Some(parent.clone())
    }

    fn uri(&self, number: i64) -> String {
        tenet_uri(&self.key, number)
    }

    fn reference(&self, id: &str) -> Option<TenetRef> {
        let node = self.nodes.get(id)?;
        Some(TenetRef {
            number: node.number,
            uri: self.uri(node.number),
            statement: node.statement.clone(),
        })
    }

    pub(crate) fn id_of(&self, number: i64) -> Option<&str> {
        self.by_number.get(&number).map(String::as_str)
    }

    pub(crate) fn place(&self, id: &str) -> TenetPlace {
        let Some(node) = self.nodes.get(id) else {
            return TenetPlace::default();
        };
        let parent = self.effective_parent(id);
        let parent_node = parent.as_ref().and_then(|parent| self.nodes.get(parent));
        let mut ancestors = Vec::new();
        let mut seen = HashSet::from([id.to_string()]);
        let mut current = parent.clone();
        while let Some(ancestor) = current {
            if ancestors.len() >= MAX_DEPTH || !seen.insert(ancestor.clone()) {
                break;
            }
            let Some(found) = self.nodes.get(&ancestor) else {
                break;
            };
            ancestors.push(AncestorRef {
                number: found.number,
                uri: self.uri(found.number),
                statement: found.statement.clone(),
                is_root: found.is_root,
            });
            current = self.effective_parent(&ancestor);
        }
        ancestors.reverse();
        let rollup = self.rollups.get(id).copied().unwrap_or_default();
        let needs_subtree_review = node.review_at.and_then(|at| {
            let cause = self.nodes.get(node.review_cause.as_ref()?)?;
            Some(SubtreeReview {
                at,
                cause_number: cause.number,
                cause_uri: self.uri(cause.number),
                cause_statement: cause.statement.clone(),
            })
        });
        let mut boundary_with: Vec<BoundaryLink> = self
            .boundaries
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|(other, note)| {
                let found = self.nodes.get(other)?;
                Some(BoundaryLink {
                    number: found.number,
                    uri: self.uri(found.number),
                    statement: found.statement.clone(),
                    status: found.status,
                    note: note.clone(),
                })
            })
            .collect();
        boundary_with.sort_by_key(|link| link.number);
        TenetPlace {
            is_root: node.is_root,
            placement: if node.is_root {
                Placement::Root
            } else if parent.is_some() {
                Placement::Filed
            } else {
                Placement::Unfiled
            },
            parent_number: parent_node.map(|parent| parent.number),
            parent_uri: parent_node.map(|parent| self.uri(parent.number)),
            parent_statement: parent_node.map(|parent| parent.statement.clone()),
            ancestors,
            descendant_count: rollup.descendants,
            contradicted_count: rollup.contradicted,
            review_needed_count: rollup.review,
            needs_subtree_review,
            governs: self.governs.get(id).cloned().unwrap_or_default(),
            boundary_with,
        }
    }

    pub(crate) fn children(&self, id: &str) -> Vec<TenetRef> {
        self.children
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|child| self.reference(child))
            .collect()
    }

    fn child_numbers(&self, id: &str, except: &str) -> Vec<i64> {
        self.children
            .get(id)
            .into_iter()
            .flatten()
            .filter(|child| child.as_str() != except)
            .map(|child| self.nodes[child].number)
            .collect()
    }

    pub(crate) fn cascade_impact(
        &self,
        row: &TenetRow,
        rewording: Option<&super::TenetRevision>,
    ) -> Option<CascadeImpact> {
        let affected: Vec<i64> = match row.status {
            TenetStatus::Proposed => {
                let mut affected: Vec<i64> = row
                    .supersedes
                    .iter()
                    .filter_map(|number| self.id_of(*number))
                    .flat_map(|superseded| self.child_numbers(superseded, &row.id))
                    .collect();
                affected.sort_unstable();
                affected.dedup();
                affected
            }
            TenetStatus::Approved => {
                let proposed = rewording?;
                if proposed.proposed_retire || proposed.statement != row.statement {
                    self.child_numbers(&row.id, "")
                } else {
                    Vec::new()
                }
            }
            _ => return None,
        };
        Some(CascadeImpact {
            affected_children_count: affected.len(),
            affected_children: affected,
            folds: if row.status == TenetStatus::Proposed {
                row.supersedes.clone()
            } else {
                Vec::new()
            },
        })
    }

    pub(crate) fn fields(
        &self,
        row: &TenetRow,
        rewording: Option<&super::TenetRevision>,
    ) -> TenetTreeFields {
        TenetTreeFields {
            place: self.place(&row.id),
            children: self.children(&row.id),
            cascade_impact: self.cascade_impact(row, rewording),
        }
    }

    pub(crate) fn matches(&self, id: &str, parent: TreeParent) -> bool {
        let Some(node) = self.nodes.get(id) else {
            return false;
        };
        if node.status != TenetStatus::Approved {
            return false;
        }
        match parent {
            TreeParent::Root => node.is_root,
            TreeParent::Unfiled => !node.is_root && self.effective_parent(id).is_none(),
            TreeParent::Tenet(number) => {
                !node.is_root
                    && self
                        .effective_parent(id)
                        .is_some_and(|parent| self.nodes[&parent].number == number)
            }
        }
    }

    pub(crate) fn governs_matches(&self, id: &str, query: &str) -> bool {
        self.nodes
            .get(id)
            .is_some_and(|node| node.status == TenetStatus::Approved)
            && self
                .governs
                .get(id)
                .is_some_and(|entries| super::structure::governs_matches(entries, query))
    }

    pub(crate) fn needs_review(&self, id: &str) -> bool {
        self.nodes
            .get(id)
            .is_some_and(|node| node.status == TenetStatus::Approved && node.review_at.is_some())
    }

    fn select(&self, parent: TreeParent) -> Vec<String> {
        let mut ids: Vec<String> = self
            .nodes
            .keys()
            .filter(|id| self.matches(id, parent))
            .cloned()
            .collect();
        match parent {
            TreeParent::Unfiled => ids.sort_by_key(|id| std::cmp::Reverse(self.nodes[id].number)),
            _ => ids.sort_by_key(|id| self.nodes[id].number),
        }
        ids
    }
}

pub async fn tree(
    db: &LocalDb,
    project_id: &str,
    parent: TreeParent,
    offset: usize,
    limit: Option<usize>,
) -> Result<TenetTree, String> {
    let key = db
        .query_opt(
            "SELECT key FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("Failed to load project: {error}"))?
        .ok_or_else(|| format!("project not found: {project_id}"))?;
    let forest = Forest::load(db, project_id, &key).await?;
    if let TreeParent::Tenet(number) = parent {
        if forest.id_of(number).is_none() {
            return Err(format!("no tenet #{number} in this project"));
        }
    }
    let roots = forest.select(TreeParent::Root);
    let unfiled = forest.select(TreeParent::Unfiled);
    let unfiled_rollup = unfiled.iter().fold(Rollup::default(), |sum, id| {
        let rollup = forest.rollups.get(id).copied().unwrap_or_default();
        Rollup {
            descendants: 0,
            contradicted: sum.contradicted + rollup.contradicted,
            review: sum.review + rollup.review,
        }
    });
    let mut selected = forest.select(parent);
    let total = selected.len();
    selected.drain(..offset.min(total));
    if let Some(limit) = limit {
        selected.truncate(limit);
    }
    let nodes = nodes(db, project_id, &forest, selected).await?;
    Ok(TenetTree {
        nodes,
        total,
        root_count: roots.len(),
        unfiled_count: unfiled.len(),
        unfiled_contradicted_count: unfiled_rollup.contradicted,
        unfiled_review_needed_count: unfiled_rollup.review,
    })
}

async fn nodes(
    db: &LocalDb,
    project_id: &str,
    forest: &Forest,
    ids: Vec<String>,
) -> Result<Vec<TenetNode>, String> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut rows: HashMap<String, TenetRow> = HashMap::new();
    for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let binds: Vec<cairn_db::turso::Value> = chunk
            .iter()
            .cloned()
            .map(cairn_db::turso::Value::Text)
            .collect();
        let sql = select_sql(&format!(
            "t.id IN ({})",
            cairn_db::sql::placeholders(chunk.len())
        ));
        for row in db
            .query_all(sql, binds, decode)
            .await
            .map_err(|error| format!("Failed to read tenets: {error}"))?
        {
            rows.insert(row.id.clone(), row);
        }
    }
    let threads: HashMap<String, String> = db
        .query_all(
            "SELECT id, name FROM threads WHERE project_id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("Failed to read threads: {error}"))?
        .into_iter()
        .collect();
    let mut supersedes: HashMap<String, Vec<i64>> = HashMap::new();
    for (tenet, number) in db
        .query_all(
            "SELECT tenet_id, superseded_number FROM tenet_supersessions
              WHERE project_id = ?1 ORDER BY superseded_number",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map_err(|error| format!("Failed to read tenet supersessions: {error}"))?
    {
        supersedes.entry(tenet).or_default().push(number);
    }
    Ok(ids
        .into_iter()
        .filter_map(|id| {
            let row = rows.remove(&id)?;
            let name = threads.get(&row.proposing_thread_id).cloned();
            let supersedes = supersedes.remove(&id).unwrap_or_default();
            Some(TenetNode {
                uri: forest.uri(row.number),
                project_key: forest.key.clone(),
                proposing_thread: match &name {
                    Some(name) => format!("{}/{name}", forest.key),
                    None => row.proposing_thread_id.clone(),
                },
                proposing_thread_name: name,
                answerer_label: answerer_label(row.answer_source, row.answered_by.as_ref()),
                predecessor_count: supersedes.len(),
                supersedes,
                child_count: forest.children.get(&id).map_or(0, Vec::len),
                place: forest.place(&id),
                id,
                number: row.number,
                statement: row.statement,
                status: row.status,
                verdict: row.verdict,
                answered_at: row.answered_at,
            })
        })
        .collect())
}
