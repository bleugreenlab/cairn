use std::collections::{HashMap, HashSet};

// WHY: The schema neither prevents parent cycles nor bounds chain depth.
const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, Default)]
pub(crate) struct JobPlacement {
    pub issue_id: Option<String>,
    pub thread_id: Option<String>,
    pub parent_job_id: Option<String>,
    pub is_workflow: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct IssueEdge {
    pub project_id: String,
    pub number: i64,
    pub title: String,
    pub parent_issue_id: Option<String>,
    pub parent_thread_id: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ThreadInfo {
    pub project_id: String,
    pub home: cairn_uri::ThreadHome,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ParentGraph {
    pub jobs: HashMap<String, JobPlacement>,
    pub issues: HashMap<String, IssueEdge>,
    pub threads: HashMap<String, ThreadInfo>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum OtherKind {
    Workflow,
    Unplaced,
    NoJob,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Root {
    Thread(String),
    Unparented,
    Other(OtherKind),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Attribution {
    pub root: Root,
    pub issue_path: Vec<String>,
}

impl Attribution {
    fn other(kind: OtherKind) -> Self {
        Self {
            root: Root::Other(kind),
            issue_path: Vec::new(),
        }
    }
}

pub(crate) fn attribute(job: Option<&str>, graph: &ParentGraph) -> Attribution {
    let Some(mut job_id) = job else {
        return Attribution::other(OtherKind::NoJob);
    };
    let mut seen: HashSet<&str> = HashSet::new();
    let mut workflow = false;
    while seen.len() < MAX_DEPTH && seen.insert(job_id) {
        let Some(placement) = graph.jobs.get(job_id) else {
            break;
        };
        workflow |= placement.is_workflow;
        if let Some(issue) = placement.issue_id.as_deref() {
            if let Some(attribution) = walk_issue(issue, graph) {
                return attribution;
            }
            break;
        }
        if let Some(thread) = &placement.thread_id {
            return Attribution {
                root: Root::Thread(thread.clone()),
                issue_path: Vec::new(),
            };
        }
        match placement.parent_job_id.as_deref() {
            Some(parent) => job_id = parent,
            None => break,
        }
    }
    Attribution::other(if workflow {
        OtherKind::Workflow
    } else {
        OtherKind::Unplaced
    })
}

fn walk_issue(start: &str, graph: &ParentGraph) -> Option<Attribution> {
    let mut path: Vec<String> = Vec::new();
    let mut current = start;
    loop {
        if let Some(at) = path.iter().position(|seen| seen == current) {
            path.truncate(at + 1);
            return Some(unparented(path));
        }
        let Some(issue) = graph.issues.get(current) else {
            return (!path.is_empty()).then(|| unparented(path));
        };
        path.push(current.to_string());
        if path.len() >= MAX_DEPTH {
            return Some(unparented(path));
        }
        if let Some(parent) = issue.parent_issue_id.as_deref() {
            current = parent;
            continue;
        }
        path.reverse();
        return Some(match &issue.parent_thread_id {
            Some(thread) => Attribution {
                root: Root::Thread(thread.clone()),
                issue_path: path,
            },
            None => Attribution {
                root: Root::Unparented,
                issue_path: path,
            },
        });
    }
}

fn unparented(mut bottom_up: Vec<String>) -> Attribution {
    bottom_up.reverse();
    Attribution {
        root: Root::Unparented,
        issue_path: bottom_up,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(issue: Option<&str>, thread: Option<&str>, parent: Option<&str>) -> JobPlacement {
        JobPlacement {
            issue_id: issue.map(str::to_string),
            thread_id: thread.map(str::to_string),
            parent_job_id: parent.map(str::to_string),
            is_workflow: false,
        }
    }

    fn issue(number: i64, parent_issue: Option<&str>, parent_thread: Option<&str>) -> IssueEdge {
        IssueEdge {
            project_id: "p".into(),
            number,
            title: format!("issue {number}"),
            parent_issue_id: parent_issue.map(str::to_string),
            parent_thread_id: parent_thread.map(str::to_string),
        }
    }

    fn graph() -> ParentGraph {
        let mut g = ParentGraph::default();
        g.threads.insert(
            "t-models".into(),
            ThreadInfo {
                project_id: "p".into(),
                home: cairn_uri::ThreadHome::top("models"),
            },
        );
        g.issues
            .insert("i1".into(), issue(1, None, Some("t-models")));
        g.issues.insert("i2".into(), issue(2, Some("i1"), None));
        g.issues.insert("u1".into(), issue(3, None, None));
        g.jobs
            .insert("thread-session".into(), job(None, Some("t-models"), None));
        g.jobs.insert(
            "thread-task".into(),
            job(None, Some("t-models"), Some("thread-session")),
        );
        g.jobs
            .insert("child-builder".into(), job(Some("i1"), None, None));
        g.jobs
            .insert("grandchild-builder".into(), job(Some("i2"), None, None));
        g.jobs.insert(
            "task-copied".into(),
            job(Some("i1"), None, Some("child-builder")),
        );
        g.jobs
            .insert("task-stale".into(), job(None, None, Some("child-builder")));
        g.jobs
            .insert("unparented-builder".into(), job(Some("u1"), None, None));
        g.jobs.insert("one-shot".into(), job(None, None, None));
        g.jobs.insert(
            "workflow".into(),
            JobPlacement {
                is_workflow: true,
                ..job(None, None, None)
            },
        );
        g.jobs
            .insert("workflow-call".into(), job(None, None, Some("workflow")));
        g
    }

    fn thread(name: &str, path: &[&str]) -> Attribution {
        Attribution {
            root: Root::Thread(name.into()),
            issue_path: path.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn a_sub_agent_task_belongs_to_its_spawners_issue() {
        let g = graph();
        assert_eq!(
            attribute(Some("task-copied"), &g),
            thread("t-models", &["i1"])
        );
    }

    #[test]
    fn a_run_with_no_issue_is_other_by_kind() {
        let g = graph();
        assert_eq!(
            attribute(Some("workflow-call"), &g),
            Attribution::other(OtherKind::Workflow)
        );
        assert_eq!(
            attribute(Some("missing"), &g),
            Attribution::other(OtherKind::Unplaced)
        );
    }

    #[test]
    fn an_issue_parent_cycle_is_unparented_at_the_first_repeat() {
        let mut g = graph();
        g.issues.insert("a".into(), issue(10, Some("b"), None));
        g.issues.insert("b".into(), issue(11, Some("a"), None));
        g.issues.insert("leaf".into(), issue(12, Some("a"), None));
        g.jobs
            .insert("cyclic".into(), job(Some("leaf"), None, None));
        assert_eq!(
            attribute(Some("cyclic"), &g),
            Attribution {
                root: Root::Unparented,
                issue_path: vec!["a".into(), "leaf".into()],
            }
        );
        g.jobs.insert("j1".into(), job(None, None, Some("j2")));
        g.jobs.insert("j2".into(), job(None, None, Some("j1")));
        assert_eq!(
            attribute(Some("j1"), &g),
            Attribution::other(OtherKind::Unplaced)
        );
    }
}
