use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::paths::{dev_instance_slug, DEV_INSTANCE_HOME_PREFIX};
use serde::{Deserialize, Serialize};

pub const CREATOR_RECORD: &str = "creator.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LaunchActor {
    Operator,
    #[serde(rename_all = "camelCase")]
    Job {
        job_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node: Option<String>,
    },
}

impl PartialEq for LaunchActor {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Operator, Self::Operator) => true,
            (Self::Job { job_id: left, .. }, Self::Job { job_id: right, .. }) => left == right,
            _ => false,
        }
    }
}

impl Eq for LaunchActor {}

impl LaunchActor {
    pub fn describe(&self) -> String {
        match self {
            Self::Operator => "the operator".to_string(),
            Self::Job {
                node: Some(node), ..
            } => format!("job {node}"),
            Self::Job { job_id, node: None } => format!("job {job_id}"),
        }
    }
}

pub fn instance_home(home_root: &Path, selector: &str) -> Option<PathBuf> {
    dev_instance_slug(selector)
        .map(|key| home_root.join(format!("{DEV_INSTANCE_HOME_PREFIX}{key}")))
}

#[derive(Debug)]
enum Creator {
    Recorded(LaunchActor),
    Unrecorded,
    Unreadable(String),
}

fn read_creator(home: &Path) -> Creator {
    match std::fs::read(home.join(CREATOR_RECORD)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Creator::Unrecorded,
        Err(error) => Creator::Unreadable(error.to_string()),
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Creator::Recorded)
            .unwrap_or_else(|error| Creator::Unreadable(error.to_string())),
    }
}

fn creator_record(actor: &LaunchActor) -> Vec<u8> {
    let mut record = serde_json::to_value(actor).unwrap_or_default();
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    record["createdAtUnixMs"] = serde_json::Value::from(created);
    let mut bytes = serde_json::to_vec_pretty(&record).unwrap_or_default();
    bytes.push(b'\n');
    bytes
}

fn create_with_record(home_root: &Path, home: &Path, actor: &LaunchActor) -> std::io::Result<bool> {
    let name = home
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    // WHY: The dot keeps staging names outside the dev-instance slug grammar.
    let staging = home_root.join(format!("{name}.claiming-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir(&staging)?;
    let published =
        std::fs::write(staging.join(CREATOR_RECORD), creator_record(actor)).and_then(|()| {
            match crate::cow::rename_noreplace_or_checked(&staging, home) {
                Ok(()) => Ok(true),
                Err(_) if home.symlink_metadata().is_ok() => Ok(false),
                Err(error) => Err(error),
            }
        });
    if !matches!(published, Ok(true)) {
        let _ = std::fs::remove_dir_all(&staging);
    }
    published
}

fn admit(
    home: &Path,
    selector: &str,
    commit_id: &str,
    actor: &LaunchActor,
    creator: Creator,
) -> Result<(), String> {
    if *actor == LaunchActor::Operator {
        return Ok(());
    }
    let created = match &creator {
        Creator::Recorded(creator) if creator == actor => return Ok(()),
        Creator::Recorded(creator) => format!("was created by {}", creator.describe()),
        Creator::Unrecorded => {
            "has no creator record, so it predates them and is the operator's".to_string()
        }
        Creator::Unreadable(why) => {
            format!(
                "has a creator record that cannot be read ({why}), so it is treated as the operator's"
            )
        }
    };
    let own_branch = "To run your own work, launch your own branch: `bun dev:instance --branch <your branch>`, or `bun dev:instance` from your own checkout.";
    let remedy = if selector == commit_id {
        own_branch.to_string()
    } else {
        format!(
            "To run this code in a home of your own, launch its commit instead: `bun dev:instance --branch {commit_id}` (a separate home, database and ports, built cold). {own_branch}"
        )
    };
    Err(format!(
        "Refused: the dev-instance home {} for '{selector}' {created}, and this launch was made by {}. An agent's launch never stops, reseeds, replaces or migrates a home another actor created, in any seed mode. Nothing was changed: no runner was stopped, no lease was taken, and nothing in that home was touched. {remedy}",
        home.display(),
        actor.describe(),
    ))
}

pub fn claim_instance_home(
    home_root: &Path,
    selector: &str,
    commit_id: &str,
    actor: &LaunchActor,
) -> Result<PathBuf, String> {
    let home = instance_home(home_root, selector).ok_or_else(|| {
        format!("Refused: selector '{selector}' names no instance key. Nothing was changed.")
    })?;
    for _ in 0..2 {
        match std::fs::symlink_metadata(&home) {
            Ok(metadata) if metadata.is_dir() => {
                admit(&home, selector, commit_id, actor, read_creator(&home))?;
                return Ok(home);
            }
            Ok(_) => {
                return Err(format!(
                    "Refused: the dev-instance home {} is not a directory. Nothing was changed.",
                    home.display()
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "Refused: could not read the dev-instance home {} ({error}). Nothing was changed.",
                    home.display()
                ));
            }
        }
        match create_with_record(home_root, &home, actor) {
            Ok(true) => return Ok(home),
            Ok(false) => continue,
            Err(error) => {
                return Err(format!(
                    "Refused: could not create the dev-instance home {} ({error}). Nothing was changed.",
                    home.display()
                ));
            }
        }
    }
    Err(format!(
        "Refused: the dev-instance home {} kept changing while this launch tried to claim it. Nothing was changed.",
        home.display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

    fn job(id: &str) -> LaunchActor {
        LaunchActor::Job {
            job_id: id.into(),
            node: Some(format!("cairn://p/cairn/1/1/{id}")),
        }
    }

    fn snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut files = BTreeMap::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(&directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    files.insert(path.clone(), Vec::new());
                    pending.push(path);
                } else {
                    files.insert(path.clone(), std::fs::read(&path).unwrap());
                }
            }
        }
        files
    }

    fn home_root_with_main(creator: Option<&LaunchActor>) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join(".cairn-dev-main");
        match creator {
            Some(actor) => {
                claim_instance_home(root.path(), "main", COMMIT, actor).unwrap();
            }
            None => std::fs::create_dir(&home).unwrap(),
        }
        std::fs::write(home.join("cairn.db"), b"the operator's data").unwrap();
        std::fs::write(home.join("cairn.db-wal"), b"wal").unwrap();
        std::fs::write(
            root.path().join(".cairn-dev-instances.json"),
            b"{\n  \"main\": 1\n}\n",
        )
        .unwrap();
        root
    }

    #[test]
    fn an_operator_home_is_refused_to_an_agent_and_left_as_it_was() {
        let root = home_root_with_main(Some(&LaunchActor::Operator));
        let before = snapshot(root.path());
        claim_instance_home(root.path(), "main", COMMIT, &job("job-a")).unwrap_err();
        assert_eq!(snapshot(root.path()), before);
    }

    #[test]
    fn a_job_can_relaunch_but_cannot_take_another_jobs_home() {
        let root = tempfile::tempdir().unwrap();
        let owner = job("job-a");
        claim_instance_home(root.path(), "feature", COMMIT, &owner).unwrap();
        let before = snapshot(root.path());
        let same_job = LaunchActor::Job {
            job_id: "job-a".into(),
            node: None,
        };
        claim_instance_home(root.path(), "feature", COMMIT, &same_job).unwrap();
        claim_instance_home(root.path(), "feature", COMMIT, &job("job-b")).unwrap_err();
        claim_instance_home(root.path(), "feature", COMMIT, &LaunchActor::Operator).unwrap();
        assert_eq!(snapshot(root.path()), before);
    }

    #[test]
    fn a_home_without_a_record_is_the_operators() {
        let root = home_root_with_main(None);
        let before = snapshot(root.path());
        claim_instance_home(root.path(), "main", COMMIT, &job("job-a")).unwrap_err();
        claim_instance_home(root.path(), "main", COMMIT, &LaunchActor::Operator).unwrap();
        assert_eq!(snapshot(root.path()), before);
    }

    #[test]
    fn an_unreadable_record_is_read_as_the_operators() {
        let root = home_root_with_main(None);
        let home = root.path().join(".cairn-dev-main");
        std::fs::write(home.join(CREATOR_RECORD), b"{\"kind\":\"job\"").unwrap();
        claim_instance_home(root.path(), "main", COMMIT, &job("job-a")).unwrap_err();
        assert!(claim_instance_home(root.path(), "main", COMMIT, &LaunchActor::Operator).is_ok());
    }
    #[test]
    fn a_new_home_is_published_with_its_record_and_leaves_no_staging_behind() {
        let root = tempfile::tempdir().unwrap();
        let home =
            claim_instance_home(root.path(), "Feature/Thing", COMMIT, &job("job-a")).unwrap();
        assert_eq!(home, root.path().join(".cairn-dev-feature-thing"));
        let entries: Vec<_> = std::fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, [".cairn-dev-feature-thing"]);
        let inside: Vec<_> = std::fs::read_dir(&home)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(inside, [CREATOR_RECORD]);
        let record: serde_json::Value =
            serde_json::from_slice(&std::fs::read(home.join(CREATOR_RECORD)).unwrap()).unwrap();
        assert_eq!(record["kind"], "job");
        assert_eq!(record["jobId"], "job-a");
        assert!(record["createdAtUnixMs"].as_u64().is_some());
    }

    #[test]
    fn simultaneous_job_claims_publish_one_creator_without_replacing_a_legacy_home() {
        let root = tempfile::tempdir().unwrap();
        let start = std::sync::Barrier::new(2);
        let claims = std::thread::scope(|scope| {
            let claim = |job_id: &str| {
                let actor = LaunchActor::Job {
                    job_id: job_id.into(),
                    node: None,
                };
                start.wait();
                claim_instance_home(root.path(), "feature", "commit", &actor)
            };
            let first = scope.spawn(move || claim("first"));
            let second = scope.spawn(move || claim("second"));
            [first.join().unwrap(), second.join().unwrap()]
        });
        assert_eq!(claims.iter().filter(|claim| claim.is_ok()).count(), 1);

        let legacy = instance_home(root.path(), "legacy").unwrap();
        std::fs::create_dir(&legacy).unwrap();
        let actor = LaunchActor::Job {
            job_id: "first".into(),
            node: None,
        };
        assert!(!create_with_record(root.path(), &legacy, &actor).unwrap());
        assert!(!legacy.join(CREATOR_RECORD).exists());
    }
}
