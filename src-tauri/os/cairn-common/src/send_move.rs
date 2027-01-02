use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::installation_move::{
    copy_folder, read_record, BoxOffer, MovePhase, MoveStep, MovedSnapshot, SshDestination,
};
use crate::pinned_ssh::{Connection, HostCheck};
use crate::ssh_provision::posix_quote;

pub(crate) const QUICK: Duration = Duration::from_secs(2 * 60);
// WHY: hashes and restores the whole installation, which is many gigabytes.
pub(crate) const LONG: Duration = Duration::from_secs(3 * 60 * 60);
pub(crate) const PROGRESS: Duration = Duration::from_secs(2);
const START_LIMIT: Duration = Duration::from_secs(60);
const START_POLL: Duration = Duration::from_secs(1);

pub(crate) const HOST_KEYS: &str = r#"for key in /etc/ssh/ssh_host_*_key.pub; do ssh-keygen -lf "$key" 2>/dev/null | awk '{print $2}'; done"#;

// WHY: what the other machine said about itself, read here and never taken from a window. The operator's
// approval covers all of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredThere {
    pub move_id: String,
    pub snapshot: MovedSnapshot,
    pub target_name: String,
    pub target_home: String,
    pub offer: BoxOffer,
    pub ssh_host_key_fingerprints: Vec<String>,
}

pub struct Sending<'a> {
    pub home: &'a Path,
    pub ssh_config: Option<&'a Path>,
    pub report: &'a (dyn Fn(MoveStep) + Sync),
}

pub(crate) struct Copy {
    pub folder: PathBuf,
    pub files: BTreeMap<String, u64>,
    pub manifest: Value,
}

fn text(value: &Value) -> Result<String, String> {
    value
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| "The other machine's answer cannot be read".into())
}

fn parsed(answer: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(answer)
        .map_err(|error| format!("The other machine's answer cannot be read: {error}"))
}

pub(crate) fn list(
    root: &Path,
    under: &Path,
    files: &mut BTreeMap<String, u64>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(under)? {
        let entry = entry?;
        let (path, meta) = (entry.path(), entry.metadata()?);
        if meta.is_dir() {
            list(root, &path, files)?;
            continue;
        }
        let name = path.strip_prefix(root).ok().and_then(Path::to_str);
        // WHY: these names go into an sftp script, where a quote or a wildcard would mean something else.
        match name {
            Some(name) if meta.is_file() && name.chars().all(plain) => {
                files.insert(name.to_string(), meta.len());
            }
            _ => {
                return Err(std::io::Error::other(format!(
                    "{} is not a file a copy holds",
                    path.display()
                )))
            }
        }
    }
    Ok(())
}

pub(crate) fn plain(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '=' | '+' | ':' | '@')
}

pub(crate) fn quoted(path: &str) -> Result<String, String> {
    if path
        .chars()
        .any(|c| c.is_control() || "\"\\*?[".contains(c))
    {
        return Err(format!(
            "{path} holds a character that a copy cannot be sent through"
        ));
    }
    Ok(format!("\"{path}\""))
}

pub(crate) fn read_copy(home: &Path, snapshot: &MovedSnapshot) -> Result<Copy, String> {
    let folder = copy_folder(home);
    let mut files = BTreeMap::new();
    let unreadable =
        |error: std::io::Error| format!("The copy on this Mac cannot be read: {error}");
    list(&folder, &folder, &mut files).map_err(unreadable)?;
    for name in files
        .keys()
        .filter(|name| name.contains(&snapshot.snapshot_id) && name.ends_with(".json"))
    {
        let bytes = std::fs::read(folder.join(name)).map_err(unreadable)?;
        if hex::encode(Sha256::digest(&bytes)) == snapshot.manifest_sha256 {
            let manifest = parsed(&bytes)?;
            return Ok(Copy {
                folder,
                files,
                manifest,
            });
        }
    }
    Err("The copy on this Mac is not the one the move names. Copy this installation again".into())
}

// WHY: a restore puts every project in one folder by its folder name. Two projects can share that name,
// and nobody is there to choose, so the later ones get their key added.
fn places(manifest: &Value, root: &str) -> BTreeMap<String, String> {
    let mut taken = Vec::new();
    let mut places = BTreeMap::new();
    for project in manifest["projects"].as_array().into_iter().flatten() {
        let (Some(at), Some(key)) = (project["repo_path"].as_str(), project["key"].as_str()) else {
            continue;
        };
        if project["workspace"] == true {
            continue;
        }
        let name = at.rsplit('/').next().unwrap_or(key).to_string();
        let mut place = name.clone();
        while taken.contains(&place.to_lowercase()) {
            place = format!("{place}-{}", key.to_lowercase());
        }
        taken.push(place.to_lowercase());
        if place != name {
            places.insert(at.to_string(), format!("{root}/{place}"));
        }
    }
    places
}

// WHY: read from the running process, which reports what it really does. It answers this only to a
// caller that holds its home's secret, so another cairn-orch on that port cannot answer for it.
fn protected(health: &Value) -> Result<(), String> {
    if health["colocatedExecutor"] != "off" {
        return Err("Cairn on the other machine also runs agents' commands there. Set it up without its own executor first".into());
    }
    if health["stdioMcpServers"] != "on_an_executor" {
        return Err("Cairn on the other machine runs MCP servers in its own account, where they could read stored secrets".into());
    }
    Ok(())
}

impl Sending<'_> {
    pub async fn run(&self) -> Result<RestoredThere, String> {
        let record = read_record(self.home)?.ok_or("No move is under way on this machine")?;
        let MovePhase::Quiet {
            export: Some(snapshot),
            ..
        } = record.state
        else {
            return Err("Copy this installation first".into());
        };
        let to = record
            .destination
            .ok_or("The move does not say how to reach the other machine")?;
        (self.report)(MoveStep::Connecting);
        let there = Connection::open_with(&to, HostCheck::KnownHosts, self.ssh_config).await?;
        (self.report)(MoveStep::Preparing);
        let prepared = parsed(
            &there
                .orch(
                    None,
                    &["move", "prepare", "--move-id", &record.move_id, "--json"],
                    Vec::new(),
                    QUICK,
                )
                .await?,
        )?;
        let ready = RestoredThere {
            target_name: name_of(&to),
            target_home: text(&prepared["home"])?,
            offer: serde_json::from_value(prepared["offer"].clone())
                .map_err(|error| format!("The other machine's offer cannot be read: {error}"))?,
            ssh_host_key_fingerprints: lines(&there.run(HOST_KEYS, Vec::new(), QUICK).await?),
            move_id: record.move_id,
            snapshot,
        };
        // WHY: asked on every try, also once the copy is there, so that nothing becomes approvable on a
        // machine that was not checked.
        self.check(&there, &ready.target_home).await?;
        let status = parsed(
            &there
                .orch(
                    Some(&ready.target_home),
                    &["move", "status", "--json"],
                    Vec::new(),
                    QUICK,
                )
                .await?,
        )?;
        if status["restored"] == json!(ready.snapshot) {
            return Ok(ready);
        }
        if !status["restored"].is_null() {
            return Err("The other machine already restored an earlier copy, and a copy is never replaced. Abandon this move and start a new one".into());
        }

        let (home, snapshot) = (self.home.to_path_buf(), ready.snapshot.clone());
        let copy = blocking(move || read_copy(&home, &snapshot)).await?;
        let folder = text(&prepared["copyFolder"])?;
        self.send(&there, &copy, &folder).await?;
        (self.report)(MoveStep::Restoring);
        let order = self.order(&there, &ready, &copy.manifest).await?;
        let restored = there
            .orch(
                Some(&ready.target_home),
                &["move", "restore"],
                order.to_string().into_bytes(),
                LONG,
            )
            .await;
        match restored {
            Ok(_) => Ok(ready),
            Err(error) => Err(self.damaged(&there, copy, &folder).await.unwrap_or(error)),
        }
    }

    async fn check(&self, there: &Connection, home: &str) -> Result<(), String> {
        there
            .orch(Some(home), &["start"], Vec::new(), QUICK)
            .await?;
        let checked = self.waiting(there, home).await;
        // WHY: a restore takes the home's lock, so the waiting cairn-orch is stopped whatever was found.
        there.orch(Some(home), &["stop"], Vec::new(), QUICK).await?;
        checked
    }

    async fn waiting(&self, there: &Connection, home: &str) -> Result<(), String> {
        let answers = async {
            loop {
                let status = there
                    .orch(Some(home), &["move", "status", "--json"], Vec::new(), QUICK)
                    .await?;
                let health = parsed(&status)?["service"]["health"].take();
                if health.is_object() {
                    return Ok::<Value, String>(health);
                }
                tokio::time::sleep(START_POLL).await;
            }
        };
        let health = tokio::time::timeout(START_LIMIT, answers)
            .await
            .unwrap_or_else(|_| Err("Cairn did not start on the other machine, so its protections cannot be checked".into()))?;
        protected(&health)
    }

    async fn send(&self, there: &Connection, copy: &Copy, to: &str) -> Result<(), String> {
        let at = posix_quote(to);
        let folders: std::collections::BTreeSet<&str> = copy
            .files
            .keys()
            .filter_map(|name| name.rsplit_once('/').map(|(folder, _)| folder))
            .collect();
        let folders: String = folders.iter().map(|folder| format!("{folder}\n")).collect();
        there
            .run(
                &format!("set -e; umask 077; cd {at}; while IFS= read -r folder; do mkdir -p -- \"$folder\"; done"),
                folders.into_bytes(),
                QUICK,
            )
            .await?;
        let listed = there
            .run(
                &format!("cd {at} && find . -type f -printf '%s %P\\n'"),
                Vec::new(),
                QUICK,
            )
            .await?;
        let arrived: BTreeMap<String, u64> = lines(&listed)
            .iter()
            .filter_map(|line| line.split_once(' '))
            .filter_map(|(size, name)| Some((name.to_string(), size.parse().ok()?)))
            .collect();
        let mut script = format!(
            "cd {}\nlcd {}\n",
            quoted(to)?,
            quoted(&copy.folder.to_string_lossy())?
        );
        let mut left = 0;
        for (name, size) in &copy.files {
            let put = match arrived.get(name) {
                Some(held) if held == size => continue,
                Some(held) if held < size && *held > 0 => "put -a",
                _ => "put",
            };
            left += 1;
            script.push_str(&format!("{put} \"{name}\" \"{name}\"\n"));
        }
        if left == 0 {
            return Ok(());
        }
        let total = copy.files.values().sum();
        let upload = there.transfer(&script)?;
        let size = format!(
            "cd {at} && find . -type f -printf '%s\\n' | awk '{{n += $1}} END {{printf \"%.0f\", n}}'"
        );
        let mut upload = upload;
        loop {
            if let Some(done) = upload.wait(PROGRESS).await {
                return done;
            }
            // WHY: only a progress reading. The upload itself says whether the connection was lost.
            if let Ok(sent) = there.run(&size, Vec::new(), QUICK).await {
                let sent = String::from_utf8_lossy(&sent).parse().unwrap_or(0);
                (self.report)(MoveStep::Sending { sent, total });
            }
        }
    }

    async fn order(
        &self,
        there: &Connection,
        ready: &RestoredThere,
        manifest: &Value,
    ) -> Result<Value, String> {
        let home = there
            .run("cd \"$HOME\" && pwd -P", Vec::new(), QUICK)
            .await?;
        let root = format!("{}/projects", String::from_utf8_lossy(&home).trim_end());
        let mut order = json!({
            "moveId": ready.move_id,
            "instanceId": manifest["instance_id"],
            "snapshot": ready.snapshot,
            "repositories": places(manifest, &root),
            "projectsRoot": root,
        });
        if manifest["custom_archive"] == true {
            order["archivePath"] = format!("{}/archive", ready.target_home).into();
        }
        Ok(order)
    }

    // WHY: a complete file is never sent twice, so one that arrived damaged would refuse every later
    // restore. Asked only after a refusal, because it reads both copies in full.
    async fn damaged(&self, there: &Connection, copy: Copy, to: &str) -> Option<String> {
        (self.report)(MoveStep::Checking);
        let at = posix_quote(to);
        let hashed = there
            .run(
                &format!("cd {at} && find . -type f -exec sha256sum {{}} +"),
                Vec::new(),
                LONG,
            )
            .await
            .ok()?;
        let theirs: BTreeMap<String, String> = lines(&hashed)
            .iter()
            .filter_map(|line| line.split_once("  ./"))
            .map(|(hash, name)| (name.to_string(), hash.to_string()))
            .collect();
        let bad = blocking(move || {
            let mut bad = String::new();
            for name in copy.files.keys() {
                let mut file = std::fs::File::open(copy.folder.join(name))
                    .map_err(|error| error.to_string())?;
                let mut ours = Sha256::new();
                std::io::copy(&mut file, &mut ours).map_err(|error| error.to_string())?;
                if theirs.get(name) != Some(&hex::encode(ours.finalize())) {
                    bad.push_str(name);
                    bad.push('\n');
                }
            }
            Ok(bad)
        })
        .await
        .ok()
        .filter(|bad| !bad.is_empty())?;
        there
            .run(
                &format!("cd {at} && while IFS= read -r name; do rm -f -- \"$name\"; done"),
                bad.into_bytes(),
                QUICK,
            )
            .await
            .ok()?;
        Some("Part of the copy was damaged on the way, so it was not used. Try again to send that part again".into())
    }
}

pub fn name_of(to: &SshDestination) -> String {
    to.target
        .split_once('@')
        .map_or(to.target.as_str(), |(_, host)| host)
        .to_string()
}

pub(crate) fn lines(answer: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(answer)
        .lines()
        .map(str::to_string)
        .collect()
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| error.to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projects_that_share_a_folder_name_get_places_of_their_own() {
        let project = |path: &str, key: &str, workspace: bool| json!({ "repo_path": path, "key": key, "workspace": workspace });
        let manifest = json!({ "projects": [
            project("/Users/op/.cairn", "home", true),
            project("/Users/op/a/web", "ONE", false),
            project("/Users/op/b/Web", "TWO", false),
            project("/Users/op/c/api", "THREE", false),
        ]});
        assert_eq!(
            places(&manifest, "/home/op/projects"),
            BTreeMap::from([("/Users/op/b/Web".into(), "/home/op/projects/Web-two".into())])
        );
    }

    #[test]
    fn a_machine_that_does_not_show_both_protections_is_refused() {
        let both = json!({ "colocatedExecutor": "off", "stdioMcpServers": "on_an_executor" });
        assert_eq!(protected(&both), Ok(()));
        for missing in ["colocatedExecutor", "stdioMcpServers"] {
            for value in [Value::Null, json!("on"), json!("in_own_account")] {
                let mut health = both.clone();
                health[missing] = value;
                assert!(protected(&health).is_err(), "{health}");
            }
        }
        assert!(protected(&json!({ "status": "ok" })).is_err());
    }

    #[test]
    fn a_path_that_would_change_the_script_is_refused() {
        assert_eq!(quoted("/a b/c"), Ok("\"/a b/c\"".into()));
        for bad in ["/a\"b", "/a\nrm x", "/a*", "/a\\b"] {
            assert!(quoted(bad).is_err(), "{bad}");
        }
    }
}
