use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::installation_move::{
    checkouts_file, copy_folder, listed_checkouts, read_record, stage_home, BoxOffer,
    MoveDirection, MovePhase, MoveRecord, MoveStep, MoveTerms, MovedSnapshot, RestoredCopy,
    SshDestination,
};
use crate::mac_key::{Assertion, Challenge};
use crate::pinned_ssh::{Connection, HostCheck};
use crate::send_move::{
    blocking, lines, list, plain, quoted, read_copy, HOST_KEYS, LONG, PROGRESS, QUICK,
};
use crate::ssh_provision::posix_quote;

const STEP_LIMIT: Duration = Duration::from_secs(10 * 60);
const START_LIMIT: Duration = Duration::from_secs(3 * 60);
const POLL: Duration = Duration::from_secs(1);
// WHY: how long the box's challenge lives. If the two ever differ the statement's hash does too, and
// nothing is signed.
const CHALLENGE_LIFETIME_MS: i64 = 120_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    pub challenge: Challenge,
    pub text: String,
}

// WHY: the operator's own Mac. `orch` runs its own cairn-orch with the order on stdin, because the order
// to install holds the key packet: no implementation may log it or put it in an argument or a file.
pub trait ThisMac: Sync {
    fn orch(
        &self,
        home: &Path,
        args: &[&str],
        order: Vec<u8>,
    ) -> impl Future<Output = Result<Vec<u8>, String>> + Send;
    fn sign(&self, statement: Statement) -> impl Future<Output = Result<Assertion, String>> + Send;
    fn use_this_mac(&self, stage: &Path) -> Result<(), String>;
    fn start(&self) -> impl Future<Output = Result<(), String>> + Send;
}

pub struct Returning<'a, T> {
    pub home: &'a Path,
    pub this: &'a T,
    pub from: &'a SshDestination,
    pub name: &'a str,
    pub ssh_config: Option<&'a Path>,
    pub report: &'a (dyn Fn(MoveStep) + Sync),
}

fn parsed(answer: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(answer).map_err(|error| format!("The answer cannot be read: {error}"))
}

fn typed<V: serde::de::DeserializeOwned>(value: &Value) -> Result<V, String> {
    serde_json::from_value(value.clone())
        .map_err(|error| format!("The other machine's answer cannot be read: {error}"))
}

fn text(value: &Value) -> Result<String, String> {
    typed(value)
}

fn bytes(value: &Value) -> Vec<u8> {
    value.to_string().into_bytes()
}

const NOT_THIS_RETURN: &str = "What the other machine asked you to approve is not the return this Mac prepared, so nothing was signed";

// WHY: the operator cannot compare fingerprints here, because the key named in the statement is this
// Mac's own. So the Mac compares everything itself, and signs only bytes that it encoded.
pub fn statement(
    prepared: &Value,
    wanted: &MoveTerms,
    installation_id: &str,
) -> Result<Statement, String> {
    let challenge: Challenge = typed(&prepared["challenge"])?;
    let terms: MoveTerms = typed(&prepared["terms"])?;
    if terms != *wanted
        || terms.direction != MoveDirection::Return
        || prepared["installationId"] != installation_id
        || challenge.remote.is_some()
    {
        return Err(NOT_THIS_RETURN.into());
    }
    let act = terms.encode(
        installation_id,
        &challenge.ceremony_id,
        challenge.expires_at_ms - CHALLENGE_LIFETIME_MS,
        challenge.expires_at_ms,
    )?;
    if act.client_data_hash() != challenge.client_data_hash {
        return Err(NOT_THIS_RETURN.into());
    }
    Ok(Statement {
        challenge,
        text: act.summary,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answers {
    Quiet,
    Ordinary,
}

// WHY: an ordinary Cairn reports more than one state. One that has no sign-in key, for example, never
// says `ok`.
fn answers(health: &Value) -> Option<Answers> {
    match health["status"].as_str()? {
        "quiet" => Some(Answers::Quiet),
        "starting" | "incoming" | "released" | "db_error" => None,
        _ => Some(Answers::Ordinary),
    }
}

fn came_back(record: &MoveRecord) -> bool {
    record.direction() == MoveDirection::Return
        && matches!(
            record.state,
            MovePhase::Installed { .. } | MovePhase::Arrived
        )
}

const NOT_HERE: &str = "This Mac is not where the installation came from, so it cannot return here";
const NOT_FETCHED: &str = "Bring the copy to this Mac first";

impl<T: ThisMac> Returning<'_, T> {
    fn stage(&self) -> Result<PathBuf, String> {
        stage_home(self.home)
    }

    fn staged(&self) -> Result<Option<MoveRecord>, String> {
        let stage = self.stage()?;
        if stage.symlink_metadata().is_err() {
            return Ok(None);
        }
        read_record(&stage)
    }

    async fn here(&self, home: &Path, args: &[&str], order: &Value) -> Result<Value, String> {
        let order = if order.is_null() {
            Vec::new()
        } else {
            bytes(order)
        };
        parsed(&self.this.orch(home, args, order).await?)
    }

    async fn connect(&self, check: HostCheck<'_>) -> Result<Connection, String> {
        (self.report)(MoveStep::Connecting);
        Connection::open_with(self.from, check, self.ssh_config).await
    }

    async fn there(
        &self,
        there: &Connection,
        args: &[&str],
        order: &Value,
    ) -> Result<Value, String> {
        let order = if order.is_null() {
            Vec::new()
        } else {
            bytes(order)
        };
        parsed(&there.orch(None, args, order, STEP_LIMIT).await?)
    }

    async fn status(&self, there: &Connection) -> Result<Value, String> {
        self.there(there, &["move", "status", "--json"], &Value::Null)
            .await
    }

    async fn restart(&self, there: &Connection, until: Answers) -> Result<(), String> {
        there.orch(None, &["stop"], Vec::new(), QUICK).await?;
        there.orch(None, &["start"], Vec::new(), QUICK).await?;
        let answers = async {
            loop {
                let status = self.status(there).await?;
                if answers(&status["service"]["health"]) == Some(until) {
                    return Ok::<(), String>(());
                }
                tokio::time::sleep(POLL).await;
            }
        };
        tokio::time::timeout(START_LIMIT, answers)
            .await
            .unwrap_or_else(|_| Err("Cairn did not restart on the other machine in time".into()))
    }

    async fn refuse_before_the_pause(
        &self,
        there: &Connection,
        status: &Value,
        kept_key: &str,
        choices: &Value,
    ) -> Result<(), String> {
        let here = self
            .here(self.home, &["move", "status", "--json"], &Value::Null)
            .await?;
        if !here["build"]["sourceCommit"].is_string() || here["build"] != status["build"] {
            return Err("Both machines need the same version of Cairn. Update the older one, then try again".into());
        }
        // WHY: this Mac keeps one data key. A store that was reset since the move has another, and the
        // old one would refuse it only after the box had given its key up.
        if status["dataKeyId"].is_string() && status["dataKeyId"] != kept_key {
            return Err("The secret store on the other machine was reset since it moved, so the data key this Mac kept does not fit it. Delete the key `cairn-orch move status` names on this Mac only if you no longer need the old copy here, then try again".into());
        }
        let found = self
            .there(there, &["move", "check"], &json!({ "choices": choices }))
            .await?;
        let mut refusals: Vec<String> = typed(&found["refusals"])?;
        let waiting: Vec<String> = typed(&found["credentialsWaiting"])?;
        if !waiting.is_empty() {
            refusals.push(format!(
                "These credentials have not reached the secret store yet: {}",
                waiting.join(", ")
            ));
        }
        match (
            here["freeBytes"].as_u64(),
            found["bytesNeededThere"].as_u64(),
        ) {
            (Some(free), Some(needed)) if free >= needed => {}
            (Some(free), Some(needed)) => refusals.push(format!(
                "This Mac has {} GB free, and the return needs about {} GB",
                free / 1_000_000_000,
                needed.div_ceil(1_000_000_000)
            )),
            _ => refusals.push("The free space on this Mac could not be read".into()),
        }
        if refusals.is_empty() {
            Ok(())
        } else {
            Err(refusals.join("\n"))
        }
    }

    // WHY: every step is found again from the two machines' own records, so after a stop this is simply
    // asked again. The list says where each project goes, for the operator to see before he approves.
    pub async fn fetch(&self, choices: &Value) -> Result<Value, String> {
        let Some(MoveRecord {
            state: MovePhase::Released { packet, .. },
            ..
        }) = read_record(self.home)?
        else {
            return Err(NOT_HERE.into());
        };
        let there = self.connect(HostCheck::KnownHosts).await?;
        let mut status = self.status(&there).await?;
        match status["phase"].as_str() {
            // WHY: a return that was given up leaves `abandoned` on a box that runs as before.
            Some("arrived" | "abandoned") => {
                self.refuse_before_the_pause(&there, &status, &packet.key_id, choices)
                    .await?;
                (self.report)(MoveStep::Pausing);
                self.there(&there, &["move", "pause"], choices).await?;
                self.restart(&there, Answers::Quiet).await?;
                status = self.status(&there).await?;
            }
            Some("quiet") if status["returning"] == true => {
                if answers(&status["service"]["health"]) != Some(Answers::Quiet) {
                    self.restart(&there, Answers::Quiet).await?;
                }
            }
            // WHY: it releases only to a copy that is restored here, so nothing is left to fetch.
            Some("released")
                if self
                    .staged()?
                    .is_some_and(|here| status["moveId"] == here.move_id.as_str()) =>
            {
                return listed_checkouts(&self.stage()?);
            }
            _ => return Err("The installation on the other machine is not ready to return".into()),
        }
        let move_id = text(&status["moveId"])?;

        (self.report)(MoveStep::Preparing);
        // WHY: the listener address only names a certificate here. Nothing listens before the first start.
        let prepared = self
            .here(
                self.home,
                &[
                    "move",
                    "prepare",
                    "--return",
                    "--move-id",
                    &move_id,
                    "--external-gui-listen",
                    "127.0.0.1:0",
                    "--json",
                ],
                &Value::Null,
            )
            .await?;
        let stage = self.stage()?;
        if let Some(MovePhase::Incoming {
            restored: Some(copy),
            ..
        }) = self.staged()?.map(|record| record.state)
        {
            return if json!(copy.snapshot) == status["export"] {
                listed_checkouts(&stage)
            } else {
                Err("This Mac already restored an earlier copy, and a copy is never replaced. Abandon this return and start it again".into())
            };
        }
        let snapshot = self.copied(&there, &status).await?;
        let folder = PathBuf::from(text(&prepared["copyFolder"])?);
        let from = copy_folder(Path::new(&text(&status["home"])?));
        let from = from.to_string_lossy().into_owned();
        self.receive(&there, &from, &folder).await?;

        (self.report)(MoveStep::Restoring);
        let (at, wanted) = (stage.clone(), snapshot.clone());
        let manifest = match blocking(move || read_copy(&at, &wanted)).await {
            Ok(copy) => copy.manifest,
            Err(error) => return Err(self.damaged(&there, &from, &folder).await.unwrap_or(error)),
        };
        let moved: Vec<Value> = manifest["projects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|project| project["workspace"] != true)
            .map(|project| json!({ "id": project["id"], "repoPath": project["repo_path"] }))
            .collect();
        let places = self
            .here(self.home, &["move", "checkouts"], &json!(moved))
            .await?;
        let repositories: BTreeMap<String, Value> = places
            .as_array()
            .into_iter()
            .flatten()
            .map(|place| Ok((text(&place["repoPath"])?, place["after"].clone())))
            .collect::<Result<_, String>>()?;
        let mut order = json!({
            "moveId": move_id,
            "instanceId": manifest["instance_id"],
            "snapshot": snapshot,
            "repositories": repositories,
        });
        if manifest["custom_archive"] == true {
            order["archivePath"] = json!(self.home.join("archive"));
        }
        // WHY: kept beside the copy's record, because once the projects are restored their places read as
        // taken and this list could not be worked out again.
        let listed = serde_json::to_vec_pretty(&places).map_err(|error| error.to_string())?;
        crate::owner_only::replace(&checkouts_file(&stage), &listed)
            .map_err(|error| format!("The list of projects could not be saved: {error}"))?;
        match self.here(&stage, &["move", "restore"], &order).await {
            Ok(_) => Ok(places),
            Err(error) => Err(self.damaged(&there, &from, &folder).await.unwrap_or(error)),
        }
    }

    async fn copied(&self, there: &Connection, status: &Value) -> Result<MovedSnapshot, String> {
        if !status["export"].is_null() {
            return typed(&status["export"]);
        }
        (self.report)(MoveStep::Copying);
        let ask = |args: &'static [&'static str]| self.there(there, args, &Value::Null);
        let newest = ask(&["move", "copy", "--status"]).await?;
        if newest["state"] != "running" {
            ask(&["move", "copy"]).await?;
        }
        let finished = async {
            loop {
                let copy = ask(&["move", "copy", "--status"]).await?;
                match copy["state"].as_str() {
                    Some("running") => tokio::time::sleep(PROGRESS).await,
                    Some("finished") => {
                        return typed(&self.status(there).await?["export"]);
                    }
                    _ => {
                        return Err(copy["error"]
                            .as_str()
                            .unwrap_or("The copy failed on the other machine")
                            .to_string())
                    }
                }
            }
        };
        tokio::time::timeout(LONG, finished)
            .await
            .unwrap_or_else(|_| Err("The copy took too long on the other machine".into()))
    }

    async fn receive(&self, there: &Connection, from: &str, to: &Path) -> Result<(), String> {
        let at = posix_quote(from);
        let listed = there
            .run(
                &format!("cd {at} && find . -type f -printf '%s %P\\n'"),
                Vec::new(),
                QUICK,
            )
            .await?;
        let theirs = offered_files(&listed)?;
        let folder = to.to_path_buf();
        let held = blocking(move || {
            let mut held = BTreeMap::new();
            list(&folder, &folder, &mut held).map_err(|error| error.to_string())?;
            Ok(held)
        })
        .await?;
        let mut script = format!(
            "cd {}\nlcd {}\n",
            quoted(from)?,
            quoted(&to.to_string_lossy())?
        );
        let mut left = false;
        for (name, size) in &theirs {
            let get = match held.get(name) {
                Some(here) if here == size => continue,
                Some(here) if here < size && *here > 0 => "get -a",
                _ => "get",
            };
            left = true;
            if let Some(parent) = to.join(name).parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|error| format!("create {}: {error}", parent.display()))?;
            }
            script.push_str(&format!("{get} \"{name}\" \"{name}\"\n"));
        }
        if !left {
            return Ok(());
        }
        let total = theirs.values().sum();
        let mut transfer = there.transfer(&script)?;
        loop {
            if let Some(done) = transfer.wait(PROGRESS).await {
                return done;
            }
            let mut held = BTreeMap::new();
            if list(to, to, &mut held).is_ok() {
                let received = held.values().sum();
                (self.report)(MoveStep::Receiving { received, total });
            }
        }
    }

    // WHY: a complete file is never fetched twice, so one that arrived damaged would refuse every later
    // restore.
    async fn damaged(&self, there: &Connection, from: &str, to: &Path) -> Option<String> {
        (self.report)(MoveStep::Checking);
        let hashed = there
            .run(
                &format!(
                    "cd {} && find . -type f -exec sha256sum {{}} +",
                    posix_quote(from)
                ),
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
        let folder = to.to_path_buf();
        let removed = blocking(move || {
            let mut held = BTreeMap::new();
            list(&folder, &folder, &mut held).map_err(|error| error.to_string())?;
            let mut removed = 0;
            for name in held.keys() {
                let path = folder.join(name);
                let mut file = std::fs::File::open(&path).map_err(|error| error.to_string())?;
                let mut ours = Sha256::new();
                std::io::copy(&mut file, &mut ours).map_err(|error| error.to_string())?;
                if theirs.get(name) != Some(&hex::encode(ours.finalize())) {
                    std::fs::remove_file(&path).map_err(|error| error.to_string())?;
                    removed += 1;
                }
            }
            Ok(removed)
        })
        .await
        .ok()?;
        (removed > 0).then(|| "Part of the copy was damaged on the way, so it was not used. Try again to fetch that part again".into())
    }

    async fn approved(
        &self,
        there: &Connection,
        offer: &BoxOffer,
        copy: &RestoredCopy,
        move_id: &str,
        release_by_ms: i64,
    ) -> Result<Value, String> {
        let ask = |args: &'static [&'static str]| self.there(there, args, &Value::Null);
        let standing = ask(&["move", "approval"]).await?;
        if !standing.is_null() && standing["terms"]["offer"] == json!(offer) {
            return Ok(standing);
        }
        (self.report)(MoveStep::Approving);
        let status = self.status(there).await?;
        let request = json!({
            "targetName": self.name,
            "targetHome": self.home,
            "offer": offer,
            "sshHostKeyFingerprints": lines(&there.run(HOST_KEYS, Vec::new(), QUICK).await?),
            "releaseByMs": release_by_ms,
        });
        let prepared = self.there(there, &["move", "challenge"], &request).await?;
        let wanted = MoveTerms {
            move_id: move_id.to_string(),
            direction: MoveDirection::Return,
            target_name: self.name.to_string(),
            target_home: self.home.to_string_lossy().into_owned(),
            // WHY: only the box knows its own name, and the operator reads it in the statement.
            source_machine: text(&prepared["terms"]["sourceMachine"])?,
            source_home: text(&status["home"])?,
            offer: offer.clone(),
            ssh_host_key_fingerprints: typed(&request["sshHostKeyFingerprints"])?,
            release_by_ms,
            snapshot: copy.snapshot.clone(),
        };
        let signed = self
            .this
            .sign(statement(&prepared, &wanted, &copy.installation_id)?)
            .await?;
        self.there(
            there,
            &["move", "approve"],
            &json!({ "request": request, "macKey": signed }),
        )
        .await?;
        ask(&["move", "approval"]).await
    }

    async fn released(
        &self,
        stage: &Path,
        record: &MoveRecord,
        release_by_ms: i64,
    ) -> Result<Value, String> {
        let MovePhase::Incoming {
            offer: Some(offer),
            restored: Some(copy),
            ..
        } = &record.state
        else {
            return Err(NOT_FETCHED.into());
        };
        let there = self.connect(HostCheck::KnownHosts).await?;
        let status = self.status(&there).await?;
        if status["moveId"] != record.move_id.as_str() {
            return Err("The other machine no longer takes part in this return".into());
        }
        if status["phase"] == "released" {
            there.orch(None, &["stop"], Vec::new(), QUICK).await?;
            return self
                .there(&there, &["move", "hand-over"], &Value::Null)
                .await;
        }
        let approval = self
            .approved(&there, offer, copy, &record.move_id, release_by_ms)
            .await?;
        drop(there);
        // WHY: this checks the Mac key's signature, so the host keys below are ones the operator approved.
        (self.report)(MoveStep::Confirming);
        let confirmation = self.here(stage, &["move", "confirm"], &approval).await?;
        let keys: Vec<String> = typed(&approval["terms"]["sshHostKeyFingerprints"])?;
        let there = self.connect(HostCheck::Signed(&keys)).await?;
        (self.report)(MoveStep::Releasing);
        let order = self
            .there(
                &there,
                &["move", "release"],
                &json!({ "offer": offer, "confirmation": confirmation }),
            )
            .await?;
        if order["approval"] != approval {
            return Err(
                "The return was approved again while it was being finished. Try again".into(),
            );
        }
        if let Err(error) = there.orch(None, &["stop"], Vec::new(), QUICK).await {
            log::warn!("The released installation's cairn-orch did not stop yet: {error}");
        }
        Ok(order)
    }

    pub async fn finish(&self, release_by_ms: i64) -> Result<(), String> {
        let stage = self.stage()?;
        let here = read_record(self.home)?.ok_or(NOT_HERE)?;
        if !came_back(&here) {
            let record = self.staged()?.ok_or(NOT_FETCHED)?;
            if !matches!(record.state, MovePhase::Installed { .. }) {
                let order = self.released(&stage, &record, release_by_ms).await?;
                (self.report)(MoveStep::Installing);
                self.here(&stage, &["move", "install"], &order).await?;
            }
            (self.report)(MoveStep::Installing);
            self.here(self.home, &["move", "carry-over"], &Value::Null)
                .await?;
            self.this.use_this_mac(&stage)?;
        }
        if here.state != MovePhase::Arrived || stage.symlink_metadata().is_ok() {
            self.here(self.home, &["move", "swap"], &Value::Null)
                .await?;
        }
        (self.report)(MoveStep::Starting);
        self.this.start().await?;
        let arrived = async {
            loop {
                let record = read_record(self.home)?;
                if record.is_some_and(|record| record.state == MovePhase::Arrived) {
                    return Ok::<(), String>(());
                }
                tokio::time::sleep(POLL).await;
            }
        };
        tokio::time::timeout(START_LIMIT, arrived)
            .await
            .unwrap_or_else(|_| Err("Cairn did not start on this Mac in time".into()))
    }

    // WHY: the box goes first. While this Mac's copy still exists it can answer for the key, and once the
    // box runs again that copy is worth nothing.
    pub async fn give_up(&self) -> Result<(), String> {
        if read_record(self.home)?.as_ref().is_some_and(came_back) {
            return Err("The installation is already back in its place on this Mac. Start Cairn here instead".into());
        }
        let staged = self.staged()?;
        let there = self.connect(HostCheck::KnownHosts).await?;
        let status = self.status(&there).await?;
        if let Some(record) = &staged {
            if status["moveId"] != record.move_id.as_str() {
                return Err("The other machine takes part in another move, so it cannot be told to run Cairn again from here".into());
            }
        }
        match status["phase"].as_str() {
            Some("quiet") if status["returning"] == true => {
                self.there(&there, &["move", "abandon"], &Value::Null)
                    .await?;
                self.restart(&there, Answers::Ordinary).await?;
            }
            Some("abandoned") => self.restart(&there, Answers::Ordinary).await?,
            Some("released") => {
                let stage = self.stage()?;
                there.orch(None, &["stop"], Vec::new(), QUICK).await?;
                let question = self
                    .there(&there, &["move", "ask-back"], &Value::Null)
                    .await?;
                let retired = self.here(&stage, &["move", "retire"], &question).await?;
                self.there(&there, &["move", "lift"], &retired).await?;
                self.restart(&there, Answers::Ordinary).await?;
            }
            _ => return Err("No return is under way on the other machine".into()),
        }
        if let Some(record) = staged {
            let clear = [
                "move",
                "clear",
                "--move-id",
                &record.move_id,
                "--abandoned-there",
            ];
            self.here(&self.stage()?, &clear, &Value::Null).await?;
        }
        Ok(())
    }
}

// WHY: these names come from the other machine and become paths here, so nothing that could leave the
// folder is taken.
fn offered_files(listed: &[u8]) -> Result<BTreeMap<String, u64>, String> {
    lines(listed)
        .iter()
        .map(|line| {
            line.split_once(' ')
                .and_then(|(size, name)| Some((name.to_string(), size.parse().ok()?)))
                .filter(|(name, _): &(String, u64)| {
                    name.chars().all(plain)
                        && name.split('/').all(|part| !matches!(part, "" | "." | ".."))
                })
                .ok_or_else(|| {
                    format!("The other machine's copy holds a file that cannot be fetched: {line}")
                })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};

    fn terms() -> MoveTerms {
        MoveTerms {
            move_id: "move-2".into(),
            direction: MoveDirection::Return,
            target_name: "my-mac".into(),
            target_home: "/Users/op/.cairn".into(),
            source_machine: "halo".into(),
            source_home: "/home/cairn-orch/.cairn".into(),
            offer: BoxOffer {
                recipient_key: STANDARD.encode([7u8; crate::pq::xwing_hpke::PUBLIC_KEY_BYTES]),
                gui_certificate_pin: "c".repeat(64),
            },
            ssh_host_key_fingerprints: vec!["SHA256:host".into()],
            release_by_ms: 1_000_000,
            snapshot: MovedSnapshot {
                snapshot_id: "20261229T120000Z-0a1b2c".into(),
                manifest_sha256: "d".repeat(64),
            },
        }
    }

    fn asked(terms: &MoveTerms, shown: &MoveTerms, installation: &str) -> Value {
        let ceremony = format!("skc_{}", "0".repeat(32));
        let act = terms
            .encode(installation, &ceremony, 1_000, 121_000)
            .unwrap();
        json!({
            "terms": shown,
            "installationId": installation,
            "challenge": Challenge {
                ceremony_id: ceremony,
                key_id: "mk_1".into(),
                client_data_hash: act.client_data_hash(),
                expires_at_ms: 121_000,
                remote: None,
            },
        })
    }

    #[test]
    fn this_mac_signs_only_the_return_it_prepared() {
        let ours = terms();
        let good = statement(&asked(&ours, &ours, "install-1"), &ours, "install-1").unwrap();
        assert!(good.text.contains(&ours.offer.fingerprint()));

        type Edit = fn(&mut MoveTerms);
        let edits: Vec<(&str, Edit)> = vec![
            ("key", |t| {
                t.offer.recipient_key =
                    STANDARD.encode([8u8; crate::pq::xwing_hpke::PUBLIC_KEY_BYTES])
            }),
            ("certificate", |t| {
                t.offer.gui_certificate_pin = "e".repeat(64)
            }),
            ("home", |t| t.target_home = "/tmp/x".into()),
            ("move", |t| t.move_id = "move-3".into()),
            ("direction", |t| t.direction = MoveDirection::Outbound),
            ("copy", |t| t.snapshot.manifest_sha256 = "f".repeat(64)),
            ("host key", |t| {
                t.ssh_host_key_fingerprints = vec!["SHA256:other".into()]
            }),
            ("deadline", |t| t.release_by_ms += 1),
        ];
        for (what, edit) in edits {
            let mut theirs = ours.clone();
            edit(&mut theirs);
            for shown in [&theirs, &ours] {
                let refused = statement(&asked(&theirs, shown, "install-1"), &ours, "install-1");
                assert!(refused.is_err(), "{what}");
            }
        }
        for (signed, wanted) in [("install-2", "install-1"), ("install-1", "install-2")] {
            assert!(statement(&asked(&ours, &ours, signed), &ours, wanted).is_err());
        }
    }

    #[test]
    fn a_box_that_never_says_ok_still_counts_as_running() {
        let says = |status: &str| answers(&json!({ "status": status }));
        for running in ["ok", "degraded", "unregistered"] {
            assert_eq!(says(running), Some(Answers::Ordinary), "{running}");
        }
        for not_yet in ["starting", "incoming", "released", "db_error"] {
            assert_eq!(says(not_yet), None, "{not_yet}");
        }
        assert_eq!(says("quiet"), Some(Answers::Quiet));
        assert_eq!(answers(&Value::Null), None);
    }

    #[test]
    fn a_file_name_that_leaves_the_folder_is_not_fetched() {
        let good = offered_files(b"3 a/b.json\n0 c\n").unwrap();
        assert_eq!(
            good,
            BTreeMap::from([("a/b.json".into(), 3), ("c".into(), 0)])
        );
        for bad in [
            "1 ../x",
            "1 a/../../x",
            "1 /etc/x",
            "1 a\"b",
            "1 a b",
            "x a",
            "1 a//b",
        ] {
            assert!(offered_files(bad.as_bytes()).is_err(), "{bad}");
        }
    }
}
