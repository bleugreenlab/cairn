use cairn_core_base::jj::tests::{git, git_stdout};
use cairn_core_base::services::{HttpClient, HttpError, HttpResponse, TransportKind};
use reqwest::header::HeaderMap;
use std::collections::VecDeque;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

pub const APP: &str = "cairn-test[bot]";

#[derive(Debug, Clone)]
pub enum Answer {
    Refuse(u16, &'static str),
    LoseReply,
    LoseRequest,
    MergedBy(&'static str),
    MergedInto(&'static str),
    RefuseAndMoveMain(u16, &'static str),
}

#[derive(Default)]
struct State {
    source: String,
    answers: VecDeque<Answer>,
    merges: Vec<serde_json::Value>,
    merged: Option<(String, String, String)>,
    others: Vec<String>,
    app_unnamed: bool,
    unreadable: bool,
    retargeted: Option<&'static str>,
    after_merge: Option<Box<dyn Fn() + Send>>,
    reads: usize,
    around_reads: Vec<(Moment, ReadHook)>,
}

type ReadHook = Box<dyn FnOnce(&Forge) + Send>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    BeforeRead(usize),
    AfterRead(usize),
}

impl State {
    fn base(&self) -> &'static str {
        self.retargeted.unwrap_or("main")
    }
}

#[derive(Clone)]
pub struct Forge {
    origin: PathBuf,
    number: i64,
    state: Arc<Mutex<State>>,
}

type Reply<'a> = Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'a>>;

fn json(status: u16, value: serde_json::Value) -> Result<HttpResponse, HttpError> {
    Ok(HttpResponse::new(
        status,
        serde_json::to_vec(&value).unwrap(),
    ))
}

impl Forge {
    pub fn new(origin: &Path, number: i64) -> Self {
        Self {
            origin: origin.to_path_buf(),
            number,
            state: Arc::default(),
        }
    }

    pub fn open(&self, source: &str) {
        self.state.lock().unwrap().source = source.to_string();
    }

    pub fn answer(&self, answer: Answer) {
        self.state.lock().unwrap().answers.push_back(answer);
    }

    pub fn after_merge(&self, act: impl Fn() + Send + 'static) {
        self.state.lock().unwrap().after_merge = Some(Box::new(act));
    }

    pub fn set_unreadable(&self, unreadable: bool) {
        self.state.lock().unwrap().unreadable = unreadable;
    }

    pub fn hide_app_name(&self) {
        self.state.lock().unwrap().app_unnamed = true;
    }

    pub fn retarget(&self, branch: &'static str) {
        let main = self.rev("main");
        git(
            &self.origin,
            &["update-ref", &format!("refs/heads/{branch}"), &main],
        );
        self.state.lock().unwrap().retargeted = Some(branch);
    }

    pub fn finish_lost_merge(&self) -> String {
        let mut state = self.state.lock().unwrap();
        let body = state.merges.last().unwrap().clone();
        self.perform(&mut state, &body, APP)
    }

    pub fn deliver_lost_merge(&self) -> Result<String, &'static str> {
        let mut state = self.state.lock().unwrap();
        let body = state.merges.last().unwrap().clone();
        if state.merged.is_some() || body["sha"] != self.rev(&state.source) {
            return Err("Head branch was modified");
        }
        Ok(self.perform(&mut state, &body, APP))
    }

    pub fn at(&self, moment: Moment, act: impl FnOnce(&Forge) + Send + 'static) {
        let mut state = self.state.lock().unwrap();
        let reads = state.reads;
        let moment = match moment {
            Moment::BeforeRead(n) => Moment::BeforeRead(reads + n),
            Moment::AfterRead(n) => Moment::AfterRead(reads + n),
        };
        state.around_reads.push((moment, Box::new(act)));
    }

    fn reached(&self, moment: Moment) {
        let due = {
            let mut state = self.state.lock().unwrap();
            let hooks = std::mem::take(&mut state.around_reads);
            let (due, later): (Vec<_>, Vec<_>) =
                hooks.into_iter().partition(|(at, _)| *at == moment);
            state.around_reads = later;
            due
        };
        for (_, act) in due {
            act(self);
        }
    }

    fn read_around(&self, url: &str) -> Result<HttpResponse, HttpError> {
        if !url.ends_with(&format!("/pulls/{}", self.number)) {
            return self.read(url);
        }
        let nth = {
            let mut state = self.state.lock().unwrap();
            state.reads += 1;
            state.reads
        };
        self.reached(Moment::BeforeRead(nth));
        let reply = self.read(url);
        self.reached(Moment::AfterRead(nth));
        reply
    }

    fn move_main(&self) {
        let base = self.rev("main");
        let mut args = vec!["-c", "user.name=O", "-c", "user.email=o@e.com"];
        let tree = format!("{base}^{{tree}}");
        args.extend(["commit-tree", &tree, "-p", &base, "-m", "raced"]);
        let commit = git_stdout(&self.origin, &args);
        git(&self.origin, &["update-ref", "refs/heads/main", &commit]);
    }

    pub fn merges(&self) -> Vec<serde_json::Value> {
        self.state.lock().unwrap().merges.clone()
    }

    pub fn merged(&self) -> Option<String> {
        let state = self.state.lock().unwrap();
        state.merged.as_ref().map(|(commit, ..)| commit.clone())
    }

    pub fn other_writes(&self) -> Vec<String> {
        self.state.lock().unwrap().others.clone()
    }

    fn rev(&self, name: &str) -> String {
        git_stdout(&self.origin, &["rev-parse", &format!("refs/heads/{name}")])
    }

    // WHY: writing the bare repository's ref directly skips its hooks, as GitHub's own merge does.
    fn perform(&self, state: &mut State, body: &serde_json::Value, by: &str) -> String {
        let (base, shown) = (self.rev(state.base()), self.rev(&state.source));
        let head = body["sha"].as_str().unwrap().to_string();
        let tree = git_stdout(&self.origin, &["merge-tree", "--write-tree", &base, &head]);
        let title = body["commit_title"].as_str().unwrap();
        let mut args = vec![
            "-c",
            "user.name=GitHub",
            "-c",
            "user.email=noreply@github.com",
        ];
        args.extend(["commit-tree", &tree, "-p", &base]);
        if body["merge_method"] == "merge" {
            args.extend(["-p", &head]);
        }
        args.extend(["-m", title]);
        let commit = git_stdout(&self.origin, &args);
        let target = format!("refs/heads/{}", state.base());
        git(&self.origin, &["update-ref", &target, &commit]);
        state.merged = Some((commit.clone(), shown, by.to_string()));
        if let Some(act) = &state.after_merge {
            act();
        }
        commit
    }

    fn merge(&self, body: serde_json::Value) -> Result<HttpResponse, HttpError> {
        let mut state = self.state.lock().unwrap();
        state.merges.push(body.clone());
        let lost = || Err(HttpError::new(TransportKind::Timeout, "lost"));
        let refuse = |status, message: &str| json(status, serde_json::json!({"message": message}));
        match state.answers.pop_front() {
            Some(Answer::Refuse(status, message)) => return refuse(status, message),
            Some(Answer::LoseRequest) => return lost(),
            Some(Answer::LoseReply) => {
                self.perform(&mut state, &body, APP);
                return lost();
            }
            Some(Answer::RefuseAndMoveMain(status, message)) => {
                self.move_main();
                return refuse(status, message);
            }
            Some(Answer::MergedInto(branch)) => {
                let main = self.rev("main");
                let created = format!("refs/heads/{branch}");
                git(&self.origin, &["update-ref", &created, &main]);
                state.retargeted = Some(branch);
            }
            Some(Answer::MergedBy(login)) => {
                self.perform(&mut state, &body, login);
            }
            None => {}
        }
        // WHY: GitHub answers a merge of an already merged pull request with 200.
        if let Some((commit, ..)) = &state.merged {
            return json(200, serde_json::json!({"merged": true, "sha": commit}));
        }
        if body["sha"] != self.rev(&state.source) {
            return refuse(
                409,
                "Head branch was modified. Review and try the merge again.",
            );
        }
        let commit = self.perform(&mut state, &body, APP);
        json(200, serde_json::json!({"merged": true, "sha": commit}))
    }

    fn read(&self, url: &str) -> Result<HttpResponse, HttpError> {
        let state = self.state.lock().unwrap();
        if state.unreadable {
            return json(503, serde_json::json!({"message": "Service Unavailable"}));
        }
        if url.ends_with(&format!("/pulls/{}", self.number)) {
            let head = match &state.merged {
                Some((_, head, _)) => head.clone(),
                None => self.rev(&state.source),
            };
            return json(
                200,
                serde_json::json!({
                    "title": "child PR", "body": "", "draft": false, "mergeable": true,
                    "mergeable_state": "clean", "additions": 1, "deletions": 0,
                    "state": if state.merged.is_some() { "closed" } else { "open" },
                    "merged": state.merged.is_some(),
                    "merge_commit_sha": state.merged.as_ref().map(|(commit, ..)| commit),
                    "merged_by": state.merged.as_ref().map(|(.., by)| serde_json::json!({"login": by})),
                    "head": {"sha": head},
                    "base": {"sha": self.rev(state.base()), "ref": state.base()},
                }),
            );
        }
        let path = url.split('?').next().unwrap();
        if ["/reviews", "/files", "/commits"]
            .iter()
            .any(|list| path.ends_with(list))
        {
            return json(200, serde_json::json!([]));
        }
        if path.ends_with("/check-runs") {
            return json(200, serde_json::json!({"check_runs": []}));
        }
        if url.ends_with("api.github.com/app") && !state.app_unnamed {
            return json(
                200,
                serde_json::json!({"slug": APP.strip_suffix("[bot]").unwrap()}),
            );
        }
        if url.ends_with("/git/ref/heads/main") {
            return json(
                200,
                serde_json::json!({"object": {"sha": self.rev("main")}}),
            );
        }
        if let Some((_, commit)) = url.split_once("/commits/") {
            if !commit.contains('/') {
                let shape = git_stdout(&self.origin, &["show", "-s", "--format=%T %P", commit]);
                let mut fields = shape.split(' ');
                let tree = fields.next().unwrap();
                return json(
                    200,
                    serde_json::json!({
                        "commit": {"tree": {"sha": tree}},
                        "parents": fields.map(|sha| serde_json::json!({"sha": sha})).collect::<Vec<_>>(),
                    }),
                );
            }
        }
        json(404, serde_json::json!({"message": "Not Found"}))
    }

    fn write(&self, method: &str, url: &str) -> Result<HttpResponse, HttpError> {
        if url.contains("access_tokens") {
            return json(
                201,
                serde_json::json!({"token": "ghs_test", "expires_at": "2099-01-01T00:00:00Z"}),
            );
        }
        self.state
            .lock()
            .unwrap()
            .others
            .push(format!("{method} {url}"));
        json(200, serde_json::json!({}))
    }
}

impl HttpClient for Forge {
    fn get(&self, url: &str, _: HeaderMap) -> Reply<'_> {
        let reply = self.read_around(url);
        Box::pin(async move { reply })
    }
    fn post(&self, url: &str, _: serde_json::Value, _: HeaderMap) -> Reply<'_> {
        let reply = self.write("POST", url);
        Box::pin(async move { reply })
    }
    fn put(&self, url: &str, _: serde_json::Value, _: HeaderMap) -> Reply<'_> {
        let reply = self.write("PUT (retried)", url);
        Box::pin(async move { reply })
    }
    fn put_once(&self, url: &str, body: serde_json::Value, _: HeaderMap) -> Reply<'_> {
        assert!(
            url.ends_with(&format!("/repos/octo/widget/pulls/{}/merge", self.number)),
            "{url}"
        );
        let reply = self.merge(body);
        Box::pin(async move { reply })
    }
    fn patch(&self, url: &str, _: serde_json::Value, _: HeaderMap) -> Reply<'_> {
        let reply = self.write("PATCH", url);
        Box::pin(async move { reply })
    }
    fn delete(&self, url: &str, _: HeaderMap) -> Reply<'_> {
        let reply = self.write("DELETE", url);
        Box::pin(async move { reply })
    }
}

pub fn protect_main(origin: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let hook = origin.join("hooks").join("update");
    std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
    std::fs::write(
        &hook,
        "#!/bin/sh\n[ \"$1\" != refs/heads/main ] || { echo 'main is protected' >&2; exit 1; }\n",
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
}

pub fn unprotect_main(origin: &Path) -> bool {
    std::fs::remove_file(origin.join("hooks").join("update")).is_ok()
}

pub async fn age_merge_attempts(db: &cairn_core_base::storage::LocalDb, seconds: i64) {
    db.execute_batch(&format!(
        "DROP TRIGGER IF EXISTS merge_attempt_events_immutable;
         UPDATE merge_attempt_events SET created_at = created_at - {seconds};"
    ))
    .await
    .unwrap();
}

pub fn git_that_releases_pins() -> cairn_core_base::services::testing::MockGitClient {
    let mut git = cairn_core_base::services::testing::MockGitClient::new();
    git.expect_run()
        .withf(|_, args| args.starts_with(&["update-ref".to_string(), "-d".to_string()]))
        .returning(|_, _| {
            Ok(cairn_core_base::services::GitOutput {
                success: true,
                stdout: String::new(),
                stderr: String::new(),
            })
        });
    git
}
