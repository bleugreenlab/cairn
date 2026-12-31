use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use cairn_common::remote_approval::Shown;
use cairn_common::{mac_key, security_key};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::bridge::Upstream;
use crate::{Error, InvokeResponse};

const PROOF_FIELDS: [&str; 5] = [
    "macKey",
    "securityKey",
    "localUserVerification",
    "verifiedAtMs",
    "inForceTransition",
];
const PREFERENCE: &str = "verificationMethod";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signer {
    MacKey,
    SecurityKey,
}

impl Signer {
    fn as_str(self) -> &'static str {
        match self {
            Self::MacKey => "mac_key",
            Self::SecurityKey => "security_key",
        }
    }
}

#[derive(Clone, Debug)]
pub enum Challenge {
    MacKey(mac_key::Challenge),
    SecurityKey(security_key::ActChallenge),
}

impl Challenge {
    fn parse(signer: Signer, value: Value) -> Option<Self> {
        match signer {
            Signer::MacKey => serde_json::from_value(value).ok().map(Self::MacKey),
            Signer::SecurityKey => serde_json::from_value(value).ok().map(Self::SecurityKey),
        }
    }

    pub fn ceremony_id(&self) -> &str {
        match self {
            Self::MacKey(challenge) => &challenge.ceremony_id,
            Self::SecurityKey(challenge) => &challenge.ceremony_id,
        }
    }

    pub fn expires_at_ms(&self) -> i64 {
        match self {
            Self::MacKey(challenge) => challenge.expires_at_ms,
            Self::SecurityKey(challenge) => challenge.expires_at_ms,
        }
    }

    fn shown(&self) -> Option<&Shown> {
        let (shown, hash) = match self {
            Self::MacKey(challenge) => (&challenge.remote, &challenge.client_data_hash),
            Self::SecurityKey(challenge) => (&challenge.remote, &challenge.client_data_hash),
        };
        shown
            .as_ref()
            .filter(|shown| shown.covers(&shown.enrollment_id, self.ceremony_id(), hash))
    }
}

pub enum Proof {
    MacKey(mac_key::Assertion),
    SecurityKey(security_key::ActAssertion),
}

impl Proof {
    fn attach(self, args: &mut Value) -> Option<()> {
        let (field, proof) = match self {
            Self::MacKey(proof) => ("macKey", serde_json::to_value(proof)),
            Self::SecurityKey(proof) => ("securityKey", serde_json::to_value(proof)),
        };
        args.as_object_mut()?.insert(field.into(), proof.ok()?);
        Some(())
    }
}

pub struct Prompt {
    pub text: String,
    pub challenge: Challenge,
    pub mac_key_id: Option<String>,
    pub security_key_enrolled: bool,
}

pub enum Decision {
    Signed(Proof),
    Use(Signer),
    Cancelled,
    Failed(String),
}

// WHY: `decide` is dropped when the challenge expires or the page goes away, so an implementation
// closes whatever it has on screen when its future is dropped.
#[async_trait]
pub trait Approver: Send + Sync {
    async fn decide(&self, prompt: Prompt) -> Decision;
}

pub struct Approvals {
    upstream: Arc<dyn Upstream>,
    approver: Arc<dyn Approver>,
    enrollment_id: String,
    open: Mutex<()>,
}

fn answer(status: u16, body: Value) -> InvokeResponse {
    InvokeResponse {
        status,
        content_type: Some("application/json".into()),
        content_encoding: None,
        body: Bytes::from(body.to_string()),
    }
}

fn refused(reason: impl Into<String>) -> InvokeResponse {
    answer(403, json!({ "error": reason.into() }))
}

fn read(reply: &InvokeResponse) -> Value {
    serde_json::from_slice(&reply.body).unwrap_or(Value::Null)
}

impl Approvals {
    pub fn new(
        upstream: Arc<dyn Upstream>,
        approver: Arc<dyn Approver>,
        enrollment_id: String,
    ) -> Self {
        Self {
            upstream,
            approver,
            enrollment_id,
            open: Mutex::default(),
        }
    }

    pub async fn run(&self, command: &str, args: Value) -> Result<InvokeResponse, Error> {
        self.answer(command, args, false).await
    }

    // WHY: this process reads the answer itself, so it must arrive uncompressed.
    pub async fn run_here(&self, command: &str, args: Value) -> Result<InvokeResponse, Error> {
        self.answer(command, args, true).await
    }

    async fn send(&self, command: &str, args: &Value, here: bool) -> Result<InvokeResponse, Error> {
        if here {
            self.upstream.ask(command, args).await
        } else {
            self.upstream.invoke(command, args).await
        }
    }

    async fn answer(
        &self,
        command: &str,
        mut args: Value,
        here: bool,
    ) -> Result<InvokeResponse, Error> {
        let Some(fields) = args.as_object_mut() else {
            return Ok(refused(
                "The act's arguments are malformed; nothing was approved",
            ));
        };
        if PROOF_FIELDS.iter().any(|field| fields.contains_key(*field)) {
            return Ok(refused(
                "A page cannot supply a verification; nothing was approved",
            ));
        }
        let preferred = match fields.remove(PREFERENCE).as_ref().and_then(Value::as_str) {
            Some("security_key") => Some(Signer::SecurityKey),
            Some(_) => Some(Signer::MacKey),
            None => None,
        };
        let mut described = args.clone();
        if command == "supply_secret_slot" {
            if let Some(fields) = described.as_object_mut() {
                fields.remove("values");
            }
        }
        let described = self
            .upstream
            .ask(
                "operator_act_describe",
                &json!({ "command": command, "args": described }),
            )
            .await?;
        if described.status != 200 {
            return Ok(described);
        }
        match read(&described)["needsSignature"].as_bool() {
            Some(false) => self.send(command, &args, here).await,
            Some(true) => self.sign(command, args, preferred, here).await,
            None => Ok(refused(
                "The runner did not say whether this needs a signature; nothing was approved",
            )),
        }
    }

    async fn sign(
        &self,
        command: &str,
        args: Value,
        preferred: Option<Signer>,
        here: bool,
    ) -> Result<InvokeResponse, Error> {
        let Ok(_open) = self.open.try_lock() else {
            return Ok(refused(
                "Another approval is open; answer it first. Nothing was approved",
            ));
        };
        let status = self.upstream.ask("mac_key_status", &json!({})).await?;
        if status.status != 200 {
            return Ok(status);
        }
        let keys = read(&status);
        let mac_key_id = keys["key"]["keyId"].as_str().map(str::to_owned);
        let security_key_enrolled = keys["securityKeyActive"] == true;
        let mut signer = match (preferred, &mac_key_id) {
            (Some(Signer::SecurityKey), _) | (_, None) => Signer::SecurityKey,
            (_, Some(_)) => Signer::MacKey,
        };
        loop {
            let prepared = self.prepare(command, &args, signer).await?;
            if prepared.status != 200 {
                return Ok(prepared);
            }
            let mut body = read(&prepared);
            if body["outcome"] == "changed" {
                return Ok(prepared);
            }
            let issued = match body["challenge"].take() {
                Value::Null => body,
                challenge => challenge,
            };
            let Some(challenge) = Challenge::parse(signer, issued) else {
                return Ok(refused(
                    "The runner's challenge could not be read; nothing was approved",
                ));
            };
            let ceremony = challenge.ceremony_id().to_owned();
            let text = challenge
                .shown()
                .filter(|shown| shown.enrollment_id == self.enrollment_id)
                .map(|shown| shown.text.clone());
            let Some(text) = text else {
                self.cancel(&ceremony).await;
                return Ok(refused(
                    "What the runner asked this Mac to sign does not match the text it sent; nothing was approved",
                ));
            };
            let left = challenge.expires_at_ms().saturating_sub(now_ms()).max(0);
            let prompt = Prompt {
                text,
                challenge,
                mac_key_id: mac_key_id.clone(),
                security_key_enrolled,
            };
            let decided = tokio::time::timeout(
                Duration::from_millis(left.unsigned_abs()),
                self.approver.decide(prompt),
            )
            .await;
            let ended = match decided {
                Ok(Decision::Signed(proof)) => {
                    return self.submit(command, args, &ceremony, proof, here).await;
                }
                Ok(Decision::Use(other)) => {
                    signer = other;
                    self.cancel(&ceremony).await;
                    continue;
                }
                Ok(Decision::Cancelled) => "The approval was cancelled; nothing was approved".into(),
                Ok(Decision::Failed(reason)) => reason,
                Err(_) => {
                    "The approval was not answered in time; nothing was approved. Try again to see it afresh".into()
                }
            };
            self.cancel(&ceremony).await;
            return Ok(refused(ended));
        }
    }

    async fn prepare(
        &self,
        command: &str,
        args: &Value,
        signer: Signer,
    ) -> Result<InvokeResponse, Error> {
        let own_step = match command {
            "accept_operator_request" => Some("accept_operator_request_key_prepare"),
            "supply_secret_slot" => Some("supply_secret_slot_key_prepare"),
            _ => None,
        };
        match own_step {
            Some(step) => {
                let mut args = args.clone();
                args["signer"] = json!(signer.as_str());
                self.upstream.ask(step, &args).await
            }
            None => {
                self.upstream
                    .ask(
                        "operator_act_key_prepare",
                        &json!({ "command": command, "args": args, "signer": signer.as_str() }),
                    )
                    .await
            }
        }
    }

    async fn submit(
        &self,
        command: &str,
        mut args: Value,
        ceremony: &str,
        proof: Proof,
        here: bool,
    ) -> Result<InvokeResponse, Error> {
        if proof.attach(&mut args).is_none() {
            self.cancel(ceremony).await;
            return Ok(refused(
                "The signature could not be encoded; nothing was approved",
            ));
        }
        match self.send(command, &args, here).await {
            Ok(reply) => {
                if reply.status != 200 {
                    self.cancel(ceremony).await;
                }
                Ok(reply)
            }
            Err(error) => Ok(self.recover(ceremony, error).await),
        }
    }

    // WHY: a lost reply leaves the act's outcome unknown, so it is asked for and never repeated.
    // The act can also still arrive while this asks, so only a cancel that closed the open challenge
    // proves that nothing was approved.
    async fn recover(&self, ceremony: &str, error: Error) -> InvokeResponse {
        let mut status = self.status(ceremony).await;
        if status["state"] == "open" {
            if self.cancel(ceremony).await {
                return refused(format!(
                    "The approval did not reach the runner; nothing was approved: {error}"
                ));
            }
            status = self.status(ceremony).await;
        }
        if status["request"].is_object() {
            return answer(
                200,
                json!({ "outcome": "accepted", "request": status["request"] }),
            );
        }
        match (status["claim"].as_str(), status["state"].as_str()) {
            (Some("refused"), _) => refused("The act was refused; nothing changed"),
            (Some("done"), _) | (_, Some("consumed")) => refused(
                "The approval was used, but the reply was lost. It was not repeated; check the act's result",
            ),
            _ => refused(format!(
                "The act's outcome is unknown and it was not repeated; check its result: {error}"
            )),
        }
    }

    async fn status(&self, ceremony: &str) -> Value {
        let asked = self
            .upstream
            .ask(
                "security_key_ceremony_status",
                &json!({ "ceremonyId": ceremony }),
            )
            .await;
        match asked {
            Ok(reply) if reply.status == 200 => read(&reply),
            _ => Value::Null,
        }
    }

    async fn cancel(&self, ceremony: &str) -> bool {
        let asked = self
            .upstream
            .ask(
                "security_key_ceremony_cancel",
                &json!({ "ceremonyId": ceremony }),
            )
            .await;
        asked.is_ok_and(|reply| reply.status == 200 && read(&reply) == true)
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |now| i64::try_from(now.as_millis()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::UpstreamEvents;
    use cairn_common::remote_approval::signed_hash;
    use std::sync::Mutex as Sync;

    struct Runner {
        calls: Sync<Vec<(String, Value)>>,
        needs: Value,
        text: &'static str,
        enrollment: &'static str,
        life_ms: i64,
        lost: bool,
        state: Value,
        after_cancel: Option<Value>,
    }

    impl Default for Runner {
        fn default() -> Self {
            Self {
                calls: Sync::default(),
                needs: json!(true),
                text: "Widen a fence",
                enrollment: "this-mac",
                life_ms: 60_000,
                lost: false,
                state: json!({"state": "open"}),
                after_cancel: None,
            }
        }
    }

    impl Runner {
        fn called(&self) -> Vec<String> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|(command, _)| command.clone())
                .collect()
        }

        fn challenge(&self) -> Value {
            let hash = signed_hash(
                "install",
                self.enrollment,
                "skc_1",
                &[7; 32],
                "Widen a fence",
            );
            json!({
                "ceremony_id": "skc_1", "key_id": "mk_1", "client_data_hash": hash,
                "expires_at_ms": now_ms() + self.life_ms,
                "remote": {
                    "installation_id": "install", "enrollment_id": self.enrollment,
                    "act_hash": vec![7; 32], "text": self.text,
                },
            })
        }
    }

    #[async_trait]
    impl Upstream for Runner {
        async fn invoke(&self, command: &str, args: &Value) -> Result<InvokeResponse, Error> {
            self.calls
                .lock()
                .unwrap()
                .push((command.into(), args.clone()));
            if self.lost {
                return Err(Error::Protocol("the link dropped".into()));
            }
            Ok(answer(200, json!("done")))
        }

        async fn ask(&self, command: &str, args: &Value) -> Result<InvokeResponse, Error> {
            self.calls
                .lock()
                .unwrap()
                .push((command.into(), args.clone()));
            Ok(answer(
                200,
                match command {
                    "operator_act_describe" => json!({"needsSignature": self.needs}),
                    "mac_key_status" => {
                        json!({"key": {"keyId": "mk_1"}, "securityKeyActive": true})
                    }
                    "operator_act_key_prepare" => {
                        let mut challenge = self.challenge();
                        if args["signer"] == "security_key" {
                            challenge.as_object_mut().unwrap().remove("key_id");
                            challenge["allow_credentials"] = json!([]);
                        }
                        json!({"challenge": challenge})
                    }
                    "security_key_ceremony_status" => {
                        let cancelled = self
                            .called()
                            .contains(&"security_key_ceremony_cancel".to_owned());
                        match &self.after_cancel {
                            Some(state) if cancelled => state.clone(),
                            _ => self.state.clone(),
                        }
                    }
                    "security_key_ceremony_cancel" => json!(self.after_cancel.is_none()),
                    _ => Value::Null,
                },
            ))
        }

        async fn events(&self, _: Option<&str>) -> Result<Box<dyn UpstreamEvents>, Error> {
            unreachable!()
        }
    }

    #[derive(Default)]
    struct Person {
        answers: Sync<Vec<Decision>>,
        read: Sync<Vec<String>>,
    }

    #[async_trait]
    impl Approver for Person {
        async fn decide(&self, prompt: Prompt) -> Decision {
            self.read.lock().unwrap().push(prompt.text);
            let next = self.answers.lock().unwrap().pop();
            match next {
                Some(decision) => decision,
                None => std::future::pending().await,
            }
        }
    }

    fn signed() -> Decision {
        Decision::Signed(Proof::MacKey(mac_key::Assertion {
            ceremony_id: "skc_1".into(),
            key_id: "mk_1".into(),
            signatures: mac_key::Signatures {
                p256: vec![1],
                mldsa65: vec![2],
            },
        }))
    }

    async fn run(
        runner: Runner,
        answers: Vec<Decision>,
        args: Value,
    ) -> (InvokeResponse, Arc<Runner>, Arc<Person>) {
        let (runner, person) = (
            Arc::new(runner),
            Arc::new(Person {
                answers: Sync::new(answers),
                ..Default::default()
            }),
        );
        let reply = Approvals::new(runner.clone(), person.clone(), "this-mac".into())
            .run("set_fence_command_accepted", args)
            .await
            .unwrap();
        (reply, runner, person)
    }

    fn submitted(runner: &Runner) -> bool {
        runner
            .called()
            .contains(&"set_fence_command_accepted".to_owned())
    }

    #[tokio::test]
    async fn the_runners_exact_text_is_shown_and_its_answer_is_signed_and_sent() {
        let (reply, runner, person) =
            run(Runner::default(), vec![signed()], json!({"command": "x"})).await;
        assert_eq!((reply.status, read(&reply)), (200, json!("done")));
        assert_eq!(*person.read.lock().unwrap(), ["Widen a fence"]);
        let calls = runner.calls.lock().unwrap();
        let (command, sent) = calls.last().unwrap();
        assert_eq!(command, "set_fence_command_accepted");
        assert_eq!(sent["macKey"]["ceremony_id"], "skc_1");
        assert_eq!(sent["command"], "x");
    }

    #[tokio::test]
    async fn the_runner_alone_decides_whether_anyone_is_asked() {
        let unsigned = Runner {
            needs: json!(false),
            ..Default::default()
        };
        let (reply, runner, person) = run(unsigned, vec![], json!({"needsSignature": true})).await;
        assert_eq!(reply.status, 200);
        assert!(submitted(&runner) && person.read.lock().unwrap().is_empty());

        let silent = Runner {
            needs: Value::Null,
            ..Default::default()
        };
        let (reply, runner, _) = run(silent, vec![signed()], json!({})).await;
        assert_eq!(reply.status, 403);
        assert!(!submitted(&runner));
    }

    #[tokio::test]
    async fn a_page_cannot_bring_its_own_proof() {
        for field in PROOF_FIELDS {
            let (reply, runner, person) =
                run(Runner::default(), vec![signed()], json!({field: {}})).await;
            assert_eq!(reply.status, 403, "{field}");
            assert!(runner.called().is_empty() && person.read.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn text_the_hash_does_not_cover_is_never_shown() {
        let altered = [
            Runner {
                text: "Do something harmless",
                ..Default::default()
            },
            Runner {
                text: "Widen a fence\u{202e}",
                ..Default::default()
            },
            Runner {
                enrollment: "another-mac",
                ..Default::default()
            },
        ];
        for runner in altered {
            let (reply, runner, person) = run(runner, vec![signed()], json!({})).await;
            assert_eq!(reply.status, 403);
            assert!(person.read.lock().unwrap().is_empty());
            assert!(!submitted(&runner));
            assert_eq!(
                runner.called().last().unwrap(),
                "security_key_ceremony_cancel"
            );
        }
    }

    #[tokio::test]
    async fn a_cancelled_or_expired_approval_sends_nothing_and_is_not_asked_again() {
        for (life_ms, answers) in [(60_000, vec![signed(), Decision::Cancelled]), (20, vec![])] {
            let runner = Runner {
                life_ms,
                ..Default::default()
            };
            let (reply, runner, person) = run(runner, answers, json!({})).await;
            assert_eq!(reply.status, 403);
            assert_eq!(person.read.lock().unwrap().len(), 1);
            assert!(!submitted(&runner));
        }
    }

    #[tokio::test]
    async fn choosing_the_other_key_shows_the_text_of_a_new_challenge() {
        let answers = vec![signed(), Decision::Use(Signer::SecurityKey)];
        let (_, runner, person) = run(Runner::default(), answers, json!({})).await;
        assert_eq!(person.read.lock().unwrap().len(), 2);
        let signers: Vec<Value> = runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(command, _)| command == "operator_act_key_prepare")
            .map(|(_, args)| args["signer"].clone())
            .collect();
        assert_eq!(signers, [json!("mac_key"), json!("security_key")]);
    }

    #[tokio::test]
    async fn an_act_that_lands_while_its_lost_reply_is_asked_about_is_not_called_unapproved() {
        for (landed, status, says) in [
            (json!({"request": {"id": "r1"}}), 200, "accepted"),
            (json!({"state": "consumed"}), 403, "was used"),
            (json!({"state": "open"}), 403, "outcome is unknown"),
        ] {
            let runner = Runner {
                lost: true,
                after_cancel: Some(landed),
                ..Default::default()
            };
            let (reply, _, _) = run(runner, vec![signed()], json!({})).await;
            let said = read(&reply).to_string();
            assert_eq!(reply.status, status, "{said}");
            assert!(
                said.contains(says) && !said.contains("nothing was approved"),
                "{said}"
            );
        }
    }

    #[tokio::test]
    async fn typed_secret_values_go_only_to_the_steps_that_bind_and_store_them() {
        let runner = Arc::new(Runner {
            needs: json!(false),
            ..Default::default()
        });
        let person = Arc::new(Person::default());
        let args = json!({"id": "card", "values": {"key": "hunter2"}});
        Approvals::new(runner.clone(), person, "this-mac".into())
            .run("supply_secret_slot", args.clone())
            .await
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls[0].1["args"], json!({"id": "card"}));
        assert_eq!(calls[1], ("supply_secret_slot".into(), args));
    }

    #[tokio::test]
    async fn a_lost_reply_is_asked_about_and_the_act_is_never_repeated() {
        for (state, status, says) in [
            (json!({"request": {"id": "r1"}}), 200, "accepted"),
            (json!({"state": "open"}), 403, "did not reach"),
            (json!({"state": "consumed"}), 403, "not repeated"),
            (Value::Null, 403, "unknown"),
        ] {
            let runner = Runner {
                lost: true,
                state,
                ..Default::default()
            };
            let (reply, runner, _) = run(runner, vec![signed()], json!({})).await;
            assert_eq!(reply.status, status);
            assert!(read(&reply).to_string().contains(says), "{says}");
            let sent = runner
                .called()
                .iter()
                .filter(|command| *command == "set_fence_command_accepted")
                .count();
            assert_eq!(sent, 1);
        }
    }
}
